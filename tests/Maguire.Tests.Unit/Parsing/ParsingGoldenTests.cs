using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using System.Xml.Linq;
using CsvHelper;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Parsing;
using Xunit;

namespace Maguire.Tests.Unit.Parsing;

[CsvRecord]
public sealed partial class CsvGoldenRowItem
{
    public string Sku { get; set; } = string.Empty;
    public string Title { get; set; } = string.Empty;
    public decimal Price { get; set; }
}

public sealed partial class ParsingGoldenTests
{
    public sealed record SampleItem(string Sku, decimal Price);

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(SampleItem))]
    [JsonSerializable(typeof(List<SampleItem>))]
    private sealed partial class GoldenJsonContext : JsonSerializerContext;

    [Fact]
    public async Task JsonContentParser_Parses_SourceGen_Ndjson_And_Enforces_MaxDepth()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        JsonContentParser parser = new(new JsonParserOptions { MaxDepth = 3 });

        byte[] itemBytes = "{\"sku\":\"SKU-9\",\"price\":42.5}"u8.ToArray();
        using ResponseBody itemBody = ResponseBody.FromMemory(itemBytes);
        SampleItem? parsed = await parser.ParseAsync(itemBody, GoldenJsonContext.Default.SampleItem, ct);
        Assert.NotNull(parsed);
        Assert.Equal("SKU-9", parsed.Sku);
        Assert.Equal(42.5m, parsed.Price);

        byte[] ndjsonBytes = "{\"sku\":\"A\",\"price\":1.5}\n\n{\"sku\":\"B\",\"price\":2.5}\n"u8.ToArray();
        using ResponseBody ndjsonBody = ResponseBody.FromMemory(ndjsonBytes);
        List<SampleItem> streamed = [];
        await foreach (SampleItem item in parser.ParseNdjsonAsync(ndjsonBody, GoldenJsonContext.Default.SampleItem, ct))
        {
            streamed.Add(item);
        }

        Assert.Equal(2, streamed.Count);
        Assert.Equal("A", streamed[0].Sku);
        Assert.Equal("B", streamed[1].Sku);

        byte[] deepJson = "{\"a\":{\"b\":{\"c\":{\"d\":1}}}}"u8.ToArray();
        Assert.Throws<JsonException>(() => parser.ParseSpan<JsonElement>(deepJson));

        using MemoryStream badNdjson = new("{\"sku\":\"A\",\"price\":1.5}\n{broken-json\n"u8.ToArray());
        await Assert.ThrowsAsync<JsonException>(async () =>
        {
            await foreach (SampleItem _ in parser.ParseNdjsonAsync(badNdjson, GoldenJsonContext.Default.SampleItem, ct))
            {
            }
        });

        // Newline-free stream > MaxLineBytes must throw immediately without reading huge stream into RAM!
        JsonContentParser boundedParser = new(new JsonParserOptions { MaxLineBytes = 64 });
        using EndlessNoNewlineStream hugeStream = new(totalBytes: 100 * 1024 * 1024);
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await foreach (SampleItem _ in boundedParser.ParseNdjsonAsync(hugeStream, GoldenJsonContext.Default.SampleItem, ct))
            {
            }
        });
        Assert.True(hugeStream.TotalBytesRead <= 4096, $"Parser read {hugeStream.TotalBytesRead} bytes instead of stopping near MaxLineBytes.");
    }

    private sealed class EndlessNoNewlineStream(long totalBytes) : Stream
    {
        private long _read;
        public long TotalBytesRead => _read;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => totalBytes;
        public override long Position { get => _read; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count)
        {
            int toFill = (int)Math.Min(count, totalBytes - _read);
            if (toFill <= 0)
            {
                return 0;
            }

            Array.Fill(buffer, (byte)'x', offset, toFill);
            _read += toFill;
            return toFill;
        }
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int toFill = (int)Math.Min(buffer.Length, totalBytes - _read);
            if (toFill <= 0)
            {
                return ValueTask.FromResult(0);
            }

            buffer.Span[..toFill].Fill((byte)'x');
            _read += toFill;
            return ValueTask.FromResult(toFill);
        }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    [Fact]
    public async Task HtmlContentParser_Parses_Malformed_Html_Entities_RelativeLinks_And_Rejects_Invalid_Selectors()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        HtmlContentParser parser = new();

        byte[] htmlBytes = """
            <!doctype html>
            <html>
              <head><title>Golden &amp; Store</title></head>
              <body>
                <h1 class="heading">Widget &amp; Co</h1>
                <table><tr><td>Cell1<td>Cell2</table>
                <a class="nav" href="/items/42?page=2">Item 42</a>
                <a class="nav" href="https://cdn.example.com/manual.pdf">Manual</a>
              </body>
            </html>
            """u8.ToArray();

        using ResponseBody body = ResponseBody.FromMemory(htmlBytes);
        using HtmlDocumentResult doc = await parser.ParseAsync(body, new Uri("https://shop.example.com/catalog/index.html"), ct);

        Assert.Equal("Golden & Store", doc.Title);
        Assert.Equal("Widget & Co", doc.SelectText("h1.heading"));
        Assert.Equal(["Cell1", "Cell2"], doc.SelectAllText("table td"));

        IReadOnlyList<Uri> links = doc.SelectResolvedLinks("a.nav");
        Assert.Equal(2, links.Count);
        Assert.Equal(new Uri("https://shop.example.com/items/42?page=2"), links[0]);
        Assert.Equal(new Uri("https://cdn.example.com/manual.pdf"), links[1]);

        // Broken CSS selector MUST fail explicitly instead of silently returning null.
        Assert.Throws<FormatException>(() => doc.SelectText("div[unclosed"));

        // Dangerous link schemes MUST be filtered even when BaseUri is set; HtmlContentParser is IDisposable.
        using HtmlContentParser disposableParser = new();
        byte[] unsafeHtml = """
            <html><body>
              <a href="javascript:alert(1)">js</a>
              <a href="file:///etc/passwd">file</a>
              <a href="data:text/html,hi">data</a>
              <a href="mailto:test@example.com">mail</a>
              <a href="vbscript:msgbox(1)">vbs</a>
              <a href="/safe/path">ok</a>
            </body></html>
            """u8.ToArray();
        using HtmlDocumentResult unsafeDoc = await disposableParser.ParseAsync(unsafeHtml, new Uri("https://shop.example.com/"), ct);
        IReadOnlyList<Uri> safeLinks = unsafeDoc.SelectResolvedLinks();
        Uri singleSafe = Assert.Single(safeLinks);
        Assert.Equal(new Uri("https://shop.example.com/safe/path"), singleSafe);
    }

    [Fact]
    public async Task XmlContentParser_Parses_Safe_Xml_And_Blocks_Xxe_Doctype_And_Excessive_Depth()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        XmlContentParser parser = new(new XmlParserOptions { MaxDepth = 4 });

        byte[] validXml = "<catalog><item id=\"1\"><name>Alpha</name></item></catalog>"u8.ToArray();
        using ResponseBody validBody = ResponseBody.FromMemory(validXml);
        XDocument doc = await parser.ParseDocumentAsync(validBody, ct);
        Assert.Equal("Alpha", doc.Root?.Element("item")?.Element("name")?.Value);

        byte[] xxeXml = """
            <?xml version="1.0"?>
            <!DOCTYPE lolz [
              <!ENTITY lol "lol">
              <!ENTITY lol2 "&lol;&lol;&lol;&lol;">
            ]>
            <root>&lol2;</root>
            """u8.ToArray();

        Assert.Throws<XmlException>(() => parser.ParseDocument(xxeXml));

        byte[] deepXml = "<a><b><c><d><e><f>too-deep</f></e></d></c></b></a>"u8.ToArray();
        using MemoryStream deepStream = new(deepXml);
        await Assert.ThrowsAsync<XmlException>(async () => await parser.ParseDocumentAsync(deepStream, ct));
    }

    [Fact]
    public async Task CsvContentParser_Streams_Quoted_Multiline_And_Custom_Delimiter_With_InvariantCulture()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        CsvContentParser parser = new();

        byte[] csvBytes = Encoding.UTF8.GetBytes(
            "Sku,Title,Price\n" +
            "SKU-1,\"Widget, Deluxe\nLine 2\",19.95\n" +
            "SKU-2,Gadget,5.50\n");

        using ResponseBody body = ResponseBody.FromMemory(csvBytes);
        List<CsvGoldenRowItem> records = [];
        await foreach (CsvGoldenRowItem record in parser.ParseRecordsAsync<CsvGoldenRowItem>(body, ct))
        {
            records.Add(record);
        }

        Assert.Equal(2, records.Count);
        Assert.Equal("SKU-1", records[0].Sku);
        Assert.Equal("Widget, Deluxe\nLine 2", records[0].Title.Replace("\r\n", "\n", StringComparison.Ordinal));
        Assert.Equal(19.95m, records[0].Price);
        Assert.Equal(5.50m, records[1].Price);

        CsvContentParser semicolonParser = new(new CsvParserOptions { Delimiter = ';' });
        using MemoryStream semicolonStream = new(Encoding.UTF8.GetBytes("Key;Val\nk1;v1\n"));
        List<IReadOnlyDictionary<string, string>> rows = [];
        await foreach (var row in semicolonParser.ParseRowsAsync(semicolonStream, ct))
        {
            rows.Add(row);
        }

        Assert.Single(rows);
        Assert.Equal("v1", rows[0]["Val"]);
    }

    [Fact]
    public async Task CompositeContentProcessor_Routes_By_Explicit_MediaType_And_Rejects_Unknown()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        StubJsonProcessor jsonProcessor = new();
        CompositeContentProcessor router = new([jsonProcessor]);

        Assert.True(router.CanProcess("application/json; charset=utf-8", null));
        Assert.False(router.CanProcess("application/octet-stream", null));

        TransportMetadata meta = new(
            200,
            new Uri("https://example.com/item"),
            new Dictionary<string, IReadOnlyList<string>>(),
            "application/json; charset=utf-8",
            2,
            "HTTP/1.1",
            new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow));

        using TransportResponse resp = new(meta, ResponseBody.FromMemory("{}"u8.ToArray()));
        ContentProcessingContext ctx = new(
            new SpiderId("s1"),
            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
            "h1",
            null,
            ct);

        TaskEffects effects = await router.ProcessAsync(resp, ctx);
        Assert.Single(effects.Results);

        TransportMetadata unknownMeta = meta with { ContentType = "application/octet-stream" };
        using TransportResponse unknownResp = new(unknownMeta, ResponseBody.Empty());
        await Assert.ThrowsAsync<NotSupportedException>(async () => await router.ProcessAsync(unknownResp, ctx));
    }

    private sealed class StubJsonProcessor : IContentProcessor
    {
        public bool CanProcess(string? contentType, string? schemaId) =>
            string.Equals(contentType, "application/json", StringComparison.OrdinalIgnoreCase);

        public ValueTask<TaskEffects> ProcessAsync(TransportResponse response, ContentProcessingContext context)
        {
            ResultEffect result = new("json.raw", response.Body.ConsumeBuffered());
            return ValueTask.FromResult(new TaskEffects([result], [], [], [], [], []));
        }
    }
}
