using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using BenchmarkDotNet.Attributes;
using Maguire.Parsing;

namespace Maguire.Benchmarks.Micro;

public sealed record BenchProductPayload(string Sku, string Title, decimal Price, bool InStock, int StockCount);

[JsonSerializable(typeof(BenchProductPayload))]
public partial class BenchJsonContext : JsonSerializerContext;

[MemoryDiagnoser]
public class ParsingBenchmarks
{
    private static readonly byte[] JsonUtf8 =
        "{\"sku\":\"SKU-9001\",\"title\":\"Maguire Benchmark Product\",\"price\":199.95,\"inStock\":true,\"stockCount\":42}"u8.ToArray();

    private static readonly string JsonText = Encoding.UTF8.GetString(JsonUtf8);

    private static readonly ReadOnlyMemory<byte> HtmlUtf8 =
        "<html><head><title>Catalog</title></head><body><h1 class=\"name\">Maguire Reel</h1><span class=\"price\">$149.95</span><a href=\"/p/1\">Link</a></body></html>"u8.ToArray();

    private readonly JsonContentParser _jsonParser = new();
    private readonly HtmlContentParser _htmlParser = new();

    [Benchmark(Baseline = true)]
    public BenchProductPayload? StringJsonDeserialize() =>
        JsonSerializer.Deserialize<BenchProductPayload>(JsonText);

    [Benchmark]
    public BenchProductPayload? Utf8SpanSourceGenParse() =>
        _jsonParser.ParseSpan(JsonUtf8, BenchJsonContext.Default.BenchProductPayload);

    [Benchmark]
    public string? HtmlSelectTitleAndPrice()
    {
        using HtmlDocumentResult doc = _htmlParser.ParseAsync(HtmlUtf8).GetAwaiter().GetResult();
        return doc.SelectText("span.price");
    }
}
