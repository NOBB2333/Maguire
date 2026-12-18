using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.IO.Hashing;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Xunit;

namespace Maguire.Tests.Unit.Frontier;

public sealed class L3FourLayoutsEquivalenceTests(ITestOutputHelper output)
{
    private static TaskSpec BuildSkuTaskSpec(long skuNumericId)
    {
        string sku = skuNumericId.ToString();
        Uri origin = new("https://catalog.example.invalid", UriKind.Absolute);
        RequestTarget target = new("catalog-src", origin, "scope-tenant-a", transportId: "http");
        RequestSpec req = new(
            "GET",
            new Uri($"https://catalog.example.invalid/api/v1/items/{sku}?include=price,stock", UriKind.Absolute),
            target,
            headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
            {
                ["Accept"] = ["application/json"],
                ["X-Catalog-Region"] = ["us-east"],
            },
            responseMode: ResponseMode.Buffer,
            priority: 5);

        return new TaskSpec(
            TaskKind.Handler,
            new SpiderId("catalog-spider"),
            new SpiderVersionId("Maguire.Catalog", "1.0.0", "sha256:v1"),
            "Catalog.FetchItem",
            "schema.item.v1",
            Encoding.UTF8.GetBytes($"{{\"sku\":\"SKU-{sku}\",\"refresh\":true}}"),
            largeInputRef: null,
            declarativeRequest: req,
            businessKey: $"SKU-{sku}",
            tenantId: new TenantId("tenant-a"),
            solutionId: new SolutionId("sol-ecom"),
            sourceId: "catalog-src",
            authorizationScope: "scope-tenant-a",
            priority: 5);
    }

    private static L3TaskTemplate BuildTemplate()
    {
        TaskSpec proto = BuildSkuTaskSpec(0);
        return new L3TaskTemplate(
            proto,
            uriTemplate: "https://catalog.example.invalid/api/v1/items/{id}?include=price,stock",
            businessKeyTemplate: "SKU-{id}",
            inputJsonTemplate: "{\"sku\":\"SKU-{id}\",\"refresh\":true}");
    }

    [Fact]
    public async Task All_Four_Layouts_Produce_100_Percent_Identical_TaskSpecs_Across_10K_Tasks()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int count = 10_000;
        const long startId = 100_000;
        RunId runId = new(42);

        List<TaskSpec> baseline = new(count);
        long[] numericIds = new long[count];
        for (int i = 0; i < count; i++)
        {
            long id = startId + i;
            numericIds[i] = id;
            baseline.Add(BuildSkuTaskSpec(id));
        }

        L3TaskTemplate template = BuildTemplate();
        L3RangeDefinition rangeDef = new(startId, startId + count - 1, step: 1);

        using MemoryStream explicitStream = new();
        using MemoryStream templateStream = new();
        using MemoryStream rangeStream = new();
        using MemoryStream packedRawStream = new();
        using MemoryStream packedBrotliStream = new();

        WrittenL3Segment explicitSeg = await L3SegmentWriter.WriteExplicitAsync(
            new SegmentId(1), 0, baseline, explicitStream, runId,
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = true }, ct);

        WrittenL3Segment templateSeg = await L3SegmentWriter.WriteTemplateNumericAsync(
            new SegmentId(2), 0, template, numericIds, templateStream, runId,
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = true }, ct);

        WrittenL3Segment rangeSeg = await L3SegmentWriter.WriteRangeBlockAsync(
            new SegmentId(3), 0, template, rangeDef, rangeStream, runId,
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = false }, ct);

        WrittenL3Segment packedRawSeg = await L3SegmentWriter.WritePackedSpecAsync(
            new SegmentId(4), 0, baseline, packedRawStream, runId,
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = true }, ct);

        WrittenL3Segment packedBrotliSeg = await L3SegmentWriter.WritePackedSpecAsync(
            new SegmentId(5), 0, baseline, packedBrotliStream, runId,
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Brotli, EmbedBinaryFuseFilter = true }, ct);

        output.WriteLine(
            $"W13/W14 10k storage bytes: Explicit={explicitSeg.Manifest.ByteLength}, PackedRaw={packedRawSeg.Manifest.ByteLength}, PackedBrotli={packedBrotliSeg.Manifest.ByteLength}, TemplateNumeric={templateSeg.Manifest.ByteLength}, Range={rangeSeg.Manifest.ByteLength}");

        // Verify compression / compact layout size advantage.
        Assert.True(packedBrotliSeg.Manifest.ByteLength < explicitSeg.Manifest.ByteLength);
        Assert.True(templateSeg.Manifest.ByteLength * 5 < explicitSeg.Manifest.ByteLength);
        Assert.True(rangeSeg.Manifest.ByteLength < 4096);

        L3SegmentReader[] readers =
        [
            await L3SegmentReader.OpenAsync(new StreamByteRangeSource(explicitStream), verifyFullSegmentDigest: true, ct),
            await L3SegmentReader.OpenAsync(new StreamByteRangeSource(templateStream), verifyFullSegmentDigest: true, ct),
            await L3SegmentReader.OpenAsync(new StreamByteRangeSource(rangeStream), verifyFullSegmentDigest: true, ct),
            await L3SegmentReader.OpenAsync(new StreamByteRangeSource(packedRawStream), verifyFullSegmentDigest: true, ct),
            await L3SegmentReader.OpenAsync(new StreamByteRangeSource(packedBrotliStream), verifyFullSegmentDigest: true, ct),
        ];

        // 1. Sequential full decode equivalence
        foreach (L3SegmentReader reader in readers)
        {
            Assert.Equal(count, reader.TotalRecordCount);
            IReadOnlyList<L3MaterializedTask> decoded = await reader.ReadRangeAsync(0, count, ct);
            Assert.Equal(count, decoded.Count);
            for (int i = 0; i < count; i++)
            {
                Assert.Equal(i, decoded[i].LocalOrdinal);
                AssertTaskSpecEquivalent(baseline[i], decoded[i].Spec);
            }
        }

        // 2. Random ordinal lookup equivalence (spanning multiple pages)
        int[] sampleOrdinals = [0, 1, 511, 512, 1999, 4321, 7777, 9998, 9999];
        foreach (L3SegmentReader reader in readers)
        {
            foreach (int ord in sampleOrdinals)
            {
                TaskSpec item = await reader.ReadTaskAtAsync(ord, ct);
                AssertTaskSpecEquivalent(baseline[ord], item);
            }
        }
    }

    [Fact]
    public async Task Random_Page_Read_Does_Not_Read_Or_Decompress_Entire_Segment()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int count = 5_000;
        List<TaskSpec> tasks = Enumerable.Range(0, count).Select(i => BuildSkuTaskSpec(i)).ToList();

        using MemoryStream ms = new();
        await L3SegmentWriter.WriteExplicitAsync(
            new SegmentId(55),
            0,
            tasks,
            ms,
            options: new L3SegmentWriterOptions
            {
                PageTargetBytes = 64 * 1024,
                Codec = L3CompressionCodec.Brotli,
                EmbedBinaryFuseFilter = false,
            },
            ct: ct);

        CountingByteRangeSource counting = new(ms.ToArray());
        L3SegmentReader reader = await L3SegmentReader.OpenAsync(counting, verifyFullSegmentDigest: false, ct);
        Assert.True(reader.Directory.Count > 5, $"Expected multiple pages, got {reader.Directory.Count}.");

        counting.ResetBytesRead();
        TaskSpec single = await reader.ReadTaskAtAsync(2500, ct);
        AssertTaskSpecEquivalent(tasks[2500], single);

        // Reading 1 ordinal only reads 1 page, far less than total segment byte length.
        Assert.True(
            counting.BytesRead < ms.Length / 3,
            $"Random ordinal read consumed {counting.BytesRead} bytes out of {ms.Length}; should only read 1 page.");
    }

    [Fact]
    public async Task Corrupted_Page_Checksum_Is_Rejected_On_Read()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        List<TaskSpec> tasks = Enumerable.Range(0, 100).Select(i => BuildSkuTaskSpec(i)).ToList();
        using MemoryStream ms = new();
        await L3SegmentWriter.WritePackedSpecAsync(
            new SegmentId(88),
            0,
            tasks,
            ms,
            options: new L3SegmentWriterOptions { Codec = L3CompressionCodec.Brotli, EmbedBinaryFuseFilter = false },
            ct: ct);

        byte[] corrupted = ms.ToArray();
        // Flip byte inside page 0 payload (right past 64B header + 32B page header).
        corrupted[L3SegmentFormat.SegmentHeaderSize + L3SegmentFormat.PageHeaderSize + 10] ^= 0xFF;

        L3SegmentReader reader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(corrupted)),
            verifyFullSegmentDigest: false,
            ct);

        await Assert.ThrowsAsync<InvalidDataException>(() => reader.ReadTaskAtAsync(0, ct).AsTask());
    }

    [Fact]
    public async Task PackedSpecPage_RoundTrips_Heterogeneous_Batch_Without_Dropping_DeclarativeRequest_Or_Headers()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        SpiderVersionId ver = new("Maguire.Hetero", "1.0.0", "sha256:hetero");

        // specs[0] has DeclarativeRequest == null (Operation task)
        TaskSpec opSpec = new(
            TaskKind.Operation,
            new SpiderId("sp-op"),
            ver,
            "op.seed",
            "schema.op.v1",
            Encoding.UTF8.GetBytes("{\"id\":1}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: "OP-1",
            tenantId: new TenantId("tenant-alpha"),
            solutionId: new SolutionId("sol-1"),
            sourceId: "src-op",
            authorizationScope: "scope-op",
            priority: 1);

        // specs[1] has non-null DeclarativeRequest with custom headers, target, and policies
        Uri origin = new("https://api.hetero.invalid", UriKind.Absolute);
        RequestTarget target = new("src-http", origin, "scope-http", sessionId: "sess-99", transportId: "http");
        RequestSpec customReq = new(
            "POST",
            new Uri("https://api.hetero.invalid/v2/items", UriKind.Absolute),
            target,
            headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = ["Bearer token-xyz"],
                ["X-Custom"] = ["v1", "v2"],
            },
            body: RequestBodySpec.FromJsonString("{\"q\":\"shoes\"}"),
            responseMode: ResponseMode.Stream,
            idempotency: RequestIdempotency.NonIdempotent,
            timeout: TimeSpan.FromSeconds(12),
            retryPolicy: RetryPolicy.None,
            handlerId: "handler.parse",
            priority: 9);

        TaskSpec reqSpec = new(
            TaskKind.Handler,
            new SpiderId("sp-http"),
            ver,
            "handler.parse",
            "schema.http.v2",
            Encoding.UTF8.GetBytes("{\"id\":2}"),
            largeInputRef: null,
            declarativeRequest: customReq,
            businessKey: "REQ-2",
            tenantId: new TenantId("tenant-beta"),
            solutionId: new SolutionId("sol-2"),
            sourceId: "src-http",
            authorizationScope: "scope-http",
            priority: 9);

        using MemoryStream ms = new();
        await L3SegmentWriter.WritePackedSpecAsync(
            new SegmentId(99),
            0,
            [opSpec, reqSpec],
            ms,
            options: new L3SegmentWriterOptions { Codec = L3CompressionCodec.Brotli, EmbedBinaryFuseFilter = false },
            ct: ct);

        L3SegmentReader reader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(ms.ToArray())),
            verifyFullSegmentDigest: false,
            ct);

        TaskSpec actual0 = await reader.ReadTaskAtAsync(0, ct);
        TaskSpec actual1 = await reader.ReadTaskAtAsync(1, ct);

        Assert.Null(actual0.DeclarativeRequest);
        AssertTaskSpecEquivalent(opSpec, actual0);

        Assert.NotNull(actual1.DeclarativeRequest);
        AssertTaskSpecEquivalent(reqSpec, actual1);
        Assert.Equal("Bearer token-xyz", actual1.DeclarativeRequest!.Headers["Authorization"].Single());
        Assert.Equal(["v1", "v2"], actual1.DeclarativeRequest.Headers["X-Custom"]);
        Assert.Equal("sess-99", actual1.DeclarativeRequest.Target.SessionId);
        Assert.Equal(RequestIdempotency.NonIdempotent, actual1.DeclarativeRequest.Idempotency);
        Assert.Equal(TimeSpan.FromSeconds(12), actual1.DeclarativeRequest.Timeout);
        Assert.Equal(RetryPolicy.None.MaxAttempts, actual1.DeclarativeRequest.RetryPolicy.MaxAttempts);
    }

    [Fact]
    public async Task PackedSpecPage_Decodes_PreBatch1_V1_Segments_Losslessly_And_Rejects_Unknown_V2_Version()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        SpiderVersionId ver = new("Maguire.LegacyV1", "1.0.0", "sha256:v1");

        // 1. V1 Operation tasks with BusinessKey = "OP-1" (would trigger ArgumentOutOfRangeException under buggy Batch-1 decoder!)
        //    and BusinessKey = null, across 2 pages with Brotli compression.
        TaskSpec opWithBk = new(
            TaskKind.Operation,
            new SpiderId("sp-v1"),
            ver,
            "op.legacy",
            "schema.legacy.v1",
            Encoding.UTF8.GetBytes("{\"item\":\"A\"}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: "OP-1",
            tenantId: new TenantId("tenant-v1"),
            solutionId: new SolutionId("sol-v1"),
            sourceId: "src-v1",
            authorizationScope: "scope-v1",
            priority: 3);

        TaskSpec opNoBk = new(
            TaskKind.Operation,
            new SpiderId("sp-v1"),
            ver,
            "op.legacy",
            "schema.legacy.v1",
            Encoding.UTF8.GetBytes("{\"item\":\"B\"}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: null,
            tenantId: new TenantId("tenant-v1"),
            solutionId: new SolutionId("sol-v1"),
            sourceId: "src-v1",
            authorizationScope: "scope-v1",
            priority: 4);

        TaskSpec opPage2 = new(
            TaskKind.Operation,
            new SpiderId("sp-v1"),
            ver,
            "op.legacy",
            "schema.legacy.v1",
            Encoding.UTF8.GetBytes("{\"item\":\"C\"}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: "OP-3",
            tenantId: new TenantId("tenant-v1"),
            solutionId: new SolutionId("sol-v1"),
            sourceId: "src-v1",
            authorizationScope: "scope-v1",
            priority: 5);

        byte[] v1OpSegment = BuildLegacyV1PackedSpecSegment(
            segmentId: 701,
            pages: [[opWithBk, opNoBk], [opPage2]],
            codec: L3CompressionCodec.Brotli);

        L3SegmentReader opReader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(v1OpSegment)),
            verifyFullSegmentDigest: true,
            ct);
        Assert.Equal(3, opReader.TotalRecordCount);
        Assert.Equal(2, opReader.Directory.Count);
        AssertTaskSpecEquivalent(opWithBk, await opReader.ReadTaskAtAsync(0, ct));
        AssertTaskSpecEquivalent(opNoBk, await opReader.ReadTaskAtAsync(1, ct));
        AssertTaskSpecEquivalent(opPage2, await opReader.ReadTaskAtAsync(2, ct));

        // Cursor resume across page boundary (startOrdinal = 1, count = 2)
        IReadOnlyList<L3MaterializedTask> resumed = await opReader.ReadRangeAsync(1, 2, ct);
        Assert.Equal(2, resumed.Count);
        Assert.Equal(1, resumed[0].LocalOrdinal);
        AssertTaskSpecEquivalent(opNoBk, resumed[0].Spec);
        Assert.Equal(2, resumed[1].LocalOrdinal);
        AssertTaskSpecEquivalent(opPage2, resumed[1].Spec);

        // 2. V1 Handler tasks with DeclarativeRequest (non-null) + Raw codec
        TaskSpec req0 = BuildSkuTaskSpec(10);
        TaskSpec req1 = new(
            req0.Kind,
            req0.SpiderId,
            req0.SpiderVersion,
            req0.TargetName,
            req0.SchemaId,
            Encoding.UTF8.GetBytes("{\"sku\":\"SKU-11\",\"refresh\":true}"),
            largeInputRef: null,
            declarativeRequest: req0.DeclarativeRequest,
            businessKey: null,
            tenantId: req0.TenantId,
            solutionId: req0.SolutionId,
            sourceId: req0.SourceId,
            authorizationScope: req0.AuthorizationScope,
            priority: req0.Priority);
        byte[] v1ReqSegment = BuildLegacyV1PackedSpecSegment(
            segmentId: 702,
            pages: [[req0, req1]],
            codec: L3CompressionCodec.Raw);

        L3SegmentReader reqReader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(v1ReqSegment)),
            verifyFullSegmentDigest: true,
            ct);
        AssertTaskSpecEquivalent(req0, await reqReader.ReadTaskAtAsync(0, ct));
        AssertTaskSpecEquivalent(req1, await reqReader.ReadTaskAtAsync(1, ct));

        // 3. Unknown V2 page version byte (e.g. version = 9) MUST fail closed with InvalidDataException.
        using MemoryStream v2Stream = new();
        await L3SegmentWriter.WritePackedSpecAsync(
            new SegmentId(703),
            0,
            [opWithBk, opNoBk],
            v2Stream,
            options: new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = false },
            ct: ct);
        byte[] corruptV2 = v2Stream.ToArray();
        // Page 0 uncompressed payload starts immediately after 64B segment header + 32B page header; byte 4 is version!
        int page0PayloadOffset = L3SegmentFormat.SegmentHeaderSize + L3SegmentFormat.PageHeaderSize;
        corruptV2[page0PayloadOffset + 4] = 9;
        // Recompute page CRC32 and segment SHA-256 footer so we specifically test the PackedSpecPage version check!
        int page0PayloadLen = BinaryPrimitives.ReadInt32LittleEndian(corruptV2.AsSpan(L3SegmentFormat.SegmentHeaderSize + 24, 4));
        uint newCrc = Crc32.HashToUInt32(corruptV2.AsSpan(page0PayloadOffset, page0PayloadLen));
        BinaryPrimitives.WriteUInt32LittleEndian(corruptV2.AsSpan(L3SegmentFormat.SegmentHeaderSize + 28, 4), newCrc);
        byte[] newSha = SHA256.HashData(corruptV2.AsSpan(0, corruptV2.Length - 36));
        newSha.CopyTo(corruptV2.AsSpan(corruptV2.Length - 36, 32));

        L3SegmentReader corruptReader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(corruptV2)),
            verifyFullSegmentDigest: true,
            ct);
        await Assert.ThrowsAsync<InvalidDataException>(() => corruptReader.ReadTaskAtAsync(0, ct).AsTask());
    }

    private static byte[] BuildLegacyV1PackedSpecSegment(
        long segmentId,
        IReadOnlyList<IReadOnlyList<TaskSpec>> pages,
        L3CompressionCodec codec)
    {
        using MemoryStream ms = new();
        byte[] segHeader = new byte[L3SegmentFormat.SegmentHeaderSize];
        BinaryPrimitives.WriteUInt32LittleEndian(segHeader.AsSpan(0, 4), L3SegmentFormat.SegmentMagic);
        BinaryPrimitives.WriteInt32LittleEndian(segHeader.AsSpan(4, 4), L3SegmentFormat.FormatVersion);
        BinaryPrimitives.WriteInt32LittleEndian(segHeader.AsSpan(8, 4), 0);
        segHeader[12] = (byte)L3TaskLayoutKind.PackedSpecBlock;
        segHeader[13] = (byte)codec;
        BinaryPrimitives.WriteInt64LittleEndian(segHeader.AsSpan(16, 8), segmentId);
        BinaryPrimitives.WriteInt64LittleEndian(segHeader.AsSpan(24, 8), 1);
        BinaryPrimitives.WriteInt32LittleEndian(segHeader.AsSpan(32, 4), L3SegmentFormat.DefaultPageTargetBytes);
        BinaryPrimitives.WriteInt32LittleEndian(segHeader.AsSpan(36, 4), 0);
        ms.Write(segHeader);

        List<(long StartOrd, int Count, long Offset, int FrameLen)> dir = [];
        long runningOrd = 0;
        foreach (IReadOnlyList<TaskSpec> slice in pages)
        {
            byte[] uncompressedPage = SerializeLegacyV1PackedSpecPage(slice);
            L3CompressionCodec actualCodec = L3CompressionCodec.Raw;
            ReadOnlySpan<byte> stored = uncompressedPage;
            byte[]? compressedBuf = null;
            if (codec == L3CompressionCodec.Brotli && uncompressedPage.Length >= 64)
            {
                compressedBuf = new byte[BrotliEncoder.GetMaxCompressedLength(uncompressedPage.Length)];
                if (BrotliEncoder.TryCompress(uncompressedPage, compressedBuf, out int written, 5, 22) && written < uncompressedPage.Length)
                {
                    actualCodec = L3CompressionCodec.Brotli;
                    stored = compressedBuf.AsSpan(0, written);
                }
            }

            uint crc = Crc32.HashToUInt32(stored);
            byte[] frame = new byte[L3SegmentFormat.PageHeaderSize + stored.Length];
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(0, 4), L3SegmentFormat.PageMagic);
            BinaryPrimitives.WriteUInt16LittleEndian(frame.AsSpan(4, 2), 1);
            frame[6] = (byte)actualCodec;
            BinaryPrimitives.WriteInt64LittleEndian(frame.AsSpan(8, 8), runningOrd);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(16, 4), slice.Count);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(20, 4), uncompressedPage.Length);
            BinaryPrimitives.WriteInt32LittleEndian(frame.AsSpan(24, 4), stored.Length);
            BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(28, 4), crc);
            stored.CopyTo(frame.AsSpan(L3SegmentFormat.PageHeaderSize));

            long offset = ms.Position;
            ms.Write(frame);
            dir.Add((runningOrd, slice.Count, offset, frame.Length));
            runningOrd += slice.Count;
        }

        long dirOffset = ms.Position;
        foreach (var entry in dir)
        {
            byte[] dirBytes = new byte[L3SegmentFormat.DirectoryEntrySize];
            BinaryPrimitives.WriteInt64LittleEndian(dirBytes.AsSpan(0, 8), entry.StartOrd);
            BinaryPrimitives.WriteInt32LittleEndian(dirBytes.AsSpan(8, 4), entry.Count);
            BinaryPrimitives.WriteInt64LittleEndian(dirBytes.AsSpan(12, 8), entry.Offset);
            BinaryPrimitives.WriteInt32LittleEndian(dirBytes.AsSpan(20, 4), entry.FrameLen);
            ms.Write(dirBytes);
        }

        long totalLen = ms.Position + L3SegmentFormat.FooterSize;
        byte[] footer = new byte[L3SegmentFormat.FooterSize];
        BinaryPrimitives.WriteInt64LittleEndian(footer.AsSpan(0, 8), dirOffset);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(8, 4), dir.Count);
        BinaryPrimitives.WriteInt64LittleEndian(footer.AsSpan(12, 8), 0);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(20, 4), 0);
        BinaryPrimitives.WriteInt64LittleEndian(footer.AsSpan(24, 8), runningOrd);
        BinaryPrimitives.WriteInt64LittleEndian(footer.AsSpan(32, 8), totalLen);
        BinaryPrimitives.WriteInt32LittleEndian(footer.AsSpan(40, 4), 0);

        byte[] prefix = [.. ms.ToArray(), .. footer.AsSpan(0, 44).ToArray()];
        byte[] sha = SHA256.HashData(prefix);
        sha.CopyTo(footer.AsSpan(44, 32));
        BinaryPrimitives.WriteUInt32LittleEndian(footer.AsSpan(76, 4), L3SegmentFormat.FooterMagic);
        ms.Write(footer);
        return ms.ToArray();
    }

    private static byte[] SerializeLegacyV1PackedSpecPage(IReadOnlyList<TaskSpec> specs)
    {
        // Exact pre-Batch-1 V1 layout: [sharedTemplateLen][TaskSpec proto][count][offsets...][arena items WITHOUT mode byte]
        ArrayBufferWriter<byte> protoWriter = new(specs.Count * 96);
        WriteV1TaskSpec(protoWriter, specs[0]);
        int sharedLen = protoWriter.WrittenCount;

        ArrayBufferWriter<byte> arena = new(specs.Count * 64);
        int[] offsets = new int[specs.Count + 1];
        for (int i = 0; i < specs.Count; i++)
        {
            offsets[i] = arena.WrittenCount;
            WriteV1OptionalString(arena, specs[i].BusinessKey);
            WriteV1Bytes(arena, specs[i].InputUtf8Json.Span);
            WriteV1Int32(arena, specs[i].Priority);
            bool hasReq = specs[i].DeclarativeRequest is not null;
            WriteV1Byte(arena, hasReq ? (byte)1 : (byte)0);
            if (specs[i].DeclarativeRequest is RequestSpec req)
            {
                WriteV1String(arena, req.Method);
                WriteV1String(arena, req.RequestUri.OriginalString);
                WriteV1RequestBody(arena, req.Body);
            }
        }

        offsets[specs.Count] = arena.WrittenCount;
        int tableBytes = 4 + ((specs.Count + 1) * 4);
        byte[] page = new byte[4 + sharedLen + tableBytes + arena.WrittenCount];
        BinaryPrimitives.WriteInt32LittleEndian(page.AsSpan(0, 4), sharedLen);
        protoWriter.WrittenSpan.CopyTo(page.AsSpan(4));
        Span<byte> body = page.AsSpan(4 + sharedLen);
        BinaryPrimitives.WriteInt32LittleEndian(body[0..4], specs.Count);
        for (int i = 0; i <= specs.Count; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(body.Slice(4 + (i * 4), 4), offsets[i]);
        }

        arena.WrittenSpan.CopyTo(body[tableBytes..]);
        return page;
    }

    private static void WriteV1TaskSpec(ArrayBufferWriter<byte> w, TaskSpec s)
    {
        WriteV1Int32(w, (int)s.Kind);
        WriteV1String(w, s.SpiderId.Value);
        WriteV1String(w, s.SpiderVersion.PackageId);
        WriteV1String(w, s.SpiderVersion.Version);
        WriteV1String(w, s.SpiderVersion.ContentHash);
        WriteV1String(w, s.TargetName);
        WriteV1String(w, s.SchemaId);
        WriteV1Bytes(w, s.InputUtf8Json.Span);
        WriteV1Byte(w, 0); // LargeInputRef null
        if (s.DeclarativeRequest is null)
        {
            WriteV1Byte(w, 0);
        }
        else
        {
            RequestSpec req = s.DeclarativeRequest;
            WriteV1Byte(w, 1);
            WriteV1String(w, req.Method);
            WriteV1String(w, req.RequestUri.OriginalString);
            WriteV1String(w, req.Target.SourceId);
            WriteV1OptionalString(w, req.Target.AllowedOrigin?.AbsoluteUri);
            WriteV1String(w, req.Target.AuthorizationScope);
            WriteV1OptionalString(w, req.Target.SessionId);
            WriteV1String(w, req.Target.TransportId);
            WriteV1OptionalString(w, req.Target.TargetPathOrUri);
            WriteV1Int32(w, req.Headers.Count);
            foreach ((string k, IReadOnlyList<string> vals) in req.Headers)
            {
                WriteV1String(w, k);
                WriteV1Int32(w, vals.Count);
                foreach (string v in vals)
                {
                    WriteV1String(w, v);
                }
            }

            WriteV1RequestBody(w, req.Body);
            WriteV1Int32(w, (int)req.ResponseMode);
            WriteV1Int32(w, (int)req.Idempotency);
            WriteV1Int64(w, req.Timeout.Ticks);
            WriteV1RetryPolicy(w, req.RetryPolicy);
            WriteV1DedupPolicy(w, req.DedupPolicy);
            WriteV1OptionalString(w, req.HandlerId);
            WriteV1OptionalString(w, req.SessionAffinityKey);
            WriteV1Int32(w, req.Priority);
            WriteV1Byte(w, req.DueAtUtc.HasValue ? (byte)1 : (byte)0);
            if (req.DueAtUtc.HasValue)
            {
                WriteV1Int64(w, req.DueAtUtc.Value.UtcTicks);
            }

            WriteV1Byte(w, req.DeadlineUtc.HasValue ? (byte)1 : (byte)0);
            if (req.DeadlineUtc.HasValue)
            {
                WriteV1Int64(w, req.DeadlineUtc.Value.UtcTicks);
            }
        }

        WriteV1OptionalString(w, s.BusinessKey);
        WriteV1String(w, s.TenantId.Value);
        WriteV1String(w, s.SolutionId.Value);
        WriteV1String(w, s.SourceId);
        WriteV1String(w, s.AuthorizationScope);
        WriteV1OptionalString(w, s.SessionAffinityKey);
        WriteV1Int32(w, s.Priority);
        WriteV1Byte(w, s.DueAtUtc.HasValue ? (byte)1 : (byte)0);
        if (s.DueAtUtc.HasValue)
        {
            WriteV1Int64(w, s.DueAtUtc.Value.UtcTicks);
        }

        WriteV1Byte(w, s.DeadlineUtc.HasValue ? (byte)1 : (byte)0);
        if (s.DeadlineUtc.HasValue)
        {
            WriteV1Int64(w, s.DeadlineUtc.Value.UtcTicks);
        }

        WriteV1DedupPolicy(w, s.DedupPolicy);
        WriteV1RetryPolicy(w, s.RetryPolicy);
        WriteV1Byte(w, s.ParentTaskId.HasValue ? (byte)1 : (byte)0);
        if (s.ParentTaskId.HasValue)
        {
            WriteV1Int64(w, s.ParentTaskId.Value.Value);
        }
    }

    private static void WriteV1RequestBody(ArrayBufferWriter<byte> w, RequestBodySpec body)
    {
        WriteV1Byte(w, (byte)body.Kind);
        if (body.Kind is RequestBodyKind.Utf8Json or RequestBodyKind.Bytes)
        {
            WriteV1Bytes(w, body.PayloadBytes.Span);
            WriteV1OptionalString(w, body.ContentType);
        }
    }

    private static void WriteV1DedupPolicy(ArrayBufferWriter<byte> w, DedupPolicy p)
    {
        WriteV1Int32(w, (int)p.ScopeKind);
        WriteV1Byte(w, p.Enabled ? (byte)1 : (byte)0);
        WriteV1OptionalString(w, p.CustomScopeId);
        WriteV1Byte(w, p.RefreshInterval.HasValue ? (byte)1 : (byte)0);
        if (p.RefreshInterval.HasValue)
        {
            WriteV1Int64(w, p.RefreshInterval.Value.Ticks);
        }
    }

    private static void WriteV1RetryPolicy(ArrayBufferWriter<byte> w, RetryPolicy p)
    {
        WriteV1Int32(w, p.MaxAttempts);
        WriteV1Int64(w, p.InitialDelay.Ticks);
        WriteV1Int64(w, p.MaxDelay.Ticks);
        Span<byte> d = w.GetSpan(8);
        BinaryPrimitives.WriteDoubleLittleEndian(d, p.BackoffMultiplier);
        w.Advance(8);
        WriteV1Byte(w, p.RespectRetryAfter ? (byte)1 : (byte)0);
        WriteV1Byte(w, p.MaxTotalDuration.HasValue ? (byte)1 : (byte)0);
        if (p.MaxTotalDuration.HasValue)
        {
            WriteV1Int64(w, p.MaxTotalDuration.Value.Ticks);
        }
    }

    private static void WriteV1Byte(ArrayBufferWriter<byte> w, byte v) { w.GetSpan(1)[0] = v; w.Advance(1); }
    private static void WriteV1Int32(ArrayBufferWriter<byte> w, int v) { BinaryPrimitives.WriteInt32LittleEndian(w.GetSpan(4), v); w.Advance(4); }
    private static void WriteV1Int64(ArrayBufferWriter<byte> w, long v) { BinaryPrimitives.WriteInt64LittleEndian(w.GetSpan(8), v); w.Advance(8); }
    private static void WriteV1Bytes(ArrayBufferWriter<byte> w, ReadOnlySpan<byte> b) { WriteV1Int32(w, b.Length); b.CopyTo(w.GetSpan(b.Length)); w.Advance(b.Length); }
    private static void WriteV1String(ArrayBufferWriter<byte> w, string s) { byte[] utf8 = Encoding.UTF8.GetBytes(s); WriteV1Bytes(w, utf8); }
    private static void WriteV1OptionalString(ArrayBufferWriter<byte> w, string? s) { if (s is null) { WriteV1Byte(w, 0); } else { WriteV1Byte(w, 1); WriteV1String(w, s); } }

    private static void AssertTaskSpecEquivalent(TaskSpec expected, TaskSpec actual)
    {
        Assert.Equal(expected.Kind, actual.Kind);
        Assert.Equal(expected.SpiderId, actual.SpiderId);
        Assert.Equal(expected.SpiderVersion, actual.SpiderVersion);
        Assert.Equal(expected.TargetName, actual.TargetName);
        Assert.Equal(expected.SchemaId, actual.SchemaId);
        Assert.True(expected.InputUtf8Json.Span.SequenceEqual(actual.InputUtf8Json.Span));
        Assert.Equal(expected.BusinessKey, actual.BusinessKey);
        Assert.Equal(expected.TenantId, actual.TenantId);
        Assert.Equal(expected.SolutionId, actual.SolutionId);
        Assert.Equal(expected.SourceId, actual.SourceId);
        Assert.Equal(expected.AuthorizationScope, actual.AuthorizationScope);
        Assert.Equal(expected.Priority, actual.Priority);
        Assert.Equal(expected.DeclarativeRequest?.Method, actual.DeclarativeRequest?.Method);
        Assert.Equal(expected.DeclarativeRequest?.RequestUri.OriginalString, actual.DeclarativeRequest?.RequestUri.OriginalString);
        Assert.Equal(expected.DeclarativeRequest?.ResponseMode, actual.DeclarativeRequest?.ResponseMode);
    }

    private sealed class CountingByteRangeSource(byte[] data) : IL3ByteRangeSource
    {
        private long _bytesRead;

        public long ByteLength => data.Length;
        public long BytesRead => Interlocked.Read(ref _bytesRead);

        public void ResetBytesRead() => Interlocked.Exchange(ref _bytesRead, 0);

        public ValueTask<int> ReadRangeAsync(long offset, Memory<byte> destination, CancellationToken ct = default)
        {
            int available = Math.Max(0, data.Length - (int)offset);
            int toCopy = Math.Min(available, destination.Length);
            data.AsSpan((int)offset, toCopy).CopyTo(destination.Span);
            Interlocked.Add(ref _bytesRead, toCopy);
            return ValueTask.FromResult(toCopy);
        }
    }
}
