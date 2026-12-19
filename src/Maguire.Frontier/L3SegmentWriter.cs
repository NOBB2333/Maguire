using System.Buffers.Binary;
using System.Security.Cryptography;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Options configuring <see cref="L3SegmentWriter"/> page target sizes, codec, and optional embedded Binary Fuse filter.
/// </summary>
public sealed class L3SegmentWriterOptions
{
    /// <summary>
    /// Gets the target uncompressed page size in bytes (<c>64 KiB – 1 MiB</c>, defaults to 64 KiB).
    /// </summary>
    public int PageTargetBytes { get; init; } = L3SegmentFormat.DefaultPageTargetBytes;

    /// <summary>
    /// Gets the requested per-page compression codec (defaults to <see cref="L3CompressionCodec.Raw"/>).
    /// </summary>
    public L3CompressionCodec Codec { get; init; } = L3CompressionCodec.Raw;

    /// <summary>
    /// Gets a value indicating whether a <see cref="BinaryFuse16SegmentFilter"/> is built and embedded on seal (defaults to <see langword="true"/>).
    /// </summary>
    public bool EmbedBinaryFuseFilter { get; init; } = true;

    /// <summary>
    /// Gets the monotonic creation epoch recorded in the segment header.
    /// </summary>
    public long CreationEpoch { get; init; } = 1;
}

/// <summary>
/// Sealed output summary produced by <see cref="L3SegmentWriter"/>.
/// </summary>
/// <param name="Manifest">Immutable segment manifest.</param>
/// <param name="Filter">Optional embedded <see cref="BinaryFuse16SegmentFilter"/>.</param>
public sealed record WrittenL3Segment(
    SegmentManifest Manifest,
    BinaryFuse16SegmentFilter? Filter);

/// <summary>
/// Streaming page-oriented writer for immutable L3 cold segments supporting all four task encodings:
/// <see cref="L3TaskLayoutKind.ExplicitTask"/>, <see cref="L3TaskLayoutKind.TemplateBlock"/>,
/// <see cref="L3TaskLayoutKind.RangeBlock"/>, and <see cref="L3TaskLayoutKind.PackedSpecBlock"/>
/// (<c>TECHNICAL-SPEC.md</c> §7.1, §7.4).
/// </summary>
public static class L3SegmentWriter
{
    /// <summary>
    /// Writes and seals an <see cref="L3TaskLayoutKind.ExplicitTask"/> segment to <paramref name="destination"/>.
    /// </summary>
    public static ValueTask<WrittenL3Segment> WriteExplicitAsync(
        SegmentId segmentId,
        int partitionId,
        IReadOnlyList<TaskSpec> tasks,
        Stream destination,
        RunId? filterRunId = null,
        L3SegmentWriterOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return WritePagedTasksAsync(
            segmentId,
            partitionId,
            L3TaskLayoutKind.ExplicitTask,
            templateBytes: [],
            tasks,
            numericTemplateIds: null,
            stringTemplateParams: null,
            multiColumnTemplateRows: null,
            destination,
            filterRunId,
            options,
            ct);
    }

    /// <summary>
    /// Writes and seals an <see cref="L3TaskLayoutKind.PackedSpecBlock"/> segment to <paramref name="destination"/>.
    /// </summary>
    public static ValueTask<WrittenL3Segment> WritePackedSpecAsync(
        SegmentId segmentId,
        int partitionId,
        IReadOnlyList<TaskSpec> tasks,
        Stream destination,
        RunId? filterRunId = null,
        L3SegmentWriterOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return WritePagedTasksAsync(
            segmentId,
            partitionId,
            L3TaskLayoutKind.PackedSpecBlock,
            templateBytes: [],
            tasks,
            numericTemplateIds: null,
            stringTemplateParams: null,
            multiColumnTemplateRows: null,
            destination,
            filterRunId,
            options,
            ct);
    }

    /// <summary>
    /// Writes and seals a numeric-parameter <see cref="L3TaskLayoutKind.TemplateBlock"/> segment (8B per SKU/ID) to <paramref name="destination"/>.
    /// </summary>
    public static ValueTask<WrittenL3Segment> WriteTemplateNumericAsync(
        SegmentId segmentId,
        int partitionId,
        L3TaskTemplate template,
        IReadOnlyList<long> numericIds,
        Stream destination,
        RunId? filterRunId = null,
        L3SegmentWriterOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(template);
        ArgumentNullException.ThrowIfNull(numericIds);

        byte[] templateBytes = L3BinaryCodec.SerializeTemplate(template);
        return WritePagedTasksAsync(
            segmentId,
            partitionId,
            L3TaskLayoutKind.TemplateBlock,
            templateBytes,
            tasks: null,
            numericTemplateIds: numericIds,
            stringTemplateParams: null,
            multiColumnTemplateRows: null,
            destination,
            filterRunId,
            options,
            ct,
            template);
    }

    /// <summary>
    /// Writes and seals a string-parameter <see cref="L3TaskLayoutKind.TemplateBlock"/> segment to <paramref name="destination"/>.
    /// </summary>
    public static ValueTask<WrittenL3Segment> WriteTemplateStringAsync(
        SegmentId segmentId,
        int partitionId,
        L3TaskTemplate template,
        IReadOnlyList<string> parameters,
        Stream destination,
        RunId? filterRunId = null,
        L3SegmentWriterOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(template);
        ArgumentNullException.ThrowIfNull(parameters);

        byte[] templateBytes = L3BinaryCodec.SerializeTemplate(template);
        return WritePagedTasksAsync(
            segmentId,
            partitionId,
            L3TaskLayoutKind.TemplateBlock,
            templateBytes,
            tasks: null,
            numericTemplateIds: null,
            stringTemplateParams: parameters,
            multiColumnTemplateRows: null,
            destination,
            filterRunId,
            options,
            ct,
            template);
    }

    /// <summary>
    /// Writes and seals a multi-column named-parameter <see cref="L3TaskLayoutKind.TemplateBlock"/> segment to <paramref name="destination"/>.
    /// </summary>
    public static ValueTask<WrittenL3Segment> WriteTemplateMultiColumnAsync(
        SegmentId segmentId,
        int partitionId,
        L3TaskTemplate template,
        IReadOnlyList<IReadOnlyList<string>> parameterRows,
        Stream destination,
        RunId? filterRunId = null,
        L3SegmentWriterOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(template);
        ArgumentNullException.ThrowIfNull(parameterRows);

        byte[] templateBytes = L3BinaryCodec.SerializeTemplate(template);
        return WritePagedTasksAsync(
            segmentId,
            partitionId,
            L3TaskLayoutKind.TemplateBlock,
            templateBytes,
            tasks: null,
            numericTemplateIds: null,
            stringTemplateParams: null,
            multiColumnTemplateRows: parameterRows,
            destination,
            filterRunId,
            options,
            ct,
            template);
    }

    /// <summary>
    /// Writes and seals a zero-per-item <see cref="L3TaskLayoutKind.RangeBlock"/> segment to <paramref name="destination"/>.
    /// </summary>
    public static async ValueTask<WrittenL3Segment> WriteRangeBlockAsync(
        SegmentId segmentId,
        int partitionId,
        L3TaskTemplate template,
        L3RangeDefinition range,
        Stream destination,
        RunId? filterRunId = null,
        L3SegmentWriterOptions? options = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(template);
        ArgumentNullException.ThrowIfNull(destination);

        L3SegmentWriterOptions opts = ValidateOptions(options);
        byte[] templateBytes = L3BinaryCodec.SerializeTemplate(template);
        byte[] rangePagePayload = L3BinaryCodec.SerializeRangePayload(in range);
        byte[] encodedPage = L3SegmentFormat.EncodePage(opts.Codec, 0, checked((int)Math.Min(int.MaxValue, range.Count)), rangePagePayload);

        BinaryFuse16SegmentFilter? filter = null;
        if (opts.EmbedBinaryFuseFilter && filterRunId is RunId rid && range.Count <= 2_000_000)
        {
            List<UInt128> fps = new((int)range.Count);
            for (long i = 0; i < range.Count; i++)
            {
                TaskSpec spec = template.Materialize(range.ValueAt(i));
                fps.Add(DedupKeyFactory.CreateForTask(rid, spec).Fingerprint);
            }

            filter = BinaryFuse16SegmentFilter.BuildFromFingerprints(segmentId, fps);
        }

        List<(byte[] Frame, L3SegmentFormat.PageDirectoryEntry Dir)> pages =
        [
            (encodedPage, new L3SegmentFormat.PageDirectoryEntry(0, checked((int)Math.Min(int.MaxValue, range.Count)), L3SegmentFormat.SegmentHeaderSize + templateBytes.Length, encodedPage.Length)),
        ];

        return await WriteSegmentEnvelopeAsync(
            segmentId,
            partitionId,
            L3TaskLayoutKind.RangeBlock,
            templateBytes,
            pages,
            range.Count,
            filter,
            destination,
            opts,
            ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Helper that writes a pre-built segment stream directly into an <see cref="ISegmentStore"/> via <c>AppendAsync</c> + <c>SealAsync</c> + <c>PublishManifestAsync</c>.
    /// </summary>
    public static async ValueTask<SegmentManifest> WriteToSegmentStoreAsync(
        ISegmentStore segmentStore,
        SegmentId segmentId,
        long recordCount,
        Stream sealedBytesStream,
        bool publishManifest = true,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(segmentStore);
        ArgumentNullException.ThrowIfNull(sealedBytesStream);

        byte[] buffer = new byte[64 * 1024];
        while (true)
        {
            int read = await sealedBytesStream.ReadAsync(buffer, ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            await segmentStore.AppendAsync(segmentId, buffer.AsMemory(0, read), ct).ConfigureAwait(false);
        }

        SegmentManifest manifest = await segmentStore.SealAsync(segmentId, recordCount, ct).ConfigureAwait(false);
        if (publishManifest)
        {
            await segmentStore.PublishManifestAsync(manifest, ct).ConfigureAwait(false);
        }

        return manifest;
    }

    private static async ValueTask<WrittenL3Segment> WritePagedTasksAsync(
        SegmentId segmentId,
        int partitionId,
        L3TaskLayoutKind layoutKind,
        byte[] templateBytes,
        IReadOnlyList<TaskSpec>? tasks,
        IReadOnlyList<long>? numericTemplateIds,
        IReadOnlyList<string>? stringTemplateParams,
        IReadOnlyList<IReadOnlyList<string>>? multiColumnTemplateRows,
        Stream destination,
        RunId? filterRunId,
        L3SegmentWriterOptions? options,
        CancellationToken ct,
        L3TaskTemplate? template = null)
    {
        ArgumentNullException.ThrowIfNull(destination);
        L3SegmentWriterOptions opts = ValidateOptions(options);

        long totalRecords = tasks?.Count ?? numericTemplateIds?.Count ?? stringTemplateParams?.Count ?? multiColumnTemplateRows?.Count ?? 0;
        List<(byte[] Frame, L3SegmentFormat.PageDirectoryEntry Dir)> pages = [];
        List<UInt128>? filterFingerprints = opts.EmbedBinaryFuseFilter && filterRunId.HasValue
            ? new List<UInt128>((int)totalRecords)
            : null;

        long runningFileOffset = L3SegmentFormat.SegmentHeaderSize + templateBytes.Length;
        int index = 0;

        while (index < totalRecords)
        {
            long startOrdinal = index;
            int batchCount = EstimatePageBatchCount(
                layoutKind,
                tasks,
                numericTemplateIds,
                stringTemplateParams,
                multiColumnTemplateRows,
                index,
                opts.PageTargetBytes);

            byte[] pagePayload;
            if (layoutKind == L3TaskLayoutKind.ExplicitTask)
            {
                List<TaskSpec> slice = TakeSlice(tasks!, index, batchCount);
                if (filterFingerprints is not null)
                {
                    foreach (TaskSpec s in slice)
                    {
                        filterFingerprints.Add(DedupKeyFactory.CreateForTask(filterRunId!.Value, s).Fingerprint);
                    }
                }

                pagePayload = L3BinaryCodec.SerializeExplicitPage(slice);
            }
            else if (layoutKind == L3TaskLayoutKind.PackedSpecBlock)
            {
                List<TaskSpec> slice = TakeSlice(tasks!, index, batchCount);
                if (filterFingerprints is not null)
                {
                    foreach (TaskSpec s in slice)
                    {
                        filterFingerprints.Add(DedupKeyFactory.CreateForTask(filterRunId!.Value, s).Fingerprint);
                    }
                }

                pagePayload = L3BinaryCodec.SerializePackedSpecPage(slice);
            }
            else if (layoutKind == L3TaskLayoutKind.TemplateBlock && numericTemplateIds is not null)
            {
                List<long> slice = TakeSlice(numericTemplateIds, index, batchCount);
                if (filterFingerprints is not null && template is not null)
                {
                    foreach (long id in slice)
                    {
                        TaskSpec mat = template.Materialize(id);
                        filterFingerprints.Add(DedupKeyFactory.CreateForTask(filterRunId!.Value, mat).Fingerprint);
                    }
                }

                pagePayload = L3BinaryCodec.SerializeNumericTemplatePage(slice);
            }
            else if (layoutKind == L3TaskLayoutKind.TemplateBlock && stringTemplateParams is not null)
            {
                List<string> slice = TakeSlice(stringTemplateParams, index, batchCount);
                if (filterFingerprints is not null && template is not null)
                {
                    foreach (string p in slice)
                    {
                        TaskSpec mat = template.Materialize(p);
                        filterFingerprints.Add(DedupKeyFactory.CreateForTask(filterRunId!.Value, mat).Fingerprint);
                    }
                }

                pagePayload = L3BinaryCodec.SerializeStringTemplatePage(slice);
            }
            else if (layoutKind == L3TaskLayoutKind.TemplateBlock && multiColumnTemplateRows is not null && template is not null)
            {
                List<IReadOnlyList<string>> slice = TakeSlice(multiColumnTemplateRows, index, batchCount);
                if (filterFingerprints is not null)
                {
                    foreach (IReadOnlyList<string> row in slice)
                    {
                        TaskSpec mat = template.Materialize(row);
                        filterFingerprints.Add(DedupKeyFactory.CreateForTask(filterRunId!.Value, mat).Fingerprint);
                    }
                }

                pagePayload = L3BinaryCodec.SerializeMultiColumnTemplatePage(slice, template.ParameterNames.Count);
            }
            else
            {
                throw new NotSupportedException($"Unsupported L3TaskLayoutKind '{layoutKind}'.");
            }

            byte[] frame = L3SegmentFormat.EncodePage(opts.Codec, startOrdinal, batchCount, pagePayload);
            pages.Add((frame, new L3SegmentFormat.PageDirectoryEntry(startOrdinal, batchCount, runningFileOffset, frame.Length)));
            runningFileOffset += frame.Length;
            index += batchCount;
        }

        BinaryFuse16SegmentFilter? filter = filterFingerprints is not null
            ? BinaryFuse16SegmentFilter.BuildFromFingerprints(segmentId, filterFingerprints)
            : null;

        return await WriteSegmentEnvelopeAsync(
            segmentId,
            partitionId,
            layoutKind,
            templateBytes,
            pages,
            totalRecords,
            filter,
            destination,
            opts,
            ct).ConfigureAwait(false);
    }

    private static async ValueTask<WrittenL3Segment> WriteSegmentEnvelopeAsync(
        SegmentId segmentId,
        int partitionId,
        L3TaskLayoutKind layoutKind,
        byte[] templateBytes,
        List<(byte[] Frame, L3SegmentFormat.PageDirectoryEntry Dir)> pages,
        long totalRecords,
        BinaryFuse16SegmentFilter? filter,
        Stream destination,
        L3SegmentWriterOptions opts,
        CancellationToken ct)
    {
        using IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

        byte[] headerBuf = new byte[L3SegmentFormat.SegmentHeaderSize];
        L3SegmentFormat.WriteSegmentHeader(
            headerBuf,
            new L3SegmentFormat.SegmentHeader(
                L3SegmentFormat.FormatVersion,
                partitionId,
                layoutKind,
                opts.Codec,
                segmentId,
                opts.CreationEpoch,
                opts.PageTargetBytes,
                templateBytes.Length));

        await WriteAndHashAsync(destination, sha, headerBuf, ct).ConfigureAwait(false);
        long pos = headerBuf.Length;

        if (templateBytes.Length > 0)
        {
            await WriteAndHashAsync(destination, sha, templateBytes, ct).ConfigureAwait(false);
            pos += templateBytes.Length;
        }

        foreach ((byte[] frame, _) in pages)
        {
            await WriteAndHashAsync(destination, sha, frame, ct).ConfigureAwait(false);
            pos += frame.Length;
        }

        long directoryOffset = pos;
        byte[] dirBuf = new byte[pages.Count * L3SegmentFormat.DirectoryEntrySize];
        for (int i = 0; i < pages.Count; i++)
        {
            L3SegmentFormat.WriteDirectoryEntry(
                dirBuf.AsSpan(i * L3SegmentFormat.DirectoryEntrySize, L3SegmentFormat.DirectoryEntrySize),
                pages[i].Dir);
        }

        await WriteAndHashAsync(destination, sha, dirBuf, ct).ConfigureAwait(false);
        pos += dirBuf.Length;

        long filterOffset = 0;
        int filterLength = 0;
        if (filter is not null)
        {
            byte[] filterBytes = filter.Serialize();
            filterOffset = pos;
            filterLength = filterBytes.Length;
            await WriteAndHashAsync(destination, sha, filterBytes, ct).ConfigureAwait(false);
            pos += filterBytes.Length;
        }

        long totalByteLength = pos + L3SegmentFormat.FooterSize;
        byte[] footerBuf = new byte[L3SegmentFormat.FooterSize];
        L3SegmentFormat.WriteFooterPrefix(
            footerBuf.AsSpan(0, 44),
            new L3SegmentFormat.SegmentFooter(
                directoryOffset,
                pages.Count,
                filterOffset,
                filterLength,
                totalRecords,
                totalByteLength,
                []));

        sha.AppendData(footerBuf.AsSpan(0, 44));
        byte[] shaBytes = new byte[32];
        sha.GetCurrentHash(shaBytes);
        shaBytes.CopyTo(footerBuf.AsSpan(44, 32));
        BinaryPrimitives.WriteUInt32LittleEndian(footerBuf.AsSpan(76, 4), L3SegmentFormat.FooterMagic);

        await destination.WriteAsync(footerBuf, ct).ConfigureAwait(false);
        await destination.FlushAsync(ct).ConfigureAwait(false);

        // Full-file SHA-256 over the entire segment envelope (including footer digest + magic),
        // computed identically in one streaming pass for BOTH seekable AND non-seekable streams.
        sha.AppendData(footerBuf.AsSpan(44, 36));
        byte[] fullHash = sha.GetHashAndReset();
        AssetId fullDigest = AssetId.FromHashBytes(fullHash);

        SegmentManifest manifest = new(
            segmentId,
            L3SegmentFormat.FormatVersion,
            totalRecords,
            totalByteLength,
            fullDigest,
            DateTimeOffset.UtcNow);

        return new WrittenL3Segment(manifest, filter);
    }

    private static async ValueTask WriteAndHashAsync(Stream dst, IncrementalHash sha, byte[] bytes, CancellationToken ct)
    {
        sha.AppendData(bytes);
        await dst.WriteAsync(bytes, ct).ConfigureAwait(false);
    }

    private static int EstimatePageBatchCount(
        L3TaskLayoutKind layoutKind,
        IReadOnlyList<TaskSpec>? tasks,
        IReadOnlyList<long>? numericIds,
        IReadOnlyList<string>? stringParams,
        IReadOnlyList<IReadOnlyList<string>>? multiColumnRows,
        int startIndex,
        int pageTargetBytes)
    {
        int remaining = (tasks?.Count ?? numericIds?.Count ?? stringParams?.Count ?? multiColumnRows?.Count ?? 0) - startIndex;
        int estimatedBytesPerRecord = layoutKind switch
        {
            L3TaskLayoutKind.TemplateBlock when numericIds is not null => 8,
            L3TaskLayoutKind.TemplateBlock when stringParams is not null => 32,
            L3TaskLayoutKind.TemplateBlock when multiColumnRows is not null => 64,
            L3TaskLayoutKind.PackedSpecBlock => 96,
            _ => 384,
        };

        int maxRecords = Math.Clamp(pageTargetBytes / estimatedBytesPerRecord, 1, 8192);
        return Math.Min(remaining, maxRecords);
    }

    private static List<T> TakeSlice<T>(IReadOnlyList<T> source, int start, int count)
    {
        List<T> slice = new(count);
        for (int i = 0; i < count; i++)
        {
            slice.Add(source[start + i]);
        }

        return slice;
    }

    private static L3SegmentWriterOptions ValidateOptions(L3SegmentWriterOptions? options)
    {
        L3SegmentWriterOptions opts = options ?? new L3SegmentWriterOptions();
        if (opts.PageTargetBytes < L3SegmentFormat.MinPageTargetBytes ||
            opts.PageTargetBytes > L3SegmentFormat.MaxPageTargetBytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                $"PageTargetBytes must be within [{L3SegmentFormat.MinPageTargetBytes}, {L3SegmentFormat.MaxPageTargetBytes}].");
        }

        return opts;
    }
}
