using System.IO.Compression;
using System.Security.Cryptography;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Byte-range reader abstraction decoupled from physical storage (<see cref="ISegmentStore"/>, <see cref="IObjectStore"/>, or <see cref="Stream"/>).
/// </summary>
public interface IL3ByteRangeSource
{
    /// <summary>
    /// Gets the total byte length of the sealed segment.
    /// </summary>
    long ByteLength { get; }

    /// <summary>
    /// Reads <paramref name="destination"/> starting at <paramref name="offset"/>.
    /// </summary>
    ValueTask<int> ReadRangeAsync(long offset, Memory<byte> destination, CancellationToken ct = default);
}

/// <summary>
/// <see cref="IL3ByteRangeSource"/> adapter backed by <see cref="ISegmentStore"/>.
/// </summary>
public sealed class SegmentStoreByteRangeSource(ISegmentStore segmentStore, SegmentId segmentId, long byteLength)
    : IL3ByteRangeSource
{
    /// <inheritdoc />
    public long ByteLength { get; } = byteLength;

    /// <inheritdoc />
    public ValueTask<int> ReadRangeAsync(long offset, Memory<byte> destination, CancellationToken ct = default) =>
        segmentStore.ReadRangeAsync(segmentId, offset, destination, ct);
}

/// <summary>
/// <see cref="IL3ByteRangeSource"/> adapter backed by <see cref="IObjectStore"/>.
/// </summary>
public sealed class ObjectStoreByteRangeSource(IObjectStore objectStore, string bucket, string key, long byteLength)
    : IL3ByteRangeSource
{
    /// <inheritdoc />
    public long ByteLength { get; } = byteLength;

    /// <inheritdoc />
    public ValueTask<int> ReadRangeAsync(long offset, Memory<byte> destination, CancellationToken ct = default) =>
        objectStore.GetRangeAsync(bucket, key, offset, destination, ct);
}

/// <summary>
/// <see cref="IL3ByteRangeSource"/> adapter backed by a seekable <see cref="Stream"/>.
/// </summary>
public sealed class StreamByteRangeSource(Stream stream) : IL3ByteRangeSource
{
    /// <inheritdoc />
    public long ByteLength => stream.Length;

    /// <inheritdoc />
    public async ValueTask<int> ReadRangeAsync(long offset, Memory<byte> destination, CancellationToken ct = default)
    {
        stream.Seek(offset, SeekOrigin.Begin);
        int total = 0;
        while (total < destination.Length)
        {
            int read = await stream.ReadAsync(destination[total..], ct).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            total += read;
        }

        return total;
    }
}

/// <summary>
/// Random-access reader for versioned immutable L3 segments (<c>MGL3</c> v1), verifying page CRC32 checksums,
/// never decompressing whole segments for point/batch reads, and implementing <see cref="IL3BlockTaskSource"/>
/// for L2 block expansion (<c>TECHNICAL-SPEC.md</c> §7.1–7.4, <c>W13</c>, <c>W14</c>).
/// </summary>
public sealed class L3SegmentReader
{
    private readonly IL3ByteRangeSource _source;
    private readonly L3SegmentFormat.SegmentHeader _header;
    private readonly L3SegmentFormat.SegmentFooter _footer;
    private readonly L3SegmentFormat.PageDirectoryEntry[] _directory;
    private readonly L3TaskTemplate? _template;
    private readonly L3RangeDefinition? _rangeDef;
    private readonly BinaryFuse16SegmentFilter? _filter;
    private readonly int _maxUncompressedPageBytes;
    private readonly int _maxPageFrameBytes;

    private L3SegmentReader(
        IL3ByteRangeSource source,
        L3SegmentFormat.SegmentHeader header,
        L3SegmentFormat.SegmentFooter footer,
        L3SegmentFormat.PageDirectoryEntry[] directory,
        L3TaskTemplate? template,
        L3RangeDefinition? rangeDef,
        BinaryFuse16SegmentFilter? filter,
        int maxUncompressedPageBytes,
        int maxPageFrameBytes)
    {
        _source = source;
        _header = header;
        _footer = footer;
        _directory = directory;
        _template = template;
        _rangeDef = rangeDef;
        _filter = filter;
        _maxUncompressedPageBytes = maxUncompressedPageBytes;
        _maxPageFrameBytes = maxPageFrameBytes;
    }

    /// <summary>Gets the parsed segment header.</summary>
    public L3SegmentFormat.SegmentHeader Header => _header;

    /// <summary>Gets the parsed segment footer.</summary>
    public L3SegmentFormat.SegmentFooter Footer => _footer;

    /// <summary>Gets the sparse page directory entries.</summary>
    public IReadOnlyList<L3SegmentFormat.PageDirectoryEntry> Directory => _directory;

    /// <summary>Gets the optional embedded <see cref="BinaryFuse16SegmentFilter"/>.</summary>
    public BinaryFuse16SegmentFilter? Filter => _filter;

    /// <summary>Gets the total number of logical records inside this segment.</summary>
    public long TotalRecordCount => _footer.TotalRecordCount;

    /// <summary>
    /// Opens an L3 segment via byte-range reads of header, footer, directory, and optional template/filter
    /// without decompressing any data pages (<c>TECHNICAL-SPEC.md</c> §7.4).
    /// </summary>
    public static async ValueTask<L3SegmentReader> OpenAsync(
        IL3ByteRangeSource source,
        bool verifyFullSegmentDigest = false,
        CancellationToken ct = default,
        int maxUncompressedPageBytes = L3SegmentFormat.DefaultMaxUncompressedPageBytes)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxUncompressedPageBytes);
        if (source.ByteLength < L3SegmentFormat.SegmentHeaderSize + L3SegmentFormat.FooterSize)
        {
            throw new InvalidDataException("L3 segment is smaller than minimum header+footer envelope.");
        }

        int brotliBound = BrotliEncoder.GetMaxCompressedLength(maxUncompressedPageBytes);
        int maxCompressedPayload = Math.Min(
            int.MaxValue - L3SegmentFormat.PageHeaderSize,
            Math.Max(maxUncompressedPageBytes, brotliBound > 0 ? brotliBound : maxUncompressedPageBytes));
        int maxPageFrameBytes = checked(L3SegmentFormat.PageHeaderSize + maxCompressedPayload);

        byte[] headerBuf = new byte[L3SegmentFormat.SegmentHeaderSize];
        await ReadExactAsync(source, 0, headerBuf, ct).ConfigureAwait(false);
        L3SegmentFormat.SegmentHeader header = L3SegmentFormat.ReadSegmentHeader(headerBuf);

        byte[] footerBuf = new byte[L3SegmentFormat.FooterSize];
        await ReadExactAsync(source, source.ByteLength - L3SegmentFormat.FooterSize, footerBuf, ct).ConfigureAwait(false);
        L3SegmentFormat.SegmentFooter footer = L3SegmentFormat.ReadFooter(footerBuf);

        if (footer.TotalByteLength != source.ByteLength)
        {
            throw new InvalidDataException(
                $"L3 segment byte length mismatch: footer={footer.TotalByteLength}, actual={source.ByteLength}.");
        }

        long bodyEnd = source.ByteLength - L3SegmentFormat.FooterSize;
        long templateEnd = (long)L3SegmentFormat.SegmentHeaderSize + header.TemplateSectionLength;
        if (header.TemplateSectionLength < 0 ||
            header.TemplateSectionLength > L3SegmentFormat.MaxHeaderMetadataBytes ||
            templateEnd > footer.DirectoryOffset ||
            templateEnd > bodyEnd)
        {
            throw new InvalidDataException(
                $"L3 segment TemplateSectionLength ({header.TemplateSectionLength}) is out of bounds.");
        }

        if (verifyFullSegmentDigest)
        {
            await VerifyContentSha256Async(source, footer, ct).ConfigureAwait(false);
        }

        L3TaskTemplate? template = null;
        if (header.TemplateSectionLength > 0)
        {
            byte[] tplBuf = new byte[header.TemplateSectionLength];
            await ReadExactAsync(source, L3SegmentFormat.SegmentHeaderSize, tplBuf, ct).ConfigureAwait(false);
            template = L3BinaryCodec.DeserializeTemplate(tplBuf);
        }

        long dirBytesLong = (long)footer.DirectoryCount * L3SegmentFormat.DirectoryEntrySize;
        if (footer.DirectoryCount < 0 ||
            dirBytesLong > L3SegmentFormat.MaxPageIndexBytes ||
            footer.DirectoryOffset < templateEnd ||
            dirBytesLong > bodyEnd - footer.DirectoryOffset)
        {
            throw new InvalidDataException("L3 segment sparse page directory exceeds allowed bounds.");
        }

        L3SegmentFormat.PageDirectoryEntry[] directory = footer.DirectoryCount == 0
            ? []
            : new L3SegmentFormat.PageDirectoryEntry[footer.DirectoryCount];
        if (footer.DirectoryCount > 0)
        {
            byte[] dirBuf = new byte[(int)dirBytesLong];
            await ReadExactAsync(source, footer.DirectoryOffset, dirBuf, ct).ConfigureAwait(false);
            long minNextPageOffset = templateEnd;
            for (int i = 0; i < footer.DirectoryCount; i++)
            {
                L3SegmentFormat.PageDirectoryEntry entry = L3SegmentFormat.ReadDirectoryEntry(
                    dirBuf.AsSpan(i * L3SegmentFormat.DirectoryEntrySize, L3SegmentFormat.DirectoryEntrySize));
                if (entry.StartLocalOrdinal < 0 ||
                    entry.RecordCount < 0 ||
                    entry.TotalPageByteLength < L3SegmentFormat.PageHeaderSize ||
                    entry.TotalPageByteLength > maxPageFrameBytes ||
                    entry.PageFileOffset < minNextPageOffset ||
                    entry.PageFileOffset > footer.DirectoryOffset ||
                    entry.TotalPageByteLength > footer.DirectoryOffset - entry.PageFileOffset)
                {
                    throw new InvalidDataException($"L3 segment page directory entry {i} is out of bounds or overlapping.");
                }

                minNextPageOffset = entry.PageFileOffset + entry.TotalPageByteLength;
                directory[i] = entry;
            }
        }

        L3RangeDefinition? rangeDef = null;
        if (header.LayoutKind == L3TaskLayoutKind.RangeBlock && directory.Length == 1)
        {
            byte[] pageBuf = new byte[directory[0].TotalPageByteLength];
            await ReadExactAsync(source, directory[0].PageFileOffset, pageBuf, ct).ConfigureAwait(false);
            (_, byte[] raw) = L3SegmentFormat.DecodeAndVerifyPage(pageBuf, maxUncompressedPageBytes);
            rangeDef = L3BinaryCodec.DeserializeRangePayload(raw);
        }

        BinaryFuse16SegmentFilter? filter = null;
        if (footer.FilterOffset > 0 && footer.FilterLength > 0)
        {
            if (footer.FilterLength > L3SegmentFormat.MaxColdFilterBytes ||
                footer.FilterOffset > bodyEnd ||
                footer.FilterLength > bodyEnd - footer.FilterOffset)
            {
                throw new InvalidDataException($"L3 segment cold filter length ({footer.FilterLength}) exceeds allowed bounds.");
            }

            byte[] filterBuf = new byte[footer.FilterLength];
            await ReadExactAsync(source, footer.FilterOffset, filterBuf, ct).ConfigureAwait(false);
            filter = BinaryFuse16SegmentFilter.Deserialize(filterBuf);
        }

        return new L3SegmentReader(source, header, footer, directory, template, rangeDef, filter, maxUncompressedPageBytes, maxPageFrameBytes);
    }

    /// <summary>
    /// Reads and verifies the single page containing <paramref name="localOrdinal"/> and returns its <see cref="TaskSpec"/>.
    /// Never decompresses unrelated pages.
    /// </summary>
    public async ValueTask<TaskSpec> ReadTaskAtAsync(long localOrdinal, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(localOrdinal);
        if (localOrdinal >= _footer.TotalRecordCount)
        {
            throw new ArgumentOutOfRangeException(nameof(localOrdinal));
        }

        if (_header.LayoutKind == L3TaskLayoutKind.RangeBlock)
        {
            long paramVal = _rangeDef!.Value.ValueAt(localOrdinal);
            return _template!.Materialize(paramVal);
        }

        int pageIdx = FindPageIndex(localOrdinal);
        L3SegmentFormat.PageDirectoryEntry entry = _directory[pageIdx];
        TaskSpec[] pageTasks = await ReadAndDecodePageAsync(entry, ct).ConfigureAwait(false);
        int inPageIndex = checked((int)(localOrdinal - entry.StartLocalOrdinal));
        return pageTasks[inPageIndex];
    }

    /// <summary>
    /// Reads a contiguous range of up to <paramref name="maxCount"/> tasks starting at <paramref name="startOrdinal"/>,
    /// reading and CRC-verifying only the spanning page(s).
    /// </summary>
    public async ValueTask<IReadOnlyList<L3MaterializedTask>> ReadRangeAsync(
        long startOrdinal,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(startOrdinal);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCount);

        if (startOrdinal >= _footer.TotalRecordCount)
        {
            return [];
        }

        int take = (int)Math.Min(maxCount, _footer.TotalRecordCount - startOrdinal);
        List<L3MaterializedTask> result = new(take);

        if (_header.LayoutKind == L3TaskLayoutKind.RangeBlock)
        {
            L3RangeDefinition range = _rangeDef!.Value;
            L3TaskTemplate tpl = _template!;
            for (int i = 0; i < take; i++)
            {
                long ord = startOrdinal + i;
                result.Add(new L3MaterializedTask(ord, tpl.Materialize(range.ValueAt(ord))));
            }

            return result;
        }

        long cursor = startOrdinal;
        long targetEnd = startOrdinal + take;
        while (cursor < targetEnd)
        {
            int pageIdx = FindPageIndex(cursor);
            L3SegmentFormat.PageDirectoryEntry entry = _directory[pageIdx];
            TaskSpec[] pageTasks = await ReadAndDecodePageAsync(entry, ct).ConfigureAwait(false);

            int startInPage = checked((int)(cursor - entry.StartLocalOrdinal));
            int availInPage = pageTasks.Length - startInPage;
            int toCopy = Math.Min(availInPage, checked((int)(targetEnd - cursor)));

            for (int i = 0; i < toCopy; i++)
            {
                result.Add(new L3MaterializedTask(cursor + i, pageTasks[startInPage + i]));
            }

            cursor += toCopy;
        }

        return result;
    }

    private async ValueTask<TaskSpec[]> ReadAndDecodePageAsync(
        L3SegmentFormat.PageDirectoryEntry entry,
        CancellationToken ct)
    {
        if (entry.TotalPageByteLength < L3SegmentFormat.PageHeaderSize || entry.TotalPageByteLength > _maxPageFrameBytes)
        {
            throw new InvalidDataException(
                $"L3 page frame byte length ({entry.TotalPageByteLength}) exceeds allowed limit ({_maxPageFrameBytes}).");
        }

        byte[] pageBytes = new byte[entry.TotalPageByteLength];
        await ReadExactAsync(_source, entry.PageFileOffset, pageBytes, ct).ConfigureAwait(false);
        (_, byte[] uncompressed) = L3SegmentFormat.DecodeAndVerifyPage(pageBytes, _maxUncompressedPageBytes);

        return _header.LayoutKind switch
        {
            L3TaskLayoutKind.ExplicitTask => L3BinaryCodec.DeserializeExplicitPage(uncompressed),
            L3TaskLayoutKind.TemplateBlock => L3BinaryCodec.DeserializeTemplatePage(uncompressed, _template!),
            L3TaskLayoutKind.PackedSpecBlock => L3BinaryCodec.DeserializePackedSpecPage(uncompressed),
            _ => throw new NotSupportedException($"Unsupported layout kind {_header.LayoutKind}."),
        };
    }

    private int FindPageIndex(long localOrdinal)
    {
        int lo = 0;
        int hi = _directory.Length - 1;
        while (lo <= hi)
        {
            int mid = lo + ((hi - lo) / 2);
            L3SegmentFormat.PageDirectoryEntry entry = _directory[mid];
            if (localOrdinal < entry.StartLocalOrdinal)
            {
                hi = mid - 1;
            }
            else if (localOrdinal >= entry.StartLocalOrdinal + entry.RecordCount)
            {
                lo = mid + 1;
            }
            else
            {
                return mid;
            }
        }

        throw new ArgumentOutOfRangeException(nameof(localOrdinal), $"Ordinal {localOrdinal} not covered by L3 page directory.");
    }

    private static async ValueTask VerifyContentSha256Async(
        IL3ByteRangeSource source,
        L3SegmentFormat.SegmentFooter footer,
        CancellationToken ct)
    {
        long bodyEnd = source.ByteLength - 36;
        using IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[] chunk = new byte[64 * 1024];
        long offset = 0;

        while (offset < bodyEnd)
        {
            int toRead = (int)Math.Min(chunk.Length, bodyEnd - offset);
            await ReadExactAsync(source, offset, chunk.AsMemory(0, toRead), ct).ConfigureAwait(false);
            sha.AppendData(chunk.AsSpan(0, toRead));
            offset += toRead;
        }

        Span<byte> computed = stackalloc byte[32];
        sha.GetHashAndReset(computed);
        if (!CryptographicOperations.FixedTimeEquals(computed, footer.ContentSha256))
        {
            throw new InvalidDataException("L3 segment SHA-256 footer integrity verification failed.");
        }
    }

    private static async ValueTask ReadExactAsync(
        IL3ByteRangeSource source,
        long offset,
        Memory<byte> destination,
        CancellationToken ct)
    {
        int read = await source.ReadRangeAsync(offset, destination, ct).ConfigureAwait(false);
        if (read != destination.Length)
        {
            throw new EndOfStreamException(
                $"Short read on L3 segment at offset {offset}: expected {destination.Length} bytes, got {read}.");
        }
    }
}

/// <summary>
/// <see cref="IL3BlockTaskSource"/> implementation resolving <see cref="SegmentManifestRecord"/> instances
/// through a caller-supplied store resolver and delegating page reads/verification to <see cref="L3SegmentReader"/>.
/// </summary>
public sealed class SegmentStoreL3BlockTaskSource : IL3BlockTaskSource
{
    private readonly Func<SegmentManifestRecord, CancellationToken, ValueTask<IL3ByteRangeSource>> _openSourceAsync;
    private readonly bool _verifyDigestOnOpen;

    /// <summary>
    /// Initializes a new <see cref="SegmentStoreL3BlockTaskSource"/>.
    /// </summary>
    public SegmentStoreL3BlockTaskSource(
        Func<SegmentManifestRecord, CancellationToken, ValueTask<IL3ByteRangeSource>> openSourceAsync,
        bool verifyDigestOnOpen = false)
    {
        ArgumentNullException.ThrowIfNull(openSourceAsync);
        _openSourceAsync = openSourceAsync;
        _verifyDigestOnOpen = verifyDigestOnOpen;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<L3MaterializedTask>> ReadRangeAsync(
        RunId runId,
        SegmentManifestRecord manifest,
        long startOrdinal,
        int maxCount,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);
        IL3ByteRangeSource source = await _openSourceAsync(manifest, ct).ConfigureAwait(false);
        L3SegmentReader reader = await L3SegmentReader.OpenAsync(source, _verifyDigestOnOpen, ct).ConfigureAwait(false);
        IReadOnlyList<L3MaterializedTask> raw = await reader.ReadRangeAsync(startOrdinal, maxCount, ct).ConfigureAwait(false);
        List<L3MaterializedTask> enriched = new(raw.Count);
        for (int i = 0; i < raw.Count; i++)
        {
            L3MaterializedTask item = raw[i];
            DedupKey key = item.PrecomputedDedupKey ?? DedupKeyFactory.CreateForTask(runId, item.Spec);
            enriched.Add(item with { PrecomputedDedupKey = key });
        }

        return enriched;
    }
}
