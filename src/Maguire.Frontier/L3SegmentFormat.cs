using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.IO.Hashing;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Compression codec used per data page inside a versioned L3 immutable segment (<c>TECHNICAL-SPEC.md</c> §7.1, §7.4).
/// </summary>
public enum L3CompressionCodec : byte
{
    /// <summary>
    /// Uncompressed raw page payload.
    /// </summary>
    Raw = 0,

    /// <summary>
    /// Independently Brotli-compressed page payload (random page reads never decompress the full segment).
    /// </summary>
    Brotli = 1,
}

/// <summary>
/// Fixed binary format constants and wire structures for versioned L3 segments (<c>MGL3</c> v1).
/// Never serializes raw CLR struct memory.
/// </summary>
public static class L3SegmentFormat
{
    /// <summary>
    /// 4-byte segment header magic (<c>"MGL3"</c> little-endian).
    /// </summary>
    public const uint SegmentMagic = 0x334C474D;

    /// <summary>
    /// 4-byte page header magic (<c>"MGLP"</c> little-endian).
    /// </summary>
    public const uint PageMagic = 0x504C474D;

    /// <summary>
    /// 4-byte segment footer magic (<c>"MGLF"</c> little-endian).
    /// </summary>
    public const uint FooterMagic = 0x464C474D;

    /// <summary>
    /// Current binary segment format version.
    /// </summary>
    public const int FormatVersion = 1;

    /// <summary>
    /// Fixed segment header byte size.
    /// </summary>
    public const int SegmentHeaderSize = 64;

    /// <summary>
    /// Fixed page header byte size.
    /// </summary>
    public const int PageHeaderSize = 32;

    /// <summary>
    /// Fixed sparse page directory entry byte size.
    /// </summary>
    public const int DirectoryEntrySize = 24;

    /// <summary>
    /// Fixed segment footer byte size.
    /// </summary>
    public const int FooterSize = 80;

    /// <summary>
    /// Default target uncompressed page size (64 KiB, within 64 KiB–1 MiB spec range).
    /// </summary>
    public const int DefaultPageTargetBytes = 64 * 1024;

    /// <summary>
    /// Minimum allowed target uncompressed page size (64 KiB).
    /// </summary>
    public const int MinPageTargetBytes = 64 * 1024;

    /// <summary>
    /// Maximum allowed target uncompressed page size (1 MiB).
    /// </summary>
    public const int MaxPageTargetBytes = 1024 * 1024;

    /// <summary>
    /// Hard upper bound on decompressed page payload bytes protecting against decompression bombs (16 MiB).
    /// </summary>
    public const int DefaultMaxUncompressedPageBytes = 16 * 1024 * 1024;

    /// <summary>
    /// Maximum allowed header template/metadata section size (4 MiB).
    /// </summary>
    public const int MaxHeaderMetadataBytes = 4 * 1024 * 1024;

    /// <summary>
    /// Maximum allowed serialized sparse page index byte size (64 MiB).
    /// </summary>
    public const int MaxPageIndexBytes = 64 * 1024 * 1024;

    /// <summary>
    /// Maximum allowed serialized cold filter byte size (128 MiB).
    /// </summary>
    public const int MaxColdFilterBytes = 128 * 1024 * 1024;

    /// <summary>
    /// Parsed fixed 64-byte L3 segment header.
    /// </summary>
    public readonly record struct SegmentHeader(
        int FormatVersion,
        int PartitionId,
        L3TaskLayoutKind LayoutKind,
        L3CompressionCodec DefaultCodec,
        SegmentId SegmentId,
        long CreationEpoch,
        int PageTargetBytes,
        int TemplateSectionLength);

    /// <summary>
    /// Parsed fixed 32-byte L3 page header.
    /// </summary>
    public readonly record struct PageHeader(
        L3CompressionCodec Codec,
        long StartLocalOrdinal,
        int RecordCount,
        int UncompressedLength,
        int CompressedLength,
        uint PayloadCrc32);

    /// <summary>
    /// Sparse page offset directory entry enabling O(log P) page lookup without full segment decompression.
    /// </summary>
    public readonly record struct PageDirectoryEntry(
        long StartLocalOrdinal,
        int RecordCount,
        long PageFileOffset,
        int TotalPageByteLength);

    /// <summary>
    /// Parsed fixed 80-byte L3 segment footer with SHA-256 integrity digest.
    /// </summary>
    public readonly record struct SegmentFooter(
        long DirectoryOffset,
        int DirectoryCount,
        long FilterOffset,
        int FilterLength,
        long TotalRecordCount,
        long TotalByteLength,
        byte[] ContentSha256);

    internal static void WriteSegmentHeader(Span<byte> dst, in SegmentHeader header)
    {
        dst.Clear();
        BinaryPrimitives.WriteUInt32LittleEndian(dst[0..4], SegmentMagic);
        BinaryPrimitives.WriteInt32LittleEndian(dst[4..8], header.FormatVersion);
        BinaryPrimitives.WriteInt32LittleEndian(dst[8..12], header.PartitionId);
        dst[12] = (byte)header.LayoutKind;
        dst[13] = (byte)header.DefaultCodec;
        BinaryPrimitives.WriteInt64LittleEndian(dst[16..24], header.SegmentId.Value);
        BinaryPrimitives.WriteInt64LittleEndian(dst[24..32], header.CreationEpoch);
        BinaryPrimitives.WriteInt32LittleEndian(dst[32..36], header.PageTargetBytes);
        BinaryPrimitives.WriteInt32LittleEndian(dst[36..40], header.TemplateSectionLength);
    }

    internal static SegmentHeader ReadSegmentHeader(ReadOnlySpan<byte> src)
    {
        if (src.Length < SegmentHeaderSize)
        {
            throw new InvalidDataException("L3 segment header is truncated.");
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(src[0..4]);
        if (magic != SegmentMagic)
        {
            throw new InvalidDataException($"Invalid L3 segment header magic: 0x{magic:X8}.");
        }

        int version = BinaryPrimitives.ReadInt32LittleEndian(src[4..8]);
        if (version != FormatVersion)
        {
            throw new InvalidDataException($"Unsupported L3 segment format version {version}.");
        }

        int partitionId = BinaryPrimitives.ReadInt32LittleEndian(src[8..12]);
        L3TaskLayoutKind layout = (L3TaskLayoutKind)src[12];
        L3CompressionCodec codec = (L3CompressionCodec)src[13];
        SegmentId segmentId = new(BinaryPrimitives.ReadInt64LittleEndian(src[16..24]));
        long creationEpoch = BinaryPrimitives.ReadInt64LittleEndian(src[24..32]);
        int pageTargetBytes = BinaryPrimitives.ReadInt32LittleEndian(src[32..36]);
        int templateLen = BinaryPrimitives.ReadInt32LittleEndian(src[36..40]);

        if (!Enum.IsDefined(layout))
        {
            throw new InvalidDataException($"Unknown L3 layout kind: {src[12]}.");
        }

        if (!Enum.IsDefined(codec))
        {
            throw new InvalidDataException($"Unknown L3 default codec: {src[13]}.");
        }

        if (pageTargetBytes < MinPageTargetBytes || pageTargetBytes > MaxPageTargetBytes)
        {
            throw new InvalidDataException($"Invalid L3 PageTargetBytes: {pageTargetBytes}.");
        }

        if (templateLen < 0 || templateLen > MaxHeaderMetadataBytes)
        {
            throw new InvalidDataException($"L3 template/metadata length ({templateLen}) exceeds MaxHeaderMetadataBytes ({MaxHeaderMetadataBytes}).");
        }

        return new SegmentHeader(version, partitionId, layout, codec, segmentId, creationEpoch, pageTargetBytes, templateLen);
    }

    internal static byte[] EncodePage(
        L3CompressionCodec requestedCodec,
        long startLocalOrdinal,
        int recordCount,
        ReadOnlySpan<byte> uncompressedPayload)
    {
        L3CompressionCodec actualCodec = L3CompressionCodec.Raw;
        byte[]? compressedBuf = null;
        ReadOnlySpan<byte> storedPayload = uncompressedPayload;

        if (requestedCodec == L3CompressionCodec.Brotli && uncompressedPayload.Length >= 64)
        {
            int maxLen = BrotliEncoder.GetMaxCompressedLength(uncompressedPayload.Length);
            compressedBuf = new byte[maxLen];
            if (BrotliEncoder.TryCompress(uncompressedPayload, compressedBuf, out int written, quality: 5, window: 22) &&
                written < uncompressedPayload.Length)
            {
                actualCodec = L3CompressionCodec.Brotli;
                storedPayload = compressedBuf.AsSpan(0, written);
            }
        }

        uint payloadCrc = Crc32.HashToUInt32(storedPayload);
        byte[] frame = new byte[PageHeaderSize + storedPayload.Length];
        Span<byte> h = frame.AsSpan(0, PageHeaderSize);
        BinaryPrimitives.WriteUInt32LittleEndian(h[0..4], PageMagic);
        BinaryPrimitives.WriteUInt16LittleEndian(h[4..6], 1);
        h[6] = (byte)actualCodec;
        h[7] = 0;
        BinaryPrimitives.WriteInt64LittleEndian(h[8..16], startLocalOrdinal);
        BinaryPrimitives.WriteInt32LittleEndian(h[16..20], recordCount);
        BinaryPrimitives.WriteInt32LittleEndian(h[20..24], uncompressedPayload.Length);
        BinaryPrimitives.WriteInt32LittleEndian(h[24..28], storedPayload.Length);
        BinaryPrimitives.WriteUInt32LittleEndian(h[28..32], payloadCrc);

        storedPayload.CopyTo(frame.AsSpan(PageHeaderSize));
        return frame;
    }

    internal static (PageHeader Header, byte[] UncompressedPayload) DecodeAndVerifyPage(
        ReadOnlySpan<byte> pageFrame,
        int maxUncompressedPageBytes = DefaultMaxUncompressedPageBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxUncompressedPageBytes);

        if (pageFrame.Length < PageHeaderSize)
        {
            throw new InvalidDataException("L3 page frame is truncated.");
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(pageFrame[0..4]);
        if (magic != PageMagic)
        {
            throw new InvalidDataException($"Invalid L3 page magic: 0x{magic:X8}.");
        }

        ushort pageVersion = BinaryPrimitives.ReadUInt16LittleEndian(pageFrame[4..6]);
        if (pageVersion != 1)
        {
            throw new InvalidDataException($"Unsupported L3 page version {pageVersion}.");
        }

        L3CompressionCodec codec = (L3CompressionCodec)pageFrame[6];
        long startOrd = BinaryPrimitives.ReadInt64LittleEndian(pageFrame[8..16]);
        int recordCount = BinaryPrimitives.ReadInt32LittleEndian(pageFrame[16..20]);
        int uncompressedLen = BinaryPrimitives.ReadInt32LittleEndian(pageFrame[20..24]);
        int compressedLen = BinaryPrimitives.ReadInt32LittleEndian(pageFrame[24..28]);
        uint expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(pageFrame[28..32]);

        if (startOrd < 0)
        {
            throw new InvalidDataException($"Invalid negative L3 page StartLocalOrdinal {startOrd}.");
        }

        if (recordCount < 0)
        {
            throw new InvalidDataException($"Invalid negative L3 page RecordCount {recordCount}.");
        }

        if (uncompressedLen < 0 || uncompressedLen > maxUncompressedPageBytes)
        {
            throw new InvalidDataException(
                $"L3 page uncompressed length ({uncompressedLen}) is outside allowed bounds [0, {maxUncompressedPageBytes}].");
        }

        if (compressedLen < 0 || (long)PageHeaderSize + compressedLen > pageFrame.Length)
        {
            throw new InvalidDataException(
                $"L3 page frame compressed length ({compressedLen}) is invalid or truncated (frame={pageFrame.Length}).");
        }

        ReadOnlySpan<byte> payloadSlice = pageFrame.Slice(PageHeaderSize, compressedLen);
        uint actualCrc = Crc32.HashToUInt32(payloadSlice);
        if (actualCrc != expectedCrc)
        {
            throw new InvalidDataException(
                $"L3 page CRC32 mismatch at ordinal {startOrd}: expected 0x{expectedCrc:X8}, got 0x{actualCrc:X8}.");
        }

        byte[] uncompressed;
        if (codec == L3CompressionCodec.Raw)
        {
            if (compressedLen != uncompressedLen)
            {
                throw new InvalidDataException("L3 raw page compressed/uncompressed length mismatch.");
            }

            uncompressed = payloadSlice.ToArray();
        }
        else if (codec == L3CompressionCodec.Brotli)
        {
            uncompressed = DecompressBrotliBounded(payloadSlice, uncompressedLen, maxUncompressedPageBytes, startOrd);
        }
        else
        {
            throw new InvalidDataException($"Unsupported L3 page codec {(byte)codec}.");
        }

        return (new PageHeader(codec, startOrd, recordCount, uncompressedLen, compressedLen, expectedCrc), uncompressed);
    }

    private static byte[] DecompressBrotliBounded(
        ReadOnlySpan<byte> compressed,
        int expectedUncompressedLen,
        int maxUncompressedPageBytes,
        long startOrd)
    {
        if (expectedUncompressedLen < 0 || expectedUncompressedLen > maxUncompressedPageBytes)
        {
            throw new InvalidDataException(
                $"L3 page at ordinal {startOrd} exceeds decompression cap ({maxUncompressedPageBytes} bytes).");
        }

        using BrotliDecoder decoder = new();
        byte[] output = expectedUncompressedLen == 0 ? [] : new byte[expectedUncompressedLen];
        ReadOnlySpan<byte> src = compressed;
        int totalWritten = 0;

        while (true)
        {
            OperationStatus status = decoder.Decompress(
                src,
                output.AsSpan(totalWritten),
                out int consumed,
                out int written);
            src = src[consumed..];
            totalWritten += written;

            if (status == OperationStatus.Done)
            {
                if (!src.IsEmpty)
                {
                    throw new InvalidDataException(
                        $"L3 Brotli page at ordinal {startOrd} contains trailing garbage bytes.");
                }

                break;
            }

            if (status == OperationStatus.DestinationTooSmall)
            {
                throw new InvalidDataException(
                    $"L3 Brotli page at ordinal {startOrd} exceeded declared uncompressed length ({expectedUncompressedLen}) — possible decompression bomb.");
            }

            if (status != OperationStatus.NeedMoreData || (consumed == 0 && written == 0))
            {
                throw new InvalidDataException(
                    $"L3 Brotli decompression failed at ordinal {startOrd}: status={status}.");
            }
        }

        if (totalWritten != expectedUncompressedLen)
        {
            throw new InvalidDataException(
                $"L3 Brotli decompression failed at ordinal {startOrd}: expected {expectedUncompressedLen}, decoded {totalWritten}.");
        }

        return output;
    }

    internal static void WriteDirectoryEntry(Span<byte> dst, in PageDirectoryEntry entry)
    {
        BinaryPrimitives.WriteInt64LittleEndian(dst[0..8], entry.StartLocalOrdinal);
        BinaryPrimitives.WriteInt32LittleEndian(dst[8..12], entry.RecordCount);
        BinaryPrimitives.WriteInt64LittleEndian(dst[12..20], entry.PageFileOffset);
        BinaryPrimitives.WriteInt32LittleEndian(dst[20..24], entry.TotalPageByteLength);
    }

    internal static PageDirectoryEntry ReadDirectoryEntry(ReadOnlySpan<byte> src) =>
        new(
            BinaryPrimitives.ReadInt64LittleEndian(src[0..8]),
            BinaryPrimitives.ReadInt32LittleEndian(src[8..12]),
            BinaryPrimitives.ReadInt64LittleEndian(src[12..20]),
            BinaryPrimitives.ReadInt32LittleEndian(src[20..24]));

    internal static void WriteFooterPrefix(Span<byte> dst, in SegmentFooter footer)
    {
        BinaryPrimitives.WriteInt64LittleEndian(dst[0..8], footer.DirectoryOffset);
        BinaryPrimitives.WriteInt32LittleEndian(dst[8..12], footer.DirectoryCount);
        BinaryPrimitives.WriteInt64LittleEndian(dst[12..20], footer.FilterOffset);
        BinaryPrimitives.WriteInt32LittleEndian(dst[20..24], footer.FilterLength);
        BinaryPrimitives.WriteInt64LittleEndian(dst[24..32], footer.TotalRecordCount);
        BinaryPrimitives.WriteInt64LittleEndian(dst[32..40], footer.TotalByteLength);
        BinaryPrimitives.WriteInt32LittleEndian(dst[40..44], 0);
    }

    internal static SegmentFooter ReadFooter(ReadOnlySpan<byte> src)
    {
        if (src.Length < FooterSize)
        {
            throw new InvalidDataException("L3 segment footer is truncated.");
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(src[76..80]);
        if (magic != FooterMagic)
        {
            throw new InvalidDataException($"Invalid L3 segment footer magic: 0x{magic:X8}.");
        }

        long directoryOffset = BinaryPrimitives.ReadInt64LittleEndian(src[0..8]);
        int directoryCount = BinaryPrimitives.ReadInt32LittleEndian(src[8..12]);
        long filterOffset = BinaryPrimitives.ReadInt64LittleEndian(src[12..20]);
        int filterLength = BinaryPrimitives.ReadInt32LittleEndian(src[20..24]);
        long totalRecordCount = BinaryPrimitives.ReadInt64LittleEndian(src[24..32]);
        long totalByteLength = BinaryPrimitives.ReadInt64LittleEndian(src[32..40]);

        if (totalByteLength < SegmentHeaderSize + FooterSize)
        {
            throw new InvalidDataException($"Invalid L3 footer TotalByteLength {totalByteLength}.");
        }

        long bodyEnd = totalByteLength - FooterSize;

        if (directoryCount < 0 || (long)directoryCount * DirectoryEntrySize > MaxPageIndexBytes)
        {
            throw new InvalidDataException($"L3 footer DirectoryCount ({directoryCount}) exceeds MaxPageIndexBytes ({MaxPageIndexBytes}).");
        }

        long directoryBytes = (long)directoryCount * DirectoryEntrySize;
        if (directoryOffset < SegmentHeaderSize ||
            directoryOffset > bodyEnd ||
            directoryBytes > bodyEnd - directoryOffset)
        {
            throw new InvalidDataException("L3 footer Directory range is out of bounds.");
        }

        if (filterLength < 0 || filterLength > MaxColdFilterBytes)
        {
            throw new InvalidDataException($"L3 footer FilterLength ({filterLength}) exceeds MaxColdFilterBytes ({MaxColdFilterBytes}).");
        }

        if (filterLength > 0)
        {
            if (filterOffset < directoryOffset + directoryBytes ||
                filterOffset > bodyEnd ||
                filterLength > bodyEnd - filterOffset)
            {
                throw new InvalidDataException("L3 footer Filter range is out of bounds.");
            }
        }
        else if (filterOffset != 0)
        {
            throw new InvalidDataException("L3 footer FilterOffset must be 0 when FilterLength is 0.");
        }

        if (totalRecordCount < 0)
        {
            throw new InvalidDataException($"Invalid negative L3 footer TotalRecordCount {totalRecordCount}.");
        }

        return new SegmentFooter(
            directoryOffset,
            directoryCount,
            filterOffset,
            filterLength,
            totalRecordCount,
            totalByteLength,
            src.Slice(44, 32).ToArray());
    }
}
