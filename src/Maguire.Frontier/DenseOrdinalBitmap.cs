using System.Buffers.Binary;
using System.IO.Hashing;
using System.Numerics;

namespace Maguire.Frontier;

/// <summary>
/// Compact bit-packed bitmap tracking dense local ordinals (<c>TECHNICAL-SPEC.md</c> §6.2.2, §6.2.3, <c>P06</c>).
/// Stores 1 bit per ordinal in <c>ulong[]</c> (100,000,000 ordinals = 12,500,000 bytes &lt;= 16 MiB).
/// </summary>
public sealed class DenseOrdinalBitmap
{
    private const ulong Magic = 0x314D424F5547414DUL; // "MAGUOBM1"
    private const int FormatVersion = 1;
    private const int HeaderBytes = 8 + 4 + 8; // magic(8) + version(4) + capacity(8)
    private const int TrailerBytes = 4; // crc32

    private readonly ulong[] _words;

    /// <summary>
    /// Initializes a new <see cref="DenseOrdinalBitmap"/> covering ordinals <c>[0, capacity)</c>.
    /// </summary>
    /// <param name="capacity">Total ordinal capacity (&gt;= 1).</param>
    public DenseOrdinalBitmap(long capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        ulong wordCountU = ((ulong)capacity + 63UL) / 64UL;
        if (wordCountU > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Bitmap word count exceeds array limits.");
        }

        Capacity = capacity;
        _words = new ulong[(int)wordCountU];
    }

    private DenseOrdinalBitmap(long capacity, ulong[] words)
    {
        Capacity = capacity;
        _words = words;
    }

    /// <summary>
    /// Gets the total number of ordinals addressable by this bitmap.
    /// </summary>
    public long Capacity { get; }

    /// <summary>
    /// Gets the exact backing byte allocation size (<c>WordCount * 8</c>).
    /// </summary>
    public long ByteLength => (long)_words.Length * sizeof(ulong);

    /// <summary>
    /// Sets the bit for <paramref name="ordinal"/>.
    /// </summary>
    public void Set(long ordinal)
    {
        ValidateOrdinal(ordinal);
        int wordIndex = (int)(ordinal >> 6);
        ulong mask = 1UL << (int)(ordinal & 63);
        _words[wordIndex] |= mask;
    }

    /// <summary>
    /// Clears the bit for <paramref name="ordinal"/>.
    /// </summary>
    public void Clear(long ordinal)
    {
        ValidateOrdinal(ordinal);
        int wordIndex = (int)(ordinal >> 6);
        ulong mask = ~(1UL << (int)(ordinal & 63));
        _words[wordIndex] &= mask;
    }

    /// <summary>
    /// Tests whether <paramref name="ordinal"/> is set.
    /// </summary>
    public bool Test(long ordinal)
    {
        ValidateOrdinal(ordinal);
        int wordIndex = (int)(ordinal >> 6);
        ulong mask = 1UL << (int)(ordinal & 63);
        return (Volatile.Read(ref _words[wordIndex]) & mask) != 0;
    }

    /// <summary>
    /// Atomically sets the bit for <paramref name="ordinal"/> using CAS, returning <see langword="true"/>
    /// if this call transitioned the bit from 0 to 1.
    /// </summary>
    public bool TrySetAtomic(long ordinal)
    {
        ValidateOrdinal(ordinal);
        int wordIndex = (int)(ordinal >> 6);
        ulong mask = 1UL << (int)(ordinal & 63);

        while (true)
        {
            ulong current = Volatile.Read(ref _words[wordIndex]);
            if ((current & mask) != 0)
            {
                return false;
            }

            ulong updated = current | mask;
            if (Interlocked.CompareExchange(ref _words[wordIndex], updated, current) == current)
            {
                return true;
            }
        }
    }

    /// <summary>
    /// Sets a contiguous range <c>[startInclusive, startInclusive + count)</c>.
    /// </summary>
    public void SetRange(long startInclusive, long count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count == 0)
        {
            return;
        }

        ValidateOrdinal(startInclusive);
        ValidateOrdinal(checked(startInclusive + count - 1));

        long endExclusive = startInclusive + count;
        int firstWord = (int)(startInclusive >> 6);
        int lastWord = (int)((endExclusive - 1) >> 6);
        int startBit = (int)(startInclusive & 63);
        int endBit = (int)((endExclusive - 1) & 63);

        if (firstWord == lastWord)
        {
            ulong mask = (~0UL << startBit) & (~0UL >> (63 - endBit));
            _words[firstWord] |= mask;
            return;
        }

        _words[firstWord] |= ~0UL << startBit;
        for (int w = firstWord + 1; w < lastWord; w++)
        {
            _words[w] = ~0UL;
        }

        _words[lastWord] |= ~0UL >> (63 - endBit);
    }

    /// <summary>
    /// Counts the total number of set bits across the bitmap using hardware popcount intrinsics.
    /// </summary>
    public long PopCount()
    {
        long total = 0;
        ulong[] words = _words;
        for (int i = 0; i < words.Length; i++)
        {
            total += BitOperations.PopCount(Volatile.Read(ref words[i]));
        }

        return total;
    }

    /// <summary>
    /// Serializes this bitmap into a portable little-endian binary payload protected by a trailing CRC-32 checksum.
    /// </summary>
    public byte[] Serialize()
    {
        int payloadByteLength = checked(_words.Length * sizeof(ulong));
        int totalLength = checked(HeaderBytes + payloadByteLength + TrailerBytes);
        byte[] buffer = new byte[totalLength];
        Span<byte> span = buffer.AsSpan();

        BinaryPrimitives.WriteUInt64LittleEndian(span[..8], Magic);
        BinaryPrimitives.WriteInt32LittleEndian(span[8..12], FormatVersion);
        BinaryPrimitives.WriteInt64LittleEndian(span[12..20], Capacity);

        int offset = HeaderBytes;
        for (int i = 0; i < _words.Length; i++)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(offset, 8), Volatile.Read(ref _words[i]));
            offset += 8;
        }

        uint crc = Crc32.HashToUInt32(span[..offset]);
        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(offset, 4), crc);
        return buffer;
    }

    /// <summary>
    /// Deserializes and cryptographically/structurally validates a portable <see cref="DenseOrdinalBitmap"/> payload,
    /// enforcing overflow-safe capacity bounds, CRC-32 integrity, and zero out-of-range tail bits.
    /// </summary>
    public static DenseOrdinalBitmap Deserialize(ReadOnlySpan<byte> data)
    {
        if (data.Length < HeaderBytes + TrailerBytes)
        {
            throw new InvalidDataException("DenseOrdinalBitmap payload is truncated.");
        }

        ulong magic = BinaryPrimitives.ReadUInt64LittleEndian(data[..8]);
        if (magic != Magic)
        {
            throw new InvalidDataException("DenseOrdinalBitmap magic header mismatch.");
        }

        int version = BinaryPrimitives.ReadInt32LittleEndian(data[8..12]);
        if (version != FormatVersion)
        {
            throw new InvalidDataException($"Unsupported DenseOrdinalBitmap format version {version}.");
        }

        long capacity = BinaryPrimitives.ReadInt64LittleEndian(data[12..20]);
        if (capacity <= 0)
        {
            throw new InvalidDataException($"Invalid non-positive DenseOrdinalBitmap capacity {capacity}.");
        }

        int payloadBytesAvailable = data.Length - HeaderBytes - TrailerBytes;
        if (payloadBytesAvailable < 0 || (payloadBytesAvailable % sizeof(ulong)) != 0)
        {
            throw new InvalidDataException("DenseOrdinalBitmap payload byte alignment is invalid.");
        }

        // Overflow-safe validation against crafted huge capacity values (e.g., long.MaxValue).
        ulong wordCountU = ((ulong)capacity + 63UL) / 64UL;
        if (wordCountU > (ulong)(payloadBytesAvailable / sizeof(ulong)))
        {
            throw new InvalidDataException(
                $"DenseOrdinalBitmap capacity ({capacity}) exceeds available payload size ({payloadBytesAvailable} bytes).");
        }

        int expectedWordCount = (int)wordCountU;
        int expectedTotalLength = HeaderBytes + (expectedWordCount * sizeof(ulong)) + TrailerBytes;
        if (data.Length != expectedTotalLength)
        {
            throw new InvalidDataException(
                $"DenseOrdinalBitmap payload length {data.Length} does not match expected length {expectedTotalLength}.");
        }

        int payloadEnd = data.Length - TrailerBytes;
        uint storedCrc = BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(payloadEnd, 4));
        uint computedCrc = Crc32.HashToUInt32(data[..payloadEnd]);
        if (storedCrc != computedCrc)
        {
            throw new InvalidDataException(
                $"DenseOrdinalBitmap CRC-32 checksum mismatch: expected 0x{storedCrc:X8}, computed 0x{computedCrc:X8}.");
        }

        ulong[] words = new ulong[expectedWordCount];
        int offset = HeaderBytes;
        for (int i = 0; i < words.Length; i++)
        {
            words[i] = BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(offset, 8));
            offset += 8;
        }

        // Reject dirty out-of-range tail bits in the final word so PopCount remains exact.
        int remainderBits = (int)(capacity & 63);
        if (remainderBits != 0 && words.Length > 0)
        {
            ulong validMask = (1UL << remainderBits) - 1UL;
            if ((words[^1] & ~validMask) != 0)
            {
                throw new InvalidDataException("DenseOrdinalBitmap contains set bits beyond Capacity.");
            }
        }

        return new DenseOrdinalBitmap(capacity, words);
    }

    private void ValidateOrdinal(long ordinal)
    {
        if ((ulong)ordinal >= (ulong)Capacity)
        {
            throw new ArgumentOutOfRangeException(nameof(ordinal), $"Ordinal {ordinal} is outside [0, {Capacity}).");
        }
    }
}
