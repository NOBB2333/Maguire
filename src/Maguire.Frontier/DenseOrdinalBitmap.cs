using System.Numerics;

namespace Maguire.Frontier;

/// <summary>
/// Compact bit-packed bitmap tracking dense local ordinals (<c>TECHNICAL-SPEC.md</c> §6.2.2, §6.2.3, <c>P06</c>).
/// Stores 1 bit per ordinal in <c>ulong[]</c> (100,000,000 ordinals = 12,500,000 bytes &lt;= 16 MiB).
/// </summary>
public sealed class DenseOrdinalBitmap
{
    private readonly ulong[] _words;

    /// <summary>
    /// Initializes a new <see cref="DenseOrdinalBitmap"/> covering ordinals <c>[0, capacity)</c>.
    /// </summary>
    /// <param name="capacity">Total ordinal capacity (&gt;= 1).</param>
    public DenseOrdinalBitmap(long capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        long wordCountLong = (capacity + 63) >> 6;
        if (wordCountLong > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(capacity), "Bitmap word count exceeds array limits.");
        }

        Capacity = capacity;
        _words = new ulong[(int)wordCountLong];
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

    private void ValidateOrdinal(long ordinal)
    {
        if ((ulong)ordinal >= (ulong)Capacity)
        {
            throw new ArgumentOutOfRangeException(nameof(ordinal), $"Ordinal {ordinal} is outside [0, {Capacity}).");
        }
    }
}
