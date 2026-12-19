using System.Buffers.Binary;
using System.IO.Hashing;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Read-only 16-bit Binary Fuse pre-filter attached to an immutable sealed L3 cold segment
/// (<c>TECHNICAL-SPEC.md</c> §6.2.2–6.2.4, <c>P08</c>).
/// Guarantees strictly zero false negatives over all inserted keys while achieving ~18–20 bits/key
/// and &lt; 0.01% false-positive rate (~1/65536). Positive hits MUST always be verified against
/// <see cref="IExactKeyIndex"/>.
/// </summary>
public sealed class BinaryFuse16SegmentFilter : IReadOnlySegmentFilter
{
    private const uint FilterMagic = 0x4642474D; // "MGBF"
    private const ushort FormatVersion = 1;
    private const int HeaderSize = 40;
    private const int FooterCrcSize = 4;

    /// <summary>
    /// Hard upper bound on serialized fingerprint/fallback array length (64M entries) protecting deserialization against OOM.
    /// </summary>
    public const int MaxAllowedArrayLength = 64_000_000;

    private const int MaxSizeBumpRounds = 6;
    private const int MaxSeedAttemptsPerRound = 32;

    private enum FilterMode : byte
    {
        Empty = 0,
        BinaryFuse16 = 1,
        SortedExact64Fallback = 2,
    }

    private readonly FilterMode _mode;
    private readonly ulong _seed;
    private readonly int _segmentLength;
    private readonly int _segmentCount;
    private readonly ushort[] _fingerprints;
    private readonly ulong[] _fallbackSortedHashes;

    private BinaryFuse16SegmentFilter(
        SegmentId segmentId,
        FilterMode mode,
        ulong seed,
        int segmentLength,
        int segmentCount,
        int keyCount,
        ushort[] fingerprints,
        ulong[] fallbackSortedHashes)
    {
        SegmentId = segmentId;
        _mode = mode;
        _seed = seed;
        _segmentLength = segmentLength;
        _segmentCount = segmentCount;
        KeyCount = keyCount;
        _fingerprints = fingerprints;
        _fallbackSortedHashes = fallbackSortedHashes;
    }

    /// <inheritdoc />
    public SegmentId SegmentId { get; }

    /// <summary>
    /// Gets the number of distinct keys encoded by this filter.
    /// </summary>
    public int KeyCount { get; }

    /// <summary>
    /// Gets the in-memory filter table size in bytes.
    /// </summary>
    public int FilterByteLength => _mode switch
    {
        FilterMode.Empty => 0,
        FilterMode.BinaryFuse16 => _fingerprints.Length * sizeof(ushort),
        FilterMode.SortedExact64Fallback => _fallbackSortedHashes.Length * sizeof(ulong),
        _ => 0,
    };

    /// <summary>
    /// Gets a value indicating whether the compact 3-wise Binary Fuse table is active (vs fallback sorted 64-bit hashes).
    /// </summary>
    public bool IsBinaryFuseActive => _mode == FilterMode.BinaryFuse16;

    /// <summary>
    /// Builds a read-only <see cref="BinaryFuse16SegmentFilter"/> from a sequence of <see cref="DedupKey"/>s.
    /// Uses in-place sort and deduplication (zero <see cref="HashSet{T}"/> overhead).
    /// </summary>
    public static BinaryFuse16SegmentFilter Build(SegmentId segmentId, IEnumerable<DedupKey> keys)
    {
        ArgumentNullException.ThrowIfNull(keys);

        if (keys is IReadOnlyList<DedupKey> list)
        {
            if (list.Count == 0)
            {
                return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
            }

            ulong[] hashes = new ulong[list.Count];
            for (int i = 0; i < list.Count; i++)
            {
                DedupKey k = list[i];
                hashes[i] = ExtractBaseHash64(in k);
            }

            return BuildFromRawHashesInPlace(segmentId, hashes);
        }

        int initialCapacity = keys is ICollection<DedupKey> c ? c.Count : 0;
        List<ulong> buffer = new(initialCapacity);
        foreach (DedupKey key in keys)
        {
            DedupKey k = key;
            buffer.Add(ExtractBaseHash64(in k));
        }

        if (buffer.Count == 0)
        {
            return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
        }

        return BuildFromRawHashesSpan(segmentId, CollectionsMarshal.AsSpan(buffer));
    }

    /// <summary>
    /// Builds a read-only <see cref="BinaryFuse16SegmentFilter"/> from pre-extracted 128-bit fingerprints.
    /// Uses in-place sort and deduplication (zero <see cref="HashSet{T}"/> overhead).
    /// </summary>
    public static BinaryFuse16SegmentFilter BuildFromFingerprints(SegmentId segmentId, IReadOnlyList<UInt128> fingerprints)
    {
        ArgumentNullException.ThrowIfNull(fingerprints);
        if (fingerprints.Count == 0)
        {
            return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
        }

        ulong[] hashes = new ulong[fingerprints.Count];
        for (int i = 0; i < fingerprints.Count; i++)
        {
            hashes[i] = MixBaseHash64(fingerprints[i]);
        }

        return BuildFromRawHashesInPlace(segmentId, hashes);
    }

    private static BinaryFuse16SegmentFilter BuildFromRawHashesInPlace(SegmentId segmentId, ulong[] hashes)
    {
        int uniqueCount = SortAndDeduplicateInPlace(hashes.AsSpan());
        return BuildFromSortedUniqueSpan(segmentId, hashes.AsSpan(0, uniqueCount));
    }

    private static BinaryFuse16SegmentFilter BuildFromRawHashesSpan(SegmentId segmentId, Span<ulong> hashes)
    {
        int uniqueCount = SortAndDeduplicateInPlace(hashes);
        return BuildFromSortedUniqueSpan(segmentId, hashes[..uniqueCount]);
    }

    private static int SortAndDeduplicateInPlace(Span<ulong> hashes)
    {
        if (hashes.Length <= 1)
        {
            return hashes.Length;
        }

        hashes.Sort();
        int uniqueCount = 1;
        for (int i = 1; i < hashes.Length; i++)
        {
            if (hashes[i] != hashes[uniqueCount - 1])
            {
                hashes[uniqueCount++] = hashes[i];
            }
        }

        return uniqueCount;
    }

    private static BinaryFuse16SegmentFilter BuildFromSortedUniqueSpan(SegmentId segmentId, ReadOnlySpan<ulong> sortedUniqueHashes)
    {
        int n = sortedUniqueHashes.Length;
        if (n == 0)
        {
            return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
        }

        if (n >= 8 && TryBuildBinaryFuse16(sortedUniqueHashes, out ulong seed, out int segLen, out int segCount, out ushort[] table))
        {
            return new BinaryFuse16SegmentFilter(
                segmentId,
                FilterMode.BinaryFuse16,
                seed,
                segLen,
                segCount,
                n,
                table,
                []);
        }

        ulong[] exactFallback = sortedUniqueHashes.ToArray();
        return new BinaryFuse16SegmentFilter(
            segmentId,
            FilterMode.SortedExact64Fallback,
            0,
            0,
            0,
            n,
            [],
            exactFallback);
    }

    /// <inheritdoc />
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool MayContain(in DedupKey key)
    {
        ulong baseHash = ExtractBaseHash64(in key);
        return _mode switch
        {
            FilterMode.Empty => false,
            FilterMode.BinaryFuse16 => QueryBinaryFuse16(baseHash),
            FilterMode.SortedExact64Fallback => Array.BinarySearch(_fallbackSortedHashes, baseHash) >= 0,
            _ => true,
        };
    }

    /// <summary>
    /// Serializes this filter with version metadata and CRC32 integrity checksum.
    /// </summary>
    public byte[] Serialize()
    {
        int payloadBytes = _mode switch
        {
            FilterMode.Empty => 0,
            FilterMode.BinaryFuse16 => _fingerprints.Length * sizeof(ushort),
            FilterMode.SortedExact64Fallback => _fallbackSortedHashes.Length * sizeof(ulong),
            _ => throw new InvalidOperationException("Unsupported filter mode."),
        };

        byte[] output = new byte[HeaderSize + payloadBytes + FooterCrcSize];
        Span<byte> span = output.AsSpan();

        BinaryPrimitives.WriteUInt32LittleEndian(span[0..4], FilterMagic);
        BinaryPrimitives.WriteUInt16LittleEndian(span[4..6], FormatVersion);
        span[6] = (byte)_mode;
        span[7] = 0;
        BinaryPrimitives.WriteInt64LittleEndian(span[8..16], SegmentId.Value);
        BinaryPrimitives.WriteUInt64LittleEndian(span[16..24], _seed);
        BinaryPrimitives.WriteInt32LittleEndian(span[24..28], _segmentLength);
        BinaryPrimitives.WriteInt32LittleEndian(span[28..32], _segmentCount);
        BinaryPrimitives.WriteInt32LittleEndian(span[32..36], KeyCount);
        int arrayLen = _mode == FilterMode.BinaryFuse16 ? _fingerprints.Length : _fallbackSortedHashes.Length;
        BinaryPrimitives.WriteInt32LittleEndian(span[36..40], arrayLen);

        Span<byte> payloadSpan = span.Slice(HeaderSize, payloadBytes);
        if (_mode == FilterMode.BinaryFuse16)
        {
            for (int i = 0; i < _fingerprints.Length; i++)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(payloadSpan.Slice(i * 2, 2), _fingerprints[i]);
            }
        }
        else if (_mode == FilterMode.SortedExact64Fallback)
        {
            for (int i = 0; i < _fallbackSortedHashes.Length; i++)
            {
                BinaryPrimitives.WriteUInt64LittleEndian(payloadSpan.Slice(i * 8, 8), _fallbackSortedHashes[i]);
            }
        }

        uint crc = Crc32.HashToUInt32(span[..(HeaderSize + payloadBytes)]);
        BinaryPrimitives.WriteUInt32LittleEndian(span.Slice(HeaderSize + payloadBytes, FooterCrcSize), crc);
        return output;
    }

    /// <summary>
    /// Deserializes and CRC32-verifies a serialized <see cref="BinaryFuse16SegmentFilter"/>.
    /// </summary>
    public static BinaryFuse16SegmentFilter Deserialize(ReadOnlySpan<byte> data)
    {
        if (data.Length < HeaderSize + FooterCrcSize)
        {
            throw new InvalidDataException("BinaryFuse16SegmentFilter buffer is truncated.");
        }

        uint magic = BinaryPrimitives.ReadUInt32LittleEndian(data[0..4]);
        if (magic != FilterMagic)
        {
            throw new InvalidDataException($"Invalid BinaryFuse16SegmentFilter magic: 0x{magic:X8}.");
        }

        ushort version = BinaryPrimitives.ReadUInt16LittleEndian(data[4..6]);
        if (version != FormatVersion)
        {
            throw new InvalidDataException($"Unsupported BinaryFuse16SegmentFilter version: {version}.");
        }

        FilterMode mode = (FilterMode)data[6];
        if (!Enum.IsDefined(mode))
        {
            throw new InvalidDataException($"Unknown BinaryFuse16SegmentFilter mode: {(byte)mode}.");
        }

        SegmentId segmentId = new(BinaryPrimitives.ReadInt64LittleEndian(data[8..16]));
        ulong seed = BinaryPrimitives.ReadUInt64LittleEndian(data[16..24]);
        int segLen = BinaryPrimitives.ReadInt32LittleEndian(data[24..28]);
        int segCount = BinaryPrimitives.ReadInt32LittleEndian(data[28..32]);
        int keyCount = BinaryPrimitives.ReadInt32LittleEndian(data[32..36]);
        int arrayLen = BinaryPrimitives.ReadInt32LittleEndian(data[36..40]);

        if (keyCount < 0)
        {
            throw new InvalidDataException($"Invalid negative BinaryFuse16SegmentFilter keyCount: {keyCount}.");
        }

        if (arrayLen < 0 || arrayLen > MaxAllowedArrayLength)
        {
            throw new InvalidDataException(
                $"BinaryFuse16SegmentFilter arrayLength ({arrayLen}) is outside allowed bounds [0, {MaxAllowedArrayLength}].");
        }

        ReadOnlySpan<byte> payload = data[HeaderSize..^FooterCrcSize];
        if (mode == FilterMode.Empty)
        {
            if (keyCount != 0 || segLen != 0 || segCount != 0 || arrayLen != 0 || payload.Length != 0)
            {
                throw new InvalidDataException("Empty BinaryFuse16SegmentFilter must have zero dimensions and empty payload.");
            }
        }
        else if (mode == FilterMode.BinaryFuse16)
        {
            if (segLen < 2 || !BitOperations.IsPow2(segLen) || segCount < 3)
            {
                throw new InvalidDataException(
                    $"BinaryFuse16 has invalid power-of-two segmentLength ({segLen}) or segmentCount ({segCount}).");
            }

            long expectedCapacity = (long)segLen * segCount;
            if (expectedCapacity != arrayLen)
            {
                throw new InvalidDataException(
                    $"BinaryFuse16 arrayLength ({arrayLen}) does not equal segmentLength * segmentCount ({expectedCapacity}).");
            }

            if (payload.Length != (long)arrayLen * sizeof(ushort))
            {
                throw new InvalidDataException("BinaryFuse16 payload length mismatch.");
            }
        }
        else if (mode == FilterMode.SortedExact64Fallback)
        {
            if (segLen != 0 || segCount != 0 || arrayLen != keyCount || payload.Length != (long)arrayLen * sizeof(ulong))
            {
                throw new InvalidDataException("SortedExact64Fallback header or payload length mismatch.");
            }
        }

        uint expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(data[^FooterCrcSize..]);
        uint actualCrc = Crc32.HashToUInt32(data[..^FooterCrcSize]);
        if (expectedCrc != actualCrc)
        {
            throw new InvalidDataException(
                $"BinaryFuse16SegmentFilter CRC32 mismatch: expected 0x{expectedCrc:X8}, computed 0x{actualCrc:X8}.");
        }

        if (mode == FilterMode.Empty)
        {
            return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
        }

        if (mode == FilterMode.BinaryFuse16)
        {
            ushort[] table = new ushort[arrayLen];
            for (int i = 0; i < arrayLen; i++)
            {
                table[i] = BinaryPrimitives.ReadUInt16LittleEndian(payload.Slice(i * 2, 2));
            }

            return new BinaryFuse16SegmentFilter(segmentId, mode, seed, segLen, segCount, keyCount, table, []);
        }

        ulong[] hashes = new ulong[arrayLen];
        for (int i = 0; i < arrayLen; i++)
        {
            ulong h = BinaryPrimitives.ReadUInt64LittleEndian(payload.Slice(i * 8, 8));
            if (i > 0 && h < hashes[i - 1])
            {
                throw new InvalidDataException("SortedExact64Fallback hashes are not sorted in ascending order.");
            }

            hashes[i] = h;
        }

        return new BinaryFuse16SegmentFilter(segmentId, mode, 0, 0, 0, keyCount, [], hashes);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private bool QueryBinaryFuse16(ulong baseHash)
    {
        ulong seeded = Mix64(baseHash ^ _seed);
        (int h0, int h1, int h2) = ComputeThreeSlots(seeded, _segmentLength, _segmentCount);
        ushort expectedFp = Fingerprint16(seeded);
        ushort xor = (ushort)(_fingerprints[h0] ^ _fingerprints[h1] ^ _fingerprints[h2]);
        return xor == expectedFp;
    }

    private static bool TryBuildBinaryFuse16(
        ReadOnlySpan<ulong> baseHashes,
        out ulong seed,
        out int segmentLength,
        out int segmentCount,
        out ushort[] fingerprints)
    {
        int n = baseHashes.Length;
        int logSeg = Math.Clamp((int)Math.Floor(Math.Log(n, 3.33) + 2.25), 2, 20);
        int baseSegmentLength = 1 << logSeg;
        double baseSizeFactor = Math.Max(1.125, 0.875 + 0.25 * Math.Max(1.0, Math.Log(1_000_000.0) / Math.Log(Math.Max(n, 2))));

        int[] reverseOrderSlot = new int[n];
        ulong[] reverseOrderHash = new ulong[n];
        ulong seedCounter = 0;

        for (int round = 0; round < MaxSizeBumpRounds; round++)
        {
            double sizeFactor = baseSizeFactor * Math.Pow(1.25, round);
            int curSegLen = baseSegmentLength;
            int curSegCount = Math.Max(3, (int)Math.Ceiling((n * sizeFactor) / curSegLen));
            long capacityLong = (long)curSegCount * curSegLen;
            if (capacityLong <= 0 || capacityLong > MaxAllowedArrayLength)
            {
                break;
            }

            int capacity = (int)capacityLong;
            int[] t2Count = new int[capacity];
            ulong[] t2Hash = new ulong[capacity];
            int[] alone = new int[capacity];

            for (int attempt = 0; attempt < MaxSeedAttemptsPerRound; attempt++)
            {
                seedCounter++;
                ulong candidateSeed = SplitMix64(0x9E3779B97F4A7C15UL * seedCounter);
                if (attempt > 0)
                {
                    Array.Clear(t2Count);
                    Array.Clear(t2Hash);
                }

                for (int i = 0; i < n; i++)
                {
                    ulong seeded = Mix64(baseHashes[i] ^ candidateSeed);
                    (int h0, int h1, int h2) = ComputeThreeSlots(seeded, curSegLen, curSegCount);
                    t2Count[h0]++;
                    t2Hash[h0] ^= seeded;
                    t2Count[h1]++;
                    t2Hash[h1] ^= seeded;
                    t2Count[h2]++;
                    t2Hash[h2] ^= seeded;
                }

                int alonePos = 0;
                for (int slot = 0; slot < capacity; slot++)
                {
                    if (t2Count[slot] == 1)
                    {
                        alone[alonePos++] = slot;
                    }
                }

                int stackPos = 0;
                while (alonePos > 0)
                {
                    int slot = alone[--alonePos];
                    if (t2Count[slot] != 1)
                    {
                        continue;
                    }

                    ulong seeded = t2Hash[slot];
                    reverseOrderSlot[stackPos] = slot;
                    reverseOrderHash[stackPos] = seeded;
                    stackPos++;

                    (int h0, int h1, int h2) = ComputeThreeSlots(seeded, curSegLen, curSegCount);
                    t2Count[h0]--;
                    t2Hash[h0] ^= seeded;
                    if (t2Count[h0] == 1)
                    {
                        alone[alonePos++] = h0;
                    }

                    t2Count[h1]--;
                    t2Hash[h1] ^= seeded;
                    if (t2Count[h1] == 1)
                    {
                        alone[alonePos++] = h1;
                    }

                    t2Count[h2]--;
                    t2Hash[h2] ^= seeded;
                    if (t2Count[h2] == 1)
                    {
                        alone[alonePos++] = h2;
                    }
                }

                if (stackPos == n)
                {
                    ushort[] table = new ushort[capacity];
                    for (int i = n - 1; i >= 0; i--)
                    {
                        ulong seeded = reverseOrderHash[i];
                        int targetSlot = reverseOrderSlot[i];
                        (int h0, int h1, int h2) = ComputeThreeSlots(seeded, curSegLen, curSegCount);
                        ushort fp = Fingerprint16(seeded);
                        // table[targetSlot] is 0 prior to assignment, so XOR of all three equals the XOR of the other two.
                        table[targetSlot] = (ushort)(fp ^ table[h0] ^ table[h1] ^ table[h2]);
                    }

                    seed = candidateSeed;
                    segmentLength = curSegLen;
                    segmentCount = curSegCount;
                    fingerprints = table;
                    return true;
                }
            }
        }

        seed = 0;
        segmentLength = 0;
        segmentCount = 0;
        fingerprints = [];
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static (int H0, int H1, int H2) ComputeThreeSlots(ulong seeded, int segmentLength, int segmentCount)
    {
        int seg = (int)Math.BigMul(seeded, (ulong)(segmentCount - 2), out _);
        int mask = segmentLength - 1;
        int h0 = seg * segmentLength + (int)(Mix64(seeded + 0x9E3779B97F4A7C15UL) & (ulong)mask);
        int h1 = (seg + 1) * segmentLength + (int)(Mix64(seeded + 0xBF58476D1CE4E5B9UL) & (ulong)mask);
        int h2 = (seg + 2) * segmentLength + (int)(Mix64(seeded + 0x94D049BB133111EBUL) & (ulong)mask);
        return (h0, h1, h2);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ushort Fingerprint16(ulong seeded) =>
        (ushort)(Mix64(seeded ^ 0xD6E8FEB86659FD93UL) & 0xFFFF);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong ExtractBaseHash64(in DedupKey key) => MixBaseHash64(key.Fingerprint);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong MixBaseHash64(UInt128 fingerprint)
    {
        ulong lo = (ulong)fingerprint;
        ulong hi = (ulong)(fingerprint >> 64);
        return Mix64(lo ^ SplitMix64(hi));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong Mix64(ulong z)
    {
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
        return z ^ (z >> 31);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong SplitMix64(ulong x)
    {
        x += 0x9E3779B97F4A7C15UL;
        x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9UL;
        x = (x ^ (x >> 27)) * 0x94D049BB133111EBUL;
        return x ^ (x >> 31);
    }
}
