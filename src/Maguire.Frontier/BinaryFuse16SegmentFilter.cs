using System.Buffers.Binary;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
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
    /// </summary>
    public static BinaryFuse16SegmentFilter Build(SegmentId segmentId, IEnumerable<DedupKey> keys)
    {
        ArgumentNullException.ThrowIfNull(keys);

        HashSet<ulong> uniqueHashes = [];
        foreach (DedupKey key in keys)
        {
            uniqueHashes.Add(ExtractBaseHash64(in key));
        }

        return BuildFromUniqueHashes(segmentId, uniqueHashes);
    }

    /// <summary>
    /// Builds a read-only <see cref="BinaryFuse16SegmentFilter"/> from pre-extracted 128-bit fingerprints.
    /// </summary>
    public static BinaryFuse16SegmentFilter BuildFromFingerprints(SegmentId segmentId, IReadOnlyList<UInt128> fingerprints)
    {
        ArgumentNullException.ThrowIfNull(fingerprints);
        HashSet<ulong> uniqueHashes = new(fingerprints.Count);
        for (int i = 0; i < fingerprints.Count; i++)
        {
            uniqueHashes.Add(MixBaseHash64(fingerprints[i]));
        }

        return BuildFromUniqueHashes(segmentId, uniqueHashes);
    }

    private static BinaryFuse16SegmentFilter BuildFromUniqueHashes(SegmentId segmentId, HashSet<ulong> uniqueHashes)
    {
        int n = uniqueHashes.Count;
        if (n == 0)
        {
            return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
        }

        ulong[] hashes = new ulong[n];
        uniqueHashes.CopyTo(hashes);

        if (n >= 8 && TryBuildBinaryFuse16(hashes, out ulong seed, out int segLen, out int segCount, out ushort[] table))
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

        Array.Sort(hashes);
        return new BinaryFuse16SegmentFilter(
            segmentId,
            FilterMode.SortedExact64Fallback,
            0,
            0,
            0,
            n,
            [],
            hashes);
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

        uint expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(data[^FooterCrcSize..]);
        uint actualCrc = Crc32.HashToUInt32(data[..^FooterCrcSize]);
        if (expectedCrc != actualCrc)
        {
            throw new InvalidDataException(
                $"BinaryFuse16SegmentFilter CRC32 mismatch: expected 0x{expectedCrc:X8}, computed 0x{actualCrc:X8}.");
        }

        FilterMode mode = (FilterMode)data[6];
        SegmentId segmentId = new(BinaryPrimitives.ReadInt64LittleEndian(data[8..16]));
        ulong seed = BinaryPrimitives.ReadUInt64LittleEndian(data[16..24]);
        int segLen = BinaryPrimitives.ReadInt32LittleEndian(data[24..28]);
        int segCount = BinaryPrimitives.ReadInt32LittleEndian(data[28..32]);
        int keyCount = BinaryPrimitives.ReadInt32LittleEndian(data[32..36]);
        int arrayLen = BinaryPrimitives.ReadInt32LittleEndian(data[36..40]);

        ReadOnlySpan<byte> payload = data[HeaderSize..^FooterCrcSize];
        if (mode == FilterMode.Empty)
        {
            return new BinaryFuse16SegmentFilter(segmentId, FilterMode.Empty, 0, 0, 0, 0, [], []);
        }

        if (mode == FilterMode.BinaryFuse16)
        {
            if (payload.Length != arrayLen * 2)
            {
                throw new InvalidDataException("BinaryFuse16 payload length mismatch.");
            }

            ushort[] table = new ushort[arrayLen];
            for (int i = 0; i < arrayLen; i++)
            {
                table[i] = BinaryPrimitives.ReadUInt16LittleEndian(payload.Slice(i * 2, 2));
            }

            return new BinaryFuse16SegmentFilter(segmentId, mode, seed, segLen, segCount, keyCount, table, []);
        }

        if (mode == FilterMode.SortedExact64Fallback)
        {
            if (payload.Length != arrayLen * 8)
            {
                throw new InvalidDataException("SortedExact64Fallback payload length mismatch.");
            }

            ulong[] hashes = new ulong[arrayLen];
            for (int i = 0; i < arrayLen; i++)
            {
                hashes[i] = BinaryPrimitives.ReadUInt64LittleEndian(payload.Slice(i * 8, 8));
            }

            return new BinaryFuse16SegmentFilter(segmentId, mode, 0, 0, 0, keyCount, [], hashes);
        }

        throw new InvalidDataException($"Unknown BinaryFuse16SegmentFilter mode: {(byte)mode}.");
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
        ulong[] baseHashes,
        out ulong seed,
        out int segmentLength,
        out int segmentCount,
        out ushort[] fingerprints)
    {
        int n = baseHashes.Length;
        int logSeg = Math.Clamp((int)Math.Floor(Math.Log(n, 3.33) + 2.25), 2, 20);
        segmentLength = 1 << logSeg;
        double sizeFactor = Math.Max(1.125, 0.875 + 0.25 * Math.Max(1.0, Math.Log(1_000_000.0) / Math.Log(Math.Max(n, 2))));
        segmentCount = Math.Max(3, (int)Math.Ceiling((n * sizeFactor) / segmentLength));
        int capacity = segmentCount * segmentLength;

        int[] t2Count = new int[capacity];
        ulong[] t2Hash = new ulong[capacity];
        int[] alone = new int[capacity];
        int[] reverseOrderSlot = new int[n];
        ulong[] reverseOrderHash = new ulong[n];

        const int maxSeedAttempts = 32;
        for (int attempt = 0; attempt < maxSeedAttempts; attempt++)
        {
            ulong candidateSeed = SplitMix64(0x9E3779B97F4A7C15UL * (ulong)(attempt + 1));
            Array.Clear(t2Count);
            Array.Clear(t2Hash);

            for (int i = 0; i < n; i++)
            {
                ulong seeded = Mix64(baseHashes[i] ^ candidateSeed);
                (int h0, int h1, int h2) = ComputeThreeSlots(seeded, segmentLength, segmentCount);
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

                (int h0, int h1, int h2) = ComputeThreeSlots(seeded, segmentLength, segmentCount);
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
                    (int h0, int h1, int h2) = ComputeThreeSlots(seeded, segmentLength, segmentCount);
                    ushort fp = Fingerprint16(seeded);
                    // table[targetSlot] is 0 prior to assignment, so XOR of all three equals the XOR of the other two.
                    table[targetSlot] = (ushort)(fp ^ table[h0] ^ table[h1] ^ table[h2]);
                }

                seed = candidateSeed;
                fingerprints = table;
                return true;
            }
        }

        seed = 0;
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
