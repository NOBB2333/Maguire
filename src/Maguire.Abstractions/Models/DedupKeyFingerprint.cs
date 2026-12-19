using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Pure-BCL deterministic XXH3-128 (<c>XxHash128</c>) fingerprint computation matching
/// <c>DedupKeyFactory.ComputeFingerprint</c> so persistence adapters can recompute Run-scoped
/// deduplication fingerprints without referencing <c>Maguire.Frontier</c>.
/// </summary>
internal static class DedupKeyFingerprint
{
    private const ulong Prime32_1 = 0x9E3779B1UL;
    private const ulong Prime32_2 = 0x85EBCA77UL;
    private const ulong Prime32_3 = 0xC2B2AE3DUL;
    private const ulong Prime64_1 = 0x9E3779B185EBCA87UL;
    private const ulong Prime64_2 = 0xC2B2AE3D27D4EB4FUL;
    private const ulong Prime64_3 = 0x165667B19E3779F9UL;
    private const ulong Prime64_4 = 0x85EBCA77C2B2AE63UL;
    private const ulong Prime64_5 = 0x27D4EB2F165667C5UL;
    private const ulong PrimeMx1 = 0x165667919E3779F9UL;
    private const ulong PrimeMx2 = 0x9FB21C651E98DF25UL;

    private static ReadOnlySpan<byte> DefaultSecret =>
    [
        0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
        0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
        0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
        0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
        0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
        0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
        0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
        0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
        0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
        0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
        0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
        0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
    ];

    internal static DedupKey RecomputeForScope(DedupKey original, DedupScope effectiveScope)
    {
        UInt128 fingerprint = ComputeFingerprint(effectiveScope, original.CanonicalKeyBytes.Span);
        return new DedupKey(effectiveScope, original.CanonicalKeyBytes, fingerprint);
    }

    /// <summary>
    /// Single authoritative canonical key + 128-bit XXH3-128 fingerprint builder shared by
    /// <c>DedupKeyFactory.CreateForTask</c> and all persistence adapters (SubmitAsync and CommitBatchAsync child fan-out).
    /// Excludes transient execution ancestry such as <see cref="TaskSpec.ParentTaskId"/> so identical tasks
    /// submitted at root or spawned as children deduplicate 100% identically.
    /// </summary>
    internal static DedupKey CreateForTask(RunId runId, TaskSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);

        string scopeId = spec.DedupPolicy.ScopeKind switch
        {
            DedupScopeKind.Run => runId.Value.ToString(CultureInfo.InvariantCulture),
            DedupScopeKind.Spider => spec.SpiderId.Value,
            DedupScopeKind.CrossRun => string.IsNullOrWhiteSpace(spec.DedupPolicy.CustomScopeId)
                ? spec.SpiderId.Value
                : spec.DedupPolicy.CustomScopeId.Trim(),
            _ => throw new ArgumentOutOfRangeException(nameof(spec)),
        };

        DedupScope scope = new(
            spec.TenantId,
            spec.DedupPolicy.ScopeKind,
            scopeId,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.TargetName);

        ArrayBufferWriter<byte> writer = new(256);
        WriteUtf8Segment(writer, spec.Kind.ToString());
        WriteUtf8Segment(writer, spec.TargetName);
        WriteUtf8Segment(writer, spec.SchemaId);
        WriteUtf8Segment(writer, spec.SourceId);
        WriteUtf8Segment(writer, spec.AuthorizationScope);
        WriteUtf8Segment(writer, spec.BusinessKey ?? string.Empty);

        if (spec.DeclarativeRequest is RequestSpec req)
        {
            WriteUtf8Segment(writer, req.Method);
            WriteUtf8Segment(writer, req.RequestUri.OriginalString);
            WriteRequestBodyDigest(writer, req.Body);
        }

        if (!spec.InputUtf8Json.IsEmpty)
        {
            WriteUtf8Segment(writer, "input");
            WriteRawLengthPrefixed(writer, spec.InputUtf8Json.Span);
        }

        if (spec.LargeInputRef is StoredObjectRef largeRef)
        {
            WriteUtf8Segment(writer, largeRef.Digest?.Value ?? largeRef.Key);
        }

        byte[] canonicalBytes = writer.WrittenMemory.ToArray();
        UInt128 fingerprint = ComputeFingerprint(scope, canonicalBytes);
        return new DedupKey(scope, canonicalBytes, fingerprint);
    }

    private static void WriteRequestBodyDigest(ArrayBufferWriter<byte> writer, RequestBodySpec body)
    {
        WriteUtf8Segment(writer, ((int)body.Kind).ToString(CultureInfo.InvariantCulture));
        switch (body.Kind)
        {
            case RequestBodyKind.Empty:
                break;
            case RequestBodyKind.Utf8Json:
            case RequestBodyKind.Bytes:
                Span<byte> hash = stackalloc byte[32];
                SHA256.HashData(body.PayloadBytes.Span, hash);
                WriteRawLengthPrefixed(writer, hash);
                break;
            case RequestBodyKind.FormUrlEncoded:
                if (body.FormFields is not null)
                {
                    using IncrementalHash formHash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                    Span<byte> lenBuf = stackalloc byte[4];
                    foreach ((string k, string v) in body.FormFields)
                    {
                        AppendHashedField(formHash, k, lenBuf);
                        AppendHashedField(formHash, v, lenBuf);
                    }

                    Span<byte> digest = stackalloc byte[32];
                    formHash.GetHashAndReset(digest);
                    WriteRawLengthPrefixed(writer, digest);
                }

                break;
            case RequestBodyKind.StoredRef:
                WriteUtf8Segment(writer, body.StoredRef?.Digest?.Value ?? body.StoredRef?.Key ?? string.Empty);
                break;
        }
    }

    private static void AppendHashedField(IncrementalHash hash, string text, Span<byte> lenBuf)
    {
        byte[] utf8 = Encoding.UTF8.GetBytes(text);
        BinaryPrimitives.WriteInt32LittleEndian(lenBuf, utf8.Length);
        hash.AppendData(lenBuf);
        hash.AppendData(utf8);
    }

    private static void WriteUtf8Segment(ArrayBufferWriter<byte> writer, string value)
    {
        int byteCount = Encoding.UTF8.GetByteCount(value);
        Span<byte> dest = writer.GetSpan(4 + byteCount);
        BinaryPrimitives.WriteInt32LittleEndian(dest, byteCount);
        Encoding.UTF8.GetBytes(value, dest[4..]);
        writer.Advance(4 + byteCount);
    }

    private static void WriteRawLengthPrefixed(ArrayBufferWriter<byte> writer, ReadOnlySpan<byte> bytes)
    {
        Span<byte> dest = writer.GetSpan(4 + bytes.Length);
        BinaryPrimitives.WriteInt32LittleEndian(dest, bytes.Length);
        bytes.CopyTo(dest[4..]);
        writer.Advance(4 + bytes.Length);
    }

    internal static UInt128 ComputeFingerprint(DedupScope scope, ReadOnlySpan<byte> canonicalKeyBytes)
    {
        ArgumentNullException.ThrowIfNull(scope);
        if (canonicalKeyBytes.IsEmpty)
        {
            throw new ArgumentException("Canonical key bytes cannot be empty.", nameof(canonicalKeyBytes));
        }

        ArrayBufferWriter<byte> writer = new(256 + canonicalKeyBytes.Length);
        AppendLengthPrefixedUtf8(writer, scope.TenantId.Value);

        Span<byte> kindSpan = writer.GetSpan(4);
        BinaryPrimitives.WriteInt32LittleEndian(kindSpan, (int)scope.Kind);
        writer.Advance(4);

        AppendLengthPrefixedUtf8(writer, scope.ScopeId);
        AppendLengthPrefixedUtf8(writer, scope.SourceId);
        AppendLengthPrefixedUtf8(writer, scope.AuthorizationScope);
        AppendLengthPrefixedUtf8(writer, scope.TaskKind);

        Span<byte> keyLenSpan = writer.GetSpan(4);
        BinaryPrimitives.WriteInt32LittleEndian(keyLenSpan, canonicalKeyBytes.Length);
        writer.Advance(4);

        Span<byte> keyCopySpan = writer.GetSpan(canonicalKeyBytes.Length);
        canonicalKeyBytes.CopyTo(keyCopySpan);
        writer.Advance(canonicalKeyBytes.Length);

        return ComputeXxHash128(writer.WrittenSpan);
    }

    private static void AppendLengthPrefixedUtf8(ArrayBufferWriter<byte> writer, string value)
    {
        int byteCount = Encoding.UTF8.GetByteCount(value);
        Span<byte> span = writer.GetSpan(4 + byteCount);
        BinaryPrimitives.WriteInt32LittleEndian(span, byteCount);
        Encoding.UTF8.GetBytes(value, span[4..]);
        writer.Advance(4 + byteCount);
    }

    internal static UInt128 ComputeXxHash128(ReadOnlySpan<byte> input, ulong seed = 0)
    {
        ReadOnlySpan<byte> secret = DefaultSecret;
        int len = input.Length;

        if (len <= 16)
        {
            return Len0To16(input, secret, seed);
        }

        if (len <= 128)
        {
            return Len17To128(input, secret, seed);
        }

        if (len <= 240)
        {
            return Len129To240(input, secret, seed);
        }

        return HashLong(input, secret, seed);
    }

    private static UInt128 Len0To16(ReadOnlySpan<byte> input, ReadOnlySpan<byte> secret, ulong seed)
    {
        int len = input.Length;
        if (len > 8)
        {
            ulong bitflipl = (ReadU64(secret, 32) ^ ReadU64(secret, 40)) + seed;
            ulong bitfliph = (ReadU64(secret, 48) ^ ReadU64(secret, 56)) - seed;
            ulong inputLo = ReadU64(input, 0);
            ulong inputHi = ReadU64(input, len - 8);
            UInt128 m128 = (UInt128)(inputLo ^ inputHi ^ bitflipl) * Prime64_1;
            ulong low64 = unchecked((ulong)m128) + ((ulong)(uint)len - 1UL << 54);
            ulong high64 = (ulong)(m128 >> 64);
            inputHi ^= bitfliph;
            high64 += inputHi + ((ulong)(uint)inputHi * (Prime32_2 - 1UL));
            low64 ^= BinaryPrimitives.ReverseEndianness(high64);
            UInt128 h128 = (UInt128)low64 * Prime64_2;
            ulong h128Low = unchecked((ulong)h128);
            ulong h128High = (ulong)(h128 >> 64) + high64 * Prime64_2;
            return new UInt128(Avalanche(h128High), Avalanche(h128Low));
        }

        if (len >= 4)
        {
            ulong bitflip = (ReadU64(secret, 16) ^ ReadU64(secret, 24)) + seed;
            ulong keyed = (ReadU32(input, 0) + ((ulong)ReadU32(input, len - 4) << 32)) ^ bitflip;
            UInt128 m128 = (UInt128)keyed * (Prime64_1 + ((ulong)len << 2));
            ulong low64 = unchecked((ulong)m128);
            ulong high64 = (ulong)(m128 >> 64);
            high64 += low64 << 1;
            low64 ^= high64 >> 3;
            low64 = XorShift64(low64, 35);
            low64 *= PrimeMx2;
            low64 = XorShift64(low64, 28);
            high64 = Avalanche(high64);
            return new UInt128(high64, low64);
        }

        if (len > 0)
        {
            byte c1 = input[0];
            byte c2 = input[len >> 1];
            byte c3 = input[len - 1];
            uint combinedl = ((uint)c1 << 16) | ((uint)c2 << 24) | c3 | ((uint)len << 8);
            uint combinedh = BitOperations.RotateLeft(BinaryPrimitives.ReverseEndianness(combinedl), 13);
            ulong bitflipl = (ReadU32(secret, 0) ^ ReadU32(secret, 4)) + seed;
            ulong bitfliph = (ReadU32(secret, 8) ^ ReadU32(secret, 12)) - seed;
            ulong keyedLo = combinedl ^ bitflipl;
            ulong keyedHi = combinedh ^ bitfliph;
            return new UInt128(Avalanche64(keyedHi), Avalanche64(keyedLo));
        }

        {
            ulong bitflipl = ReadU64(secret, 64) ^ ReadU64(secret, 72);
            ulong bitfliph = ReadU64(secret, 80) ^ ReadU64(secret, 88);
            return new UInt128(Avalanche64(seed ^ bitfliph), Avalanche64(seed ^ bitflipl));
        }
    }

    private static UInt128 Len17To128(ReadOnlySpan<byte> input, ReadOnlySpan<byte> secret, ulong seed)
    {
        ulong accLow = (ulong)input.Length * Prime64_1;
        ulong accHigh = 0;

        if (input.Length > 32)
        {
            if (input.Length > 64)
            {
                if (input.Length > 96)
                {
                    Mix32B(ref accLow, ref accHigh, input.Slice(48, 16), input.Slice(input.Length - 64, 16), secret.Slice(96, 32), seed);
                }

                Mix32B(ref accLow, ref accHigh, input.Slice(32, 16), input.Slice(input.Length - 48, 16), secret.Slice(64, 32), seed);
            }

            Mix32B(ref accLow, ref accHigh, input.Slice(16, 16), input.Slice(input.Length - 32, 16), secret.Slice(32, 32), seed);
        }

        Mix32B(ref accLow, ref accHigh, input.Slice(0, 16), input.Slice(input.Length - 16, 16), secret.Slice(0, 32), seed);

        ulong low64 = accLow + accHigh;
        ulong high64 = (accLow * Prime64_1) + (accHigh * Prime64_4) + (((ulong)input.Length - seed) * Prime64_2);
        return new UInt128(0UL - Avalanche(high64), Avalanche(low64));
    }

    private static UInt128 Len129To240(ReadOnlySpan<byte> input, ReadOnlySpan<byte> secret, ulong seed)
    {
        ulong accLow = (ulong)input.Length * Prime64_1;
        ulong accHigh = 0;
        int nbRounds = input.Length / 32;

        for (int i = 0; i < 4; i++)
        {
            Mix32B(
                ref accLow,
                ref accHigh,
                input.Slice(32 * i, 16),
                input.Slice((32 * i) + 16, 16),
                secret.Slice(32 * i, 32),
                seed);
        }

        accLow = Avalanche(accLow);
        accHigh = Avalanche(accHigh);

        for (int i = 4; i < nbRounds; i++)
        {
            Mix32B(
                ref accLow,
                ref accHigh,
                input.Slice(32 * i, 16),
                input.Slice((32 * i) + 16, 16),
                secret.Slice((32 * (i - 4)) + 3, 32),
                seed);
        }

        Mix32B(
            ref accLow,
            ref accHigh,
            input.Slice(input.Length - 16, 16),
            input.Slice(input.Length - 32, 16),
            secret.Slice(136 - 17 - 16, 32),
            0UL - seed);

        ulong low64 = accLow + accHigh;
        ulong high64 = (accLow * Prime64_1) + (accHigh * Prime64_4) + (((ulong)input.Length - seed) * Prime64_2);
        return new UInt128(0UL - Avalanche(high64), Avalanche(low64));
    }

    private static UInt128 HashLong(ReadOnlySpan<byte> input, ReadOnlySpan<byte> secret, ulong seed)
    {
        Span<ulong> acc = stackalloc ulong[8]
        {
            Prime32_3,
            Prime64_1,
            Prime64_2,
            Prime64_3,
            Prime64_4,
            Prime32_2,
            Prime64_5,
            Prime32_1,
        };

        int secretLen = secret.Length;
        int nbStripesPerBlock = (secretLen - 64) / 8;
        int blockLen = 64 * nbStripesPerBlock;
        int nbBlocks = (input.Length - 1) / blockLen;

        for (int n = 0; n < nbBlocks; n++)
        {
            AccumulateBlock(acc, input.Slice(n * blockLen, blockLen), secret, nbStripesPerBlock);
            ScrambleAcc(acc, secret.Slice(secretLen - 64, 64));
        }

        int nbStripes = ((input.Length - 1) - (blockLen * nbBlocks)) / 64;
        for (int n = 0; n < nbStripes; n++)
        {
            Accumulate512(acc, input.Slice((nbBlocks * blockLen) + (n * 64), 64), secret.Slice(n * 8, 64));
        }

        Accumulate512(acc, input.Slice(input.Length - 64, 64), secret.Slice(secretLen - 64 - 7, 64));

        ulong low64 = MergeAccs(acc, secret.Slice(11, 64), (ulong)input.Length * Prime64_1);
        ulong high64 = MergeAccs(acc, secret.Slice(secretLen - 64 - 11, 64), ~((ulong)input.Length * Prime64_2));
        return new UInt128(high64, low64);
    }

    private static void AccumulateBlock(Span<ulong> acc, ReadOnlySpan<byte> block, ReadOnlySpan<byte> secret, int nbStripes)
    {
        for (int n = 0; n < nbStripes; n++)
        {
            Accumulate512(acc, block.Slice(n * 64, 64), secret.Slice(n * 8, 64));
        }
    }

    private static void Accumulate512(Span<ulong> acc, ReadOnlySpan<byte> stripe, ReadOnlySpan<byte> secret)
    {
        for (int i = 0; i < 8; i++)
        {
            ulong dataVal = ReadU64(stripe, i * 8);
            ulong dataKey = dataVal ^ ReadU64(secret, i * 8);
            acc[i ^ 1] += dataVal;
            acc[i] += (ulong)(uint)dataKey * (dataKey >> 32);
        }
    }

    private static void ScrambleAcc(Span<ulong> acc, ReadOnlySpan<byte> secret)
    {
        for (int i = 0; i < 8; i++)
        {
            ulong key64 = ReadU64(secret, i * 8);
            ulong accVal = acc[i];
            accVal = XorShift64(accVal, 47);
            accVal ^= key64;
            accVal *= Prime32_1;
            acc[i] = accVal;
        }
    }

    private static ulong MergeAccs(ReadOnlySpan<ulong> acc, ReadOnlySpan<byte> secret, ulong start)
    {
        ulong result = start;
        for (int i = 0; i < 4; i++)
        {
            result += Mix2Accs(acc[2 * i], acc[(2 * i) + 1], secret.Slice(16 * i, 16));
        }

        return Avalanche(result);
    }

    private static ulong Mix2Accs(ulong acc0, ulong acc1, ReadOnlySpan<byte> secret)
    {
        ulong a = acc0 ^ ReadU64(secret, 0);
        ulong b = acc1 ^ ReadU64(secret, 8);
        return Mul128Fold64(a, b);
    }

    private static void Mix32B(
        ref ulong accLow,
        ref ulong accHigh,
        ReadOnlySpan<byte> input1,
        ReadOnlySpan<byte> input2,
        ReadOnlySpan<byte> secret,
        ulong seed)
    {
        accLow += Mix16B(input1, secret.Slice(0, 16), seed);
        accLow ^= ReadU64(input2, 0) + ReadU64(input2, 8);
        accHigh += Mix16B(input2, secret.Slice(16, 16), seed);
        accHigh ^= ReadU64(input1, 0) + ReadU64(input1, 8);
    }

    private static ulong Mix16B(ReadOnlySpan<byte> input, ReadOnlySpan<byte> secret, ulong seed)
    {
        ulong inputLo = ReadU64(input, 0);
        ulong inputHi = ReadU64(input, 8);
        return Mul128Fold64(
            inputLo ^ (ReadU64(secret, 0) + seed),
            inputHi ^ (ReadU64(secret, 8) - seed));
    }

    private static ulong Mul128Fold64(ulong lhs, ulong rhs)
    {
        UInt128 product = (UInt128)lhs * rhs;
        return unchecked((ulong)product) ^ (ulong)(product >> 64);
    }

    private static ulong Avalanche(ulong h64)
    {
        h64 = XorShift64(h64, 37);
        h64 *= PrimeMx1;
        h64 = XorShift64(h64, 32);
        return h64;
    }

    private static ulong Avalanche64(ulong h64)
    {
        h64 ^= h64 >> 33;
        h64 *= Prime64_2;
        h64 ^= h64 >> 29;
        h64 *= Prime64_3;
        h64 ^= h64 >> 32;
        return h64;
    }

    private static ulong XorShift64(ulong v, int shift) => v ^ (v >> shift);

    private static uint ReadU32(ReadOnlySpan<byte> data, int offset) =>
        BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(offset, 4));

    private static ulong ReadU64(ReadOnlySpan<byte> data, int offset) =>
        BinaryPrimitives.ReadUInt64LittleEndian(data.Slice(offset, 8));
}
