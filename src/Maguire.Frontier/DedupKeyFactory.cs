using System.Buffers;
using System.Buffers.Binary;
using System.Globalization;
using System.IO.Hashing;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Frontier;

/// <summary>
/// Deterministic <see cref="DedupKey"/> factory computing 128-bit <see cref="XxHash128"/> fingerprints
/// over <c>(DedupScope, CanonicalKeyBytes)</c> and building exact canonical request keys without blindly
/// stripping query parameters (<c>TECHNICAL-SPEC.md</c> §6.2.1, §6.2.5, §6.3).
/// </summary>
public static class DedupKeyFactory
{
    /// <summary>
    /// Computes a deterministic 128-bit <see cref="XxHash128"/> fingerprint over <paramref name="scope"/>
    /// and <paramref name="canonicalKeyBytes"/>.
    /// </summary>
    public static UInt128 ComputeFingerprint(DedupScope scope, ReadOnlySpan<byte> canonicalKeyBytes)
    {
        ArgumentNullException.ThrowIfNull(scope);
        if (canonicalKeyBytes.IsEmpty)
        {
            throw new ArgumentException("Canonical key bytes cannot be empty.", nameof(canonicalKeyBytes));
        }

        XxHash128 hasher = new();
        AppendLengthPrefixedUtf8(hasher, scope.TenantId.Value);

        Span<byte> kindBytes = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(kindBytes, (int)scope.Kind);
        hasher.Append(kindBytes);

        AppendLengthPrefixedUtf8(hasher, scope.ScopeId);
        AppendLengthPrefixedUtf8(hasher, scope.SourceId);
        AppendLengthPrefixedUtf8(hasher, scope.AuthorizationScope);
        AppendLengthPrefixedUtf8(hasher, scope.TaskKind);

        Span<byte> keyLen = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(keyLen, canonicalKeyBytes.Length);
        hasher.Append(keyLen);
        hasher.Append(canonicalKeyBytes);

        return hasher.GetCurrentHashAsUInt128();
    }

    /// <summary>
    /// Creates a <see cref="DedupKey"/> from pre-canonicalized bytes and <paramref name="scope"/>.
    /// </summary>
    public static DedupKey CreateFromCanonicalBytes(DedupScope scope, ReadOnlyMemory<byte> canonicalKeyBytes)
    {
        UInt128 fingerprint = ComputeFingerprint(scope, canonicalKeyBytes.Span);
        return new DedupKey(scope, canonicalKeyBytes, fingerprint);
    }

    /// <summary>
    /// Creates a <see cref="DedupKey"/> from a canonical string key and <paramref name="scope"/>.
    /// </summary>
    public static DedupKey CreateFromCanonicalString(DedupScope scope, string canonicalKey)
    {
        ArgumentException.ThrowIfNullOrEmpty(canonicalKey);
        byte[] bytes = Encoding.UTF8.GetBytes(canonicalKey);
        return CreateFromCanonicalBytes(scope, bytes);
    }

    /// <summary>
    /// Builds an exact canonical <see cref="DedupKey"/> for a <see cref="RequestSpec"/> respecting
    /// HTTP method, exact URI/query string, body digest, source, authorization scope, and task kind.
    /// </summary>
    public static DedupKey CreateForRequest(DedupScope scope, RequestSpec request)
    {
        ArgumentNullException.ThrowIfNull(scope);
        ArgumentNullException.ThrowIfNull(request);

        ArrayBufferWriter<byte> writer = new(256);
        WriteUtf8Segment(writer, "req");
        WriteUtf8Segment(writer, request.Method);
        WriteUtf8Segment(writer, request.RequestUri.OriginalString);
        WriteUtf8Segment(writer, request.Target.SourceId);
        WriteUtf8Segment(writer, request.Target.AuthorizationScope);
        WriteUtf8Segment(writer, request.HandlerId ?? scope.TaskKind);
        WriteRequestBodyDigest(writer, request.Body);

        ReadOnlyMemory<byte> bytes = writer.WrittenMemory.ToArray();
        return CreateFromCanonicalBytes(scope, bytes);
    }

    /// <summary>
    /// Builds an exact canonical <see cref="DedupKey"/> for a <see cref="TaskSpec"/> within <paramref name="runId"/>.
    /// </summary>
    public static DedupKey CreateForTask(RunId runId, TaskSpec spec)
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

        ReadOnlyMemory<byte> bytes = writer.WrittenMemory.ToArray();
        return CreateFromCanonicalBytes(scope, bytes);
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

    private static void AppendLengthPrefixedUtf8(XxHash128 hasher, string value)
    {
        int maxBytes = Encoding.UTF8.GetMaxByteCount(value.Length);
        byte[]? rented = null;
        Span<byte> buffer = maxBytes <= 512
            ? stackalloc byte[512]
            : (rented = ArrayPool<byte>.Shared.Rent(maxBytes));

        try
        {
            int written = Encoding.UTF8.GetBytes(value, buffer);
            Span<byte> len = stackalloc byte[4];
            BinaryPrimitives.WriteInt32LittleEndian(len, written);
            hasher.Append(len);
            hasher.Append(buffer[..written]);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private static void WriteUtf8Segment(ArrayBufferWriter<byte> writer, string value)
    {
        int byteCount = Encoding.UTF8.GetByteCount(value);
        Span<byte> span = writer.GetSpan(4 + byteCount);
        BinaryPrimitives.WriteInt32LittleEndian(span, byteCount);
        Encoding.UTF8.GetBytes(value, span[4..]);
        writer.Advance(4 + byteCount);
    }

    private static void WriteRawLengthPrefixed(ArrayBufferWriter<byte> writer, ReadOnlySpan<byte> bytes)
    {
        Span<byte> span = writer.GetSpan(4 + bytes.Length);
        BinaryPrimitives.WriteInt32LittleEndian(span, bytes.Length);
        bytes.CopyTo(span[4..]);
        writer.Advance(4 + bytes.Length);
    }
}
