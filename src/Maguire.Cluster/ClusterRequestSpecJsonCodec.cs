using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Cluster;

/// <summary>
/// Deterministic JSON serializer/deserializer for <see cref="RequestSpec"/> and helper parser for
/// <see cref="SpiderVersionId"/> shared between the gRPC cluster client and server data-plane (<c>Q-07</c>).
/// </summary>
public static class ClusterRequestSpecJsonCodec
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// Serializes a <see cref="RequestSpec"/> into compact UTF-8 JSON for gRPC transport.
    /// </summary>
    public static string Serialize(RequestSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);

        RequestSpecDto dto = new(
            spec.Method,
            spec.RequestUri.OriginalString,
            new RequestTargetDto(
                spec.Target.SourceId,
                spec.Target.AllowedOrigin?.OriginalString,
                spec.Target.AuthorizationScope,
                spec.Target.SessionId,
                spec.Target.TransportId,
                spec.Target.TargetPathOrUri),
            spec.Headers.ToDictionary(static kv => kv.Key, static kv => kv.Value.ToArray(), StringComparer.OrdinalIgnoreCase),
            new RequestBodyDto(
                (int)spec.Body.Kind,
                spec.Body.PayloadBytes.IsEmpty ? null : Convert.ToBase64String(spec.Body.PayloadBytes.Span),
                spec.Body.FormFields?.Select(static kv => new FormFieldDto(kv.Key, kv.Value)).ToArray(),
                spec.Body.StoredRef is null
                    ? null
                    : new StoredRefDto(
                        spec.Body.StoredRef.StoreId,
                        spec.Body.StoredRef.Bucket,
                        spec.Body.StoredRef.Key,
                        spec.Body.StoredRef.Digest?.Value,
                        spec.Body.StoredRef.LengthBytes,
                        spec.Body.StoredRef.ContentType,
                        spec.Body.StoredRef.VersionId),
                spec.Body.ContentType),
            (int)spec.ResponseMode,
            (int)spec.Idempotency,
            (long)spec.Timeout.TotalMilliseconds,
            new RetryPolicyDto(
                spec.RetryPolicy.MaxAttempts,
                (long)spec.RetryPolicy.InitialDelay.TotalMilliseconds,
                (long)spec.RetryPolicy.MaxDelay.TotalMilliseconds,
                spec.RetryPolicy.BackoffMultiplier,
                spec.RetryPolicy.RespectRetryAfter,
                spec.RetryPolicy.MaxTotalDuration.HasValue ? (long)spec.RetryPolicy.MaxTotalDuration.Value.TotalMilliseconds : null),
            new DedupPolicyDto(
                (int)spec.DedupPolicy.ScopeKind,
                spec.DedupPolicy.Enabled,
                spec.DedupPolicy.CustomScopeId,
                spec.DedupPolicy.RefreshInterval.HasValue ? (long)spec.DedupPolicy.RefreshInterval.Value.TotalMilliseconds : null),
            spec.HandlerId,
            spec.SessionAffinityKey,
            spec.Priority,
            spec.DueAtUtc,
            spec.DeadlineUtc);

        return JsonSerializer.Serialize(dto, JsonOptions);
    }

    /// <summary>
    /// Deserializes a <see cref="RequestSpec"/> produced by <see cref="Serialize"/>.
    /// </summary>
    public static RequestSpec Deserialize(string json)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(json);
        RequestSpecDto dto = JsonSerializer.Deserialize<RequestSpecDto>(json, JsonOptions)
            ?? throw new InvalidDataException("Failed to deserialize declarative RequestSpec JSON.");

        Uri requestUri = Uri.TryCreate(dto.RequestUri, UriKind.Absolute, out Uri? abs)
            ? abs
            : new Uri(dto.RequestUri, UriKind.Relative);

        Uri? allowedOrigin = string.IsNullOrWhiteSpace(dto.Target.AllowedOrigin)
            ? null
            : new Uri(dto.Target.AllowedOrigin, UriKind.Absolute);

        RequestTarget target = new(
            dto.Target.SourceId,
            allowedOrigin,
            dto.Target.AuthorizationScope,
            dto.Target.SessionId,
            dto.Target.TransportId,
            dto.Target.TargetPathOrUri);

        Dictionary<string, IReadOnlyList<string>>? headers = null;
        if (dto.Headers is not null)
        {
            headers = new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase);
            foreach ((string key, string[] values) in dto.Headers)
            {
                headers[key] = values;
            }
        }

        RequestBodySpec body = RequestBodySpec.Empty;
        if (dto.Body is not null)
        {
            RequestBodyKind bodyKind = (RequestBodyKind)dto.Body.Kind;
            body = bodyKind switch
            {
                RequestBodyKind.Empty => RequestBodySpec.Empty,
                RequestBodyKind.Utf8Json => RequestBodySpec.FromUtf8Json(
                    string.IsNullOrEmpty(dto.Body.PayloadBase64) ? ReadOnlyMemory<byte>.Empty : Convert.FromBase64String(dto.Body.PayloadBase64)),
                RequestBodyKind.Bytes => RequestBodySpec.FromBytes(
                    string.IsNullOrEmpty(dto.Body.PayloadBase64) ? ReadOnlyMemory<byte>.Empty : Convert.FromBase64String(dto.Body.PayloadBase64),
                    dto.Body.ContentType ?? "application/octet-stream"),
                RequestBodyKind.FormUrlEncoded => RequestBodySpec.FromForm(
                    (dto.Body.FormFields ?? []).Select(static f => new KeyValuePair<string, string>(f.Key, f.Value))),
                RequestBodyKind.StoredRef when dto.Body.StoredRef is not null => RequestBodySpec.FromStoredRef(
                    new StoredObjectRef(
                        dto.Body.StoredRef.StoreId,
                        dto.Body.StoredRef.Bucket,
                        dto.Body.StoredRef.Key,
                        string.IsNullOrWhiteSpace(dto.Body.StoredRef.Digest) ? null : new AssetId(dto.Body.StoredRef.Digest),
                        dto.Body.StoredRef.LengthBytes,
                        dto.Body.StoredRef.ContentType,
                        dto.Body.StoredRef.VersionId)),
                _ => throw new InvalidDataException($"Unsupported RequestBodyKind {bodyKind}."),
            };
        }

        RetryPolicy retry = dto.RetryPolicy is null
            ? RetryPolicy.Default
            : new RetryPolicy(
                dto.RetryPolicy.MaxAttempts,
                TimeSpan.FromMilliseconds(dto.RetryPolicy.InitialDelayMs),
                TimeSpan.FromMilliseconds(dto.RetryPolicy.MaxDelayMs),
                dto.RetryPolicy.BackoffMultiplier,
                dto.RetryPolicy.RespectRetryAfter,
                dto.RetryPolicy.MaxTotalDurationMs.HasValue
                    ? TimeSpan.FromMilliseconds(dto.RetryPolicy.MaxTotalDurationMs.Value)
                    : null);

        DedupPolicy dedup = dto.DedupPolicy is null
            ? DedupPolicy.Default
            : new DedupPolicy(
                (DedupScopeKind)dto.DedupPolicy.ScopeKind,
                dto.DedupPolicy.Enabled,
                dto.DedupPolicy.CustomScopeId,
                dto.DedupPolicy.RefreshIntervalMs.HasValue
                    ? TimeSpan.FromMilliseconds(dto.DedupPolicy.RefreshIntervalMs.Value)
                    : null);

        return new RequestSpec(
            dto.Method,
            requestUri,
            target,
            headers,
            body,
            (ResponseMode)dto.ResponseMode,
            (RequestIdempotency)dto.Idempotency,
            TimeSpan.FromMilliseconds(dto.TimeoutMs),
            retry,
            dedup,
            dto.HandlerId,
            dto.SessionAffinityKey,
            dto.Priority,
            dto.DueAtUtc,
            dto.DeadlineUtc);
    }

    /// <summary>
    /// Parses a formatted <see cref="SpiderVersionId"/> string (<c>pkg@ver#hash</c>, <c>pkg@ver@hash</c>, or <c>pkg@ver</c>).
    /// </summary>
    public static bool TryParseSpiderVersion(string? raw, out SpiderVersionId? parsed)
    {
        parsed = null;
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        string trimmed = raw.Trim();
        int atIndex = trimmed.IndexOf('@', StringComparison.Ordinal);
        if (atIndex <= 0 || atIndex >= trimmed.Length - 1)
        {
            return false;
        }

        string packageId = trimmed[..atIndex].Trim();
        string remainder = trimmed[(atIndex + 1)..];
        if (string.IsNullOrWhiteSpace(packageId))
        {
            return false;
        }

        int hashIndex = remainder.IndexOf('#', StringComparison.Ordinal);
        if (hashIndex > 0)
        {
            string version = remainder[..hashIndex].Trim();
            string contentHash = remainder[(hashIndex + 1)..].Trim();
            if (string.IsNullOrWhiteSpace(version) || string.IsNullOrWhiteSpace(contentHash))
            {
                return false;
            }

            parsed = new SpiderVersionId(packageId, version, contentHash);
            return true;
        }

        int secondAtIndex = remainder.IndexOf('@', StringComparison.Ordinal);
        if (secondAtIndex > 0)
        {
            string version = remainder[..secondAtIndex].Trim();
            string contentHash = remainder[(secondAtIndex + 1)..].Trim();
            if (string.IsNullOrWhiteSpace(version) || string.IsNullOrWhiteSpace(contentHash))
            {
                return false;
            }

            parsed = new SpiderVersionId(packageId, version, contentHash);
            return true;
        }

        string bareVersion = remainder.Trim();
        if (string.IsNullOrWhiteSpace(bareVersion))
        {
            return false;
        }

        parsed = new SpiderVersionId(packageId, bareVersion, "sha256:unknown");
        return true;
    }

    private sealed record RequestSpecDto(
        string Method,
        string RequestUri,
        RequestTargetDto Target,
        Dictionary<string, string[]>? Headers,
        RequestBodyDto? Body,
        int ResponseMode,
        int Idempotency,
        long TimeoutMs,
        RetryPolicyDto? RetryPolicy,
        DedupPolicyDto? DedupPolicy,
        string? HandlerId,
        string? SessionAffinityKey,
        int Priority,
        DateTimeOffset? DueAtUtc,
        DateTimeOffset? DeadlineUtc);

    private sealed record RequestTargetDto(
        string SourceId,
        string? AllowedOrigin,
        string AuthorizationScope,
        string? SessionId,
        string TransportId,
        string? TargetPathOrUri);

    private sealed record RequestBodyDto(
        int Kind,
        string? PayloadBase64,
        FormFieldDto[]? FormFields,
        StoredRefDto? StoredRef,
        string? ContentType);

    private sealed record FormFieldDto(string Key, string Value);

    private sealed record StoredRefDto(
        string StoreId,
        string Bucket,
        string Key,
        string? Digest,
        long LengthBytes,
        string? ContentType,
        string? VersionId);

    private sealed record RetryPolicyDto(
        int MaxAttempts,
        long InitialDelayMs,
        long MaxDelayMs,
        double BackoffMultiplier,
        bool RespectRetryAfter,
        long? MaxTotalDurationMs);

    private sealed record DedupPolicyDto(
        int ScopeKind,
        bool Enabled,
        string? CustomScopeId,
        long? RefreshIntervalMs);
}
