using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Persistence.PostgreSql;

internal static class TaskSpecJsonCodec
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    internal static byte[] Serialize(TaskSpec spec)
    {
        TaskSpecDto dto = new(
            (int)spec.Kind,
            spec.SpiderId.Value,
            spec.SpiderVersion.PackageId,
            spec.SpiderVersion.Version,
            spec.SpiderVersion.ContentHash,
            spec.TargetName,
            spec.SchemaId,
            spec.InputUtf8Json.IsEmpty ? null : spec.InputUtf8Json.ToArray(),
            spec.LargeInputRef is null
                ? null
                : new StoredObjectRefDto(
                    spec.LargeInputRef.StoreId,
                    spec.LargeInputRef.Bucket,
                    spec.LargeInputRef.Key,
                    spec.LargeInputRef.Digest?.Value,
                    spec.LargeInputRef.LengthBytes,
                    spec.LargeInputRef.ContentType,
                    spec.LargeInputRef.VersionId),
            spec.DeclarativeRequest is null ? null : ToRequestDto(spec.DeclarativeRequest),
            spec.BusinessKey,
            spec.TenantId.Value,
            spec.SolutionId.Value,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.SessionAffinityKey,
            spec.Priority,
            spec.DueAtUtc,
            spec.DeadlineUtc,
            new DedupPolicyDto(
                (int)spec.DedupPolicy.ScopeKind,
                spec.DedupPolicy.Enabled,
                spec.DedupPolicy.CustomScopeId,
                spec.DedupPolicy.RefreshInterval?.Ticks),
            new RetryPolicyDto(
                spec.RetryPolicy.MaxAttempts,
                spec.RetryPolicy.InitialDelay.Ticks,
                spec.RetryPolicy.MaxDelay.Ticks,
                spec.RetryPolicy.BackoffMultiplier,
                spec.RetryPolicy.RespectRetryAfter,
                spec.RetryPolicy.MaxTotalDuration?.Ticks),
            spec.ParentTaskId?.Value);

        return JsonSerializer.SerializeToUtf8Bytes(dto, JsonOptions);
    }

    internal static TaskSpec Deserialize(ReadOnlySpan<byte> utf8Json)
    {
        TaskSpecDto dto = JsonSerializer.Deserialize<TaskSpecDto>(utf8Json, JsonOptions)
            ?? throw new InvalidOperationException("Corrupted TaskSpec JSON payload.");

        return new TaskSpec(
            (TaskKind)dto.Kind,
            new SpiderId(dto.SpiderId),
            new SpiderVersionId(dto.PackageId, dto.Version, dto.ContentHash),
            dto.TargetName,
            dto.SchemaId,
            dto.InputBytes ?? ReadOnlyMemory<byte>.Empty,
            dto.LargeInputRef is null
                ? null
                : new StoredObjectRef(
                    dto.LargeInputRef.StoreId,
                    dto.LargeInputRef.Bucket,
                    dto.LargeInputRef.Key,
                    dto.LargeInputRef.Digest is null ? null : new AssetId(dto.LargeInputRef.Digest),
                    dto.LargeInputRef.LengthBytes,
                    dto.LargeInputRef.ContentType,
                    dto.LargeInputRef.VersionId),
            dto.DeclarativeRequest is null ? null : FromRequestDto(dto.DeclarativeRequest),
            dto.BusinessKey,
            new TenantId(dto.TenantId),
            new SolutionId(dto.SolutionId),
            dto.SourceId,
            dto.AuthorizationScope,
            dto.SessionAffinityKey,
            dto.Priority,
            dto.DueAtUtc,
            dto.DeadlineUtc,
            dto.DedupPolicy is null
                ? DedupPolicy.Default
                : new DedupPolicy(
                    (DedupScopeKind)dto.DedupPolicy.ScopeKind,
                    dto.DedupPolicy.Enabled,
                    dto.DedupPolicy.CustomScopeId,
                    dto.DedupPolicy.RefreshIntervalTicks.HasValue
                        ? TimeSpan.FromTicks(dto.DedupPolicy.RefreshIntervalTicks.Value)
                        : null),
            dto.RetryPolicy is null
                ? RetryPolicy.Default
                : new RetryPolicy(
                    dto.RetryPolicy.MaxAttempts,
                    TimeSpan.FromTicks(dto.RetryPolicy.InitialDelayTicks),
                    TimeSpan.FromTicks(dto.RetryPolicy.MaxDelayTicks),
                    dto.RetryPolicy.BackoffMultiplier,
                    dto.RetryPolicy.RespectRetryAfter,
                    dto.RetryPolicy.MaxTotalDurationTicks.HasValue
                        ? TimeSpan.FromTicks(dto.RetryPolicy.MaxTotalDurationTicks.Value)
                        : null),
            dto.ParentTaskId.HasValue ? new GlobalTaskId(dto.ParentTaskId.Value) : null);
    }

    internal static string EncodeDedupScope(DedupScope scope) =>
        JsonSerializer.Serialize(
            new[]
            {
                scope.TenantId.Value,
                ((int)scope.Kind).ToString(CultureInfo.InvariantCulture),
                scope.ScopeId,
                scope.SourceId,
                scope.AuthorizationScope,
                scope.TaskKind,
            },
            JsonOptions);

    internal static (long Hi, long Lo) SplitFingerprint(UInt128 fingerprint) =>
        (unchecked((long)(ulong)(fingerprint >> 64)), unchecked((long)(ulong)fingerprint));

    private static RequestSpecDto ToRequestDto(RequestSpec req) =>
        new(
            req.Method,
            req.RequestUri.OriginalString,
            new RequestTargetDto(
                req.Target.SourceId,
                req.Target.AllowedOrigin?.AbsoluteUri,
                req.Target.AuthorizationScope,
                req.Target.SessionId,
                req.Target.TransportId,
                req.Target.TargetPathOrUri),
            req.Headers.ToDictionary(k => k.Key, v => v.Value.ToArray(), StringComparer.OrdinalIgnoreCase),
            new RequestBodyDto(
                (int)req.Body.Kind,
                req.Body.PayloadBytes.IsEmpty ? null : req.Body.PayloadBytes.ToArray(),
                req.Body.FormFields?.Select(kv => new KeyValuePairDto(kv.Key, kv.Value)).ToArray(),
                req.Body.StoredRef is null
                    ? null
                    : new StoredObjectRefDto(
                        req.Body.StoredRef.StoreId,
                        req.Body.StoredRef.Bucket,
                        req.Body.StoredRef.Key,
                        req.Body.StoredRef.Digest?.Value,
                        req.Body.StoredRef.LengthBytes,
                        req.Body.StoredRef.ContentType,
                        req.Body.StoredRef.VersionId),
                req.Body.ContentType),
            (int)req.ResponseMode,
            (int)req.Idempotency,
            req.Timeout.Ticks,
            new RetryPolicyDto(
                req.RetryPolicy.MaxAttempts,
                req.RetryPolicy.InitialDelay.Ticks,
                req.RetryPolicy.MaxDelay.Ticks,
                req.RetryPolicy.BackoffMultiplier,
                req.RetryPolicy.RespectRetryAfter,
                req.RetryPolicy.MaxTotalDuration?.Ticks),
            new DedupPolicyDto(
                (int)req.DedupPolicy.ScopeKind,
                req.DedupPolicy.Enabled,
                req.DedupPolicy.CustomScopeId,
                req.DedupPolicy.RefreshInterval?.Ticks),
            req.HandlerId,
            req.SessionAffinityKey,
            req.Priority,
            req.DueAtUtc,
            req.DeadlineUtc);

    private static RequestSpec FromRequestDto(RequestSpecDto dto)
    {
        RequestTarget target = new(
            dto.Target.SourceId,
            string.IsNullOrWhiteSpace(dto.Target.AllowedOrigin) ? null : new Uri(dto.Target.AllowedOrigin, UriKind.Absolute),
            dto.Target.AuthorizationScope,
            dto.Target.SessionId,
            dto.Target.TransportId,
            dto.Target.TargetPathOrUri);

        RequestBodySpec body = (RequestBodyKind)dto.Body.Kind switch
        {
            RequestBodyKind.Empty => RequestBodySpec.Empty,
            RequestBodyKind.Utf8Json => RequestBodySpec.FromUtf8Json(dto.Body.PayloadBytes ?? Array.Empty<byte>()),
            RequestBodyKind.Bytes => RequestBodySpec.FromBytes(
                dto.Body.PayloadBytes ?? Array.Empty<byte>(),
                dto.Body.ContentType ?? "application/octet-stream"),
            RequestBodyKind.FormUrlEncoded => RequestBodySpec.FromForm(
                (dto.Body.FormFields ?? Array.Empty<KeyValuePairDto>()).Select(kv => new KeyValuePair<string, string>(kv.Key, kv.Value))),
            RequestBodyKind.StoredRef => RequestBodySpec.FromStoredRef(
                new StoredObjectRef(
                    dto.Body.StoredRef!.StoreId,
                    dto.Body.StoredRef.Bucket,
                    dto.Body.StoredRef.Key,
                    dto.Body.StoredRef.Digest is null ? null : new AssetId(dto.Body.StoredRef.Digest),
                    dto.Body.StoredRef.LengthBytes,
                    dto.Body.StoredRef.ContentType,
                    dto.Body.StoredRef.VersionId)),
            _ => RequestBodySpec.Empty,
        };

        Dictionary<string, IReadOnlyList<string>>? headers = dto.Headers?.ToDictionary(
            kv => kv.Key,
            kv => (IReadOnlyList<string>)kv.Value,
            StringComparer.OrdinalIgnoreCase);

        return new RequestSpec(
            dto.Method,
            new Uri(dto.RequestUri, UriKind.RelativeOrAbsolute),
            target,
            headers,
            body,
            (ResponseMode)dto.ResponseMode,
            (RequestIdempotency)dto.Idempotency,
            TimeSpan.FromTicks(dto.TimeoutTicks),
            new RetryPolicy(
                dto.RetryPolicy.MaxAttempts,
                TimeSpan.FromTicks(dto.RetryPolicy.InitialDelayTicks),
                TimeSpan.FromTicks(dto.RetryPolicy.MaxDelayTicks),
                dto.RetryPolicy.BackoffMultiplier,
                dto.RetryPolicy.RespectRetryAfter,
                dto.RetryPolicy.MaxTotalDurationTicks.HasValue
                    ? TimeSpan.FromTicks(dto.RetryPolicy.MaxTotalDurationTicks.Value)
                    : null),
            new DedupPolicy(
                (DedupScopeKind)dto.DedupPolicy.ScopeKind,
                dto.DedupPolicy.Enabled,
                dto.DedupPolicy.CustomScopeId,
                dto.DedupPolicy.RefreshIntervalTicks.HasValue
                    ? TimeSpan.FromTicks(dto.DedupPolicy.RefreshIntervalTicks.Value)
                    : null),
            dto.HandlerId,
            dto.SessionAffinityKey,
            dto.Priority,
            dto.DueAtUtc,
            dto.DeadlineUtc);
    }

    private sealed record TaskSpecDto(
        int Kind,
        string SpiderId,
        string PackageId,
        string Version,
        string ContentHash,
        string TargetName,
        string SchemaId,
        byte[]? InputBytes,
        StoredObjectRefDto? LargeInputRef,
        RequestSpecDto? DeclarativeRequest,
        string? BusinessKey,
        string TenantId,
        string SolutionId,
        string SourceId,
        string AuthorizationScope,
        string? SessionAffinityKey,
        int Priority,
        DateTimeOffset? DueAtUtc,
        DateTimeOffset? DeadlineUtc,
        DedupPolicyDto? DedupPolicy,
        RetryPolicyDto? RetryPolicy,
        long? ParentTaskId);

    private sealed record StoredObjectRefDto(
        string StoreId,
        string Bucket,
        string Key,
        string? Digest,
        long LengthBytes,
        string? ContentType,
        string? VersionId);

    private sealed record RequestSpecDto(
        string Method,
        string RequestUri,
        RequestTargetDto Target,
        Dictionary<string, string[]>? Headers,
        RequestBodyDto Body,
        int ResponseMode,
        int Idempotency,
        long TimeoutTicks,
        RetryPolicyDto RetryPolicy,
        DedupPolicyDto DedupPolicy,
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
        byte[]? PayloadBytes,
        KeyValuePairDto[]? FormFields,
        StoredObjectRefDto? StoredRef,
        string? ContentType);

    private sealed record KeyValuePairDto(string Key, string Value);

    private sealed record DedupPolicyDto(
        int ScopeKind,
        bool Enabled,
        string? CustomScopeId,
        long? RefreshIntervalTicks);

    private sealed record RetryPolicyDto(
        int MaxAttempts,
        long InitialDelayTicks,
        long MaxDelayTicks,
        double BackoffMultiplier,
        bool RespectRetryAfter,
        long? MaxTotalDurationTicks);
}
