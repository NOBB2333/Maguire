namespace Maguire.Abstractions.Ports;

/// <summary>
/// Capture verbosity level for unified HTTP/HTTPS exchange tracing (Schema V13).
/// </summary>
public enum HttpTraceCaptureLevel
{
    /// <summary>
    /// Disables HTTP/HTTPS exchange persistence.
    /// </summary>
    Off = 0,

    /// <summary>
    /// Persists only failed/exception exchanges and HTTP responses with status code &gt;= 400.
    /// </summary>
    ErrorsOnly = 1,

    /// <summary>
    /// Persists metadata, timings, and redacted headers for every exchange, omitting request/response bodies.
    /// </summary>
    MetadataOnly = 2,

    /// <summary>
    /// Persists complete metadata, timings, redacted headers, and bounded bodies for every HTTP/HTTPS exchange (default).
    /// </summary>
    Full = 3,
}

/// <summary>
/// Configuration controlling unified HTTP/HTTPS exchange capture and retention (Schema V13).
/// </summary>
public sealed class HttpTraceOptions
{
    /// <summary>
    /// Gets the default maximum captured body length in bytes (2 MiB).
    /// </summary>
    public const int DefaultMaxCapturedBodyBytes = 2 * 1024 * 1024;

    /// <summary>
    /// Gets the default retention window in days (180 days).
    /// </summary>
    public const int DefaultRetentionDays = 180;

    /// <summary>
    /// Gets or sets the active capture level (defaults to <see cref="HttpTraceCaptureLevel.Full"/>).
    /// </summary>
    public HttpTraceCaptureLevel CaptureLevel { get; init; } = HttpTraceCaptureLevel.Full;

    /// <summary>
    /// Gets or sets the maximum UTF-8 text body size persisted per request/response (defaults to 2 MiB).
    /// </summary>
    public int MaxCapturedBodyBytes { get; init; } = DefaultMaxCapturedBodyBytes;

    /// <summary>
    /// Gets or sets the retention window in days stamped into <c>expires_at_utc</c> (defaults to 180 days).
    /// </summary>
    public int RetentionDays { get; init; } = DefaultRetentionDays;

    /// <summary>
    /// Gets or sets whether automatic background purging of expired rows is enabled (defaults to <see langword="false"/>).
    /// </summary>
    public bool AutoPurgeEnabled { get; init; }
}

/// <summary>
/// Authoritative unified HTTP/HTTPS exchange record persisted in <c>runtime.http_exchange</c> (Schema V13).
/// </summary>
public sealed record HttpExchangeRecord(
    long ExchangeId,
    string TenantId,
    long RunId,
    long TaskId,
    long AttemptEpoch,
    short HopIndex,
    string WorkerId,
    long WorkerIncarnation,
    string WorkerHost,
    string? WorkerIp,
    int PartitionId,
    string Scheme,
    string Method,
    string Url,
    string OriginHost,
    string? FinalUrl,
    string? RemoteIp,
    string? ProtocolVersion,
    string RequestHeadersJson,
    string? RequestContentType,
    long RequestBytes,
    string? RequestBody,
    bool RequestBodyTruncated,
    int? StatusCode,
    string? ResponseHeadersJson,
    string? ResponseContentType,
    long ResponseBytes,
    string? ResponseBody,
    bool ResponseBodyTruncated,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    double? AdmissionWaitMs,
    double? ConnectHeadersMs,
    double? BodyReadMs,
    double DurationMs,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Lightweight list projection of a captured HTTP/HTTPS exchange without full body payloads.
/// </summary>
public sealed record HttpExchangeSummary(
    long ExchangeId,
    string TenantId,
    long RunId,
    long TaskId,
    long AttemptEpoch,
    short HopIndex,
    string WorkerId,
    long WorkerIncarnation,
    string WorkerHost,
    string? WorkerIp,
    int PartitionId,
    string Scheme,
    string Method,
    string Url,
    string OriginHost,
    string? FinalUrl,
    string? RemoteIp,
    string? ProtocolVersion,
    string? RequestContentType,
    long RequestBytes,
    bool HasRequestBody,
    bool RequestBodyTruncated,
    string? RequestBodyPreview,
    int? StatusCode,
    string? ResponseContentType,
    long ResponseBytes,
    bool HasResponseBody,
    bool ResponseBodyTruncated,
    string? ResponseBodyPreview,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    double? AdmissionWaitMs,
    double? ConnectHeadersMs,
    double? BodyReadMs,
    double DurationMs,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Filter and pagination criteria for querying <c>runtime.http_exchange</c>.
/// </summary>
public sealed record HttpExchangeQuery(
    long? RunId = null,
    long? TaskId = null,
    IReadOnlyList<string>? AllowedTenantIds = null,
    string? TenantId = null,
    string? StatusClass = null,
    int? StatusCode = null,
    string? Method = null,
    string? WorkerId = null,
    string? Query = null,
    int Limit = 50,
    int Offset = 0);

/// <summary>
/// Offset-paginated page of <see cref="HttpExchangeSummary"/> records.
/// </summary>
public sealed record HttpExchangePage(
    long? RunId,
    long TotalCount,
    IReadOnlyList<HttpExchangeSummary> Items);

/// <summary>
/// Persistence port for the unified <c>runtime.http_exchange</c> trace store (Schema V13).
/// </summary>
public interface IHttpExchangeStore
{
    /// <summary>
    /// Idempotently persists a batch of captured HTTP/HTTPS exchanges.
    /// </summary>
    ValueTask WriteBatchAsync(
        IReadOnlyList<HttpExchangeRecord> exchanges,
        CancellationToken ct = default);

    /// <summary>
    /// Queries HTTP/HTTPS exchange summaries matching <paramref name="query"/>.
    /// </summary>
    ValueTask<HttpExchangePage> QueryRunExchangesAsync(
        HttpExchangeQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Queries all captured HTTP/HTTPS exchanges for a task ordered by <c>(attempt_epoch, hop_index, started_at_utc)</c>.
    /// </summary>
    ValueTask<IReadOnlyList<HttpExchangeRecord>> QueryTaskExchangesAsync(
        long taskId,
        IReadOnlyList<string>? allowedTenantIds = null,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves full exchange details (including complete headers and bodies) for <paramref name="exchangeId"/>.
    /// </summary>
    ValueTask<HttpExchangeRecord?> GetExchangeAsync(
        long exchangeId,
        IReadOnlyList<string>? allowedTenantIds = null,
        CancellationToken ct = default);

    /// <summary>
    /// Deletes expired exchange rows older than <paramref name="olderThanUtc"/> (defaults to <see cref="DateTimeOffset.UtcNow"/>).
    /// </summary>
    ValueTask<long> PurgeExpiredAsync(
        DateTimeOffset? olderThanUtc = null,
        CancellationToken ct = default);
}
