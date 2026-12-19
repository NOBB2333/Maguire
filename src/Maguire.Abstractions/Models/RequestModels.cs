using System.Collections.ObjectModel;
using System.Text;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Pre-admission target declaration specifying authorized source, origin boundary, authorization scope,
/// optional session affinity, and transport identifier before resource admission (<c>02-DOWNLOADER.md</c> §2).
/// </summary>
public sealed record RequestTarget
{
    /// <summary>
    /// Initializes a new <see cref="RequestTarget"/>.
    /// </summary>
    /// <param name="sourceId">Logical authorized data source identifier.</param>
    /// <param name="allowedOrigin">Allowed absolute scheme/host/port origin, or <see langword="null"/> when resolved from source configuration.</param>
    /// <param name="authorizationScope">Authorization and credential isolation scope.</param>
    /// <param name="sessionId">Optional session identifier.</param>
    /// <param name="transportId">Target transport identifier (defaults to <c>"http"</c>).</param>
    /// <param name="targetPathOrUri">Optional initial relative path or target URI.</param>
    public RequestTarget(
        string sourceId,
        Uri? allowedOrigin,
        string authorizationScope,
        string? sessionId = null,
        string transportId = "http",
        string? targetPathOrUri = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(transportId);

        if (allowedOrigin is not null)
        {
            if (!allowedOrigin.IsAbsoluteUri)
            {
                throw new ArgumentException("AllowedOrigin must be an absolute URI when specified.", nameof(allowedOrigin));
            }

            if (!string.IsNullOrEmpty(allowedOrigin.UserInfo))
            {
                throw new ArgumentException("AllowedOrigin must not contain embedded UserInfo credentials.", nameof(allowedOrigin));
            }
        }

        SourceId = sourceId.Trim();
        AllowedOrigin = allowedOrigin;
        AuthorizationScope = authorizationScope.Trim();
        SessionId = string.IsNullOrWhiteSpace(sessionId) ? null : sessionId.Trim();
        TransportId = transportId.Trim();
        TargetPathOrUri = string.IsNullOrWhiteSpace(targetPathOrUri) ? null : targetPathOrUri.Trim();
    }

    /// <summary>
    /// Gets the logical authorized data source identifier.
    /// </summary>
    public string SourceId { get; }

    /// <summary>
    /// Gets the allowed origin boundary when declared.
    /// </summary>
    public Uri? AllowedOrigin { get; }

    /// <summary>
    /// Gets the authorization isolation scope.
    /// </summary>
    public string AuthorizationScope { get; }

    /// <summary>
    /// Gets the optional bound session identifier.
    /// </summary>
    public string? SessionId { get; }

    /// <summary>
    /// Gets the transport identifier.
    /// </summary>
    public string TransportId { get; }

    /// <summary>
    /// Gets the optional target path or URI.
    /// </summary>
    public string? TargetPathOrUri { get; }

    /// <summary>
    /// Declares a pre-admission <see cref="RequestTarget"/> for a source and relative or absolute target path.
    /// </summary>
    /// <param name="sourceId">Logical authorized source identifier.</param>
    /// <param name="targetPathOrUri">Relative path or absolute URI.</param>
    /// <param name="sessionId">Optional session identifier.</param>
    /// <param name="authorizationScope">Authorization scope (defaults to <c>"default"</c>).</param>
    /// <param name="transportId">Transport identifier (defaults to <c>"http"</c>).</param>
    /// <returns>The constructed <see cref="RequestTarget"/>.</returns>
    public static RequestTarget ForSource(
        string sourceId,
        string targetPathOrUri,
        string? sessionId = null,
        string authorizationScope = "default",
        string transportId = "http")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetPathOrUri);
        Uri? origin = null;
        if (Uri.TryCreate(targetPathOrUri, UriKind.Absolute, out Uri? abs))
        {
            origin = new Uri(abs.GetLeftPart(UriPartial.Authority), UriKind.Absolute);
        }

        return new RequestTarget(sourceId, origin, authorizationScope, sessionId, transportId, targetPathOrUri);
    }

    /// <summary>
    /// Verifies whether a candidate resolved URI stays within the declared <see cref="AllowedOrigin"/> boundary
    /// and rejects protocol-relative or backslash-prefixed smuggling prefixes (<c>//</c>, <c>\\</c>, <c>/\</c>, <c>\/</c>).
    /// </summary>
    /// <param name="candidate">Candidate URI to check.</param>
    /// <returns><see langword="true"/> if allowed; otherwise <see langword="false"/>.</returns>
    public bool MatchesOrigin(Uri candidate)
    {
        ArgumentNullException.ThrowIfNull(candidate);

        string rawOriginal = candidate.OriginalString.TrimStart();
        if (rawOriginal.StartsWith("//", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"\\", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"/\", StringComparison.Ordinal) ||
            rawOriginal.StartsWith(@"\/", StringComparison.Ordinal))
        {
            return false;
        }

        if (candidate.IsAbsoluteUri && !string.IsNullOrEmpty(candidate.UserInfo))
        {
            return false;
        }

        if (AllowedOrigin is null)
        {
            return true;
        }

        Uri effective;
        if (candidate.IsAbsoluteUri)
        {
            effective = candidate;
        }
        else if (!Uri.TryCreate(AllowedOrigin, candidate, out Uri? resolved) || !resolved.IsAbsoluteUri)
        {
            return false;
        }
        else
        {
            effective = resolved;
        }

        if (!string.IsNullOrEmpty(effective.UserInfo))
        {
            return false;
        }

        return string.Equals(AllowedOrigin.Scheme, effective.Scheme, StringComparison.OrdinalIgnoreCase)
            && string.Equals(AllowedOrigin.IdnHost, effective.IdnHost, StringComparison.OrdinalIgnoreCase)
            && AllowedOrigin.Port == effective.Port;
    }
}

/// <summary>
/// Representation kind of a durable <see cref="RequestBodySpec"/>.
/// </summary>
public enum RequestBodyKind
{
    /// <summary>
    /// No request body.
    /// </summary>
    Empty = 0,

    /// <summary>
    /// UTF-8 encoded JSON payload.
    /// </summary>
    Utf8Json = 1,

    /// <summary>
    /// Form URL-encoded key-value pairs.
    /// </summary>
    FormUrlEncoded = 2,

    /// <summary>
    /// Raw immutable byte payload.
    /// </summary>
    Bytes = 3,

    /// <summary>
    /// External stored object reference.
    /// </summary>
    StoredRef = 4,
}

/// <summary>
/// Durable, replayable request body specification (never holds non-replayable streams or CLR delegates).
/// </summary>
public sealed record RequestBodySpec
{
    private RequestBodySpec(
        RequestBodyKind kind,
        ReadOnlyMemory<byte> payloadBytes,
        IReadOnlyList<KeyValuePair<string, string>>? formFields,
        StoredObjectRef? storedRef,
        string? contentType)
    {
        Kind = kind;
        PayloadBytes = payloadBytes;
        FormFields = formFields;
        StoredRef = storedRef;
        ContentType = contentType;
    }

    /// <summary>
    /// Gets an empty <see cref="RequestBodySpec"/>.
    /// </summary>
    public static RequestBodySpec Empty { get; } =
        new(RequestBodyKind.Empty, ReadOnlyMemory<byte>.Empty, null, null, null);

    /// <summary>
    /// Gets the request body representation kind.
    /// </summary>
    public RequestBodyKind Kind { get; }

    /// <summary>
    /// Gets the immutable payload bytes when <see cref="Kind"/> is <see cref="RequestBodyKind.Utf8Json"/> or <see cref="RequestBodyKind.Bytes"/>.
    /// </summary>
    public ReadOnlyMemory<byte> PayloadBytes { get; }

    /// <summary>
    /// Gets the form fields when <see cref="Kind"/> is <see cref="RequestBodyKind.FormUrlEncoded"/>.
    /// </summary>
    public IReadOnlyList<KeyValuePair<string, string>>? FormFields { get; }

    /// <summary>
    /// Gets the stored object reference when <see cref="Kind"/> is <see cref="RequestBodyKind.StoredRef"/>.
    /// </summary>
    public StoredObjectRef? StoredRef { get; }

    /// <summary>
    /// Gets the explicit media content type when specified.
    /// </summary>
    public string? ContentType { get; }

    /// <summary>
    /// Creates a UTF-8 JSON <see cref="RequestBodySpec"/>.
    /// </summary>
    /// <param name="utf8Json">Serialized UTF-8 JSON bytes.</param>
    /// <returns>The request body specification.</returns>
    public static RequestBodySpec FromUtf8Json(ReadOnlyMemory<byte> utf8Json) =>
        new(RequestBodyKind.Utf8Json, utf8Json, null, null, "application/json");

    /// <summary>
    /// Creates a UTF-8 JSON <see cref="RequestBodySpec"/> from a JSON string.
    /// </summary>
    /// <param name="json">JSON text.</param>
    /// <returns>The request body specification.</returns>
    public static RequestBodySpec FromJsonString(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        return FromUtf8Json(Encoding.UTF8.GetBytes(json));
    }

    /// <summary>
    /// Creates a form URL-encoded <see cref="RequestBodySpec"/>.
    /// </summary>
    /// <param name="fields">Form key-value fields.</param>
    /// <returns>The request body specification.</returns>
    public static RequestBodySpec FromForm(IEnumerable<KeyValuePair<string, string>> fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        ReadOnlyCollection<KeyValuePair<string, string>> copy = Array.AsReadOnly(fields.ToArray());
        return new(RequestBodyKind.FormUrlEncoded, ReadOnlyMemory<byte>.Empty, copy, null, "application/x-www-form-urlencoded");
    }

    /// <summary>
    /// Creates a raw bytes <see cref="RequestBodySpec"/>.
    /// </summary>
    /// <param name="bytes">Raw bytes.</param>
    /// <param name="contentType">MIME content type.</param>
    /// <returns>The request body specification.</returns>
    public static RequestBodySpec FromBytes(ReadOnlyMemory<byte> bytes, string contentType = "application/octet-stream")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        return new(RequestBodyKind.Bytes, bytes, null, null, contentType.Trim());
    }

    /// <summary>
    /// Creates a stored-object-backed <see cref="RequestBodySpec"/>.
    /// </summary>
    /// <param name="storedRef">Immutable stored object reference.</param>
    /// <returns>The request body specification.</returns>
    public static RequestBodySpec FromStoredRef(StoredObjectRef storedRef)
    {
        ArgumentNullException.ThrowIfNull(storedRef);
        return new(RequestBodyKind.StoredRef, ReadOnlyMemory<byte>.Empty, null, storedRef, storedRef.ContentType);
    }
}

/// <summary>
/// Controls how a response payload is acquired and buffered.
/// </summary>
public enum ResponseMode
{
    /// <summary>
    /// Buffers small payloads within worker byte limits and streams large payloads.
    /// </summary>
    Auto = 0,

    /// <summary>
    /// Buffers up to configured maximum bytes into memory.
    /// </summary>
    Buffer = 1,

    /// <summary>
    /// Exposes a single-owner readable <see cref="Stream"/>.
    /// </summary>
    Stream = 2,

    /// <summary>
    /// Streams directly through the asset storage pipeline.
    /// </summary>
    Asset = 3,
}

/// <summary>
/// Declares whether a physical request can be automatically replayed on transient transport errors.
/// </summary>
public enum RequestIdempotency
{
    /// <summary>
    /// Request is safe to replay under retry budgets.
    /// </summary>
    SafeReplayable = 0,

    /// <summary>
    /// Request has non-idempotent side effects and must not be blindly retried.
    /// </summary>
    NonIdempotent = 1,
}

/// <summary>
/// Retry policy for tasks and replayable requests.
/// </summary>
/// <param name="MaxAttempts">Maximum total attempts (<c>&gt;= 1</c>).</param>
/// <param name="InitialDelay">Initial backoff delay.</param>
/// <param name="MaxDelay">Maximum backoff delay.</param>
/// <param name="BackoffMultiplier">Exponential backoff multiplier (<c>&gt;= 1.0</c>).</param>
/// <param name="RespectRetryAfter">Whether HTTP <c>Retry-After</c> headers are honored.</param>
/// <param name="MaxTotalDuration">Optional overall retry time budget.</param>
public sealed record RetryPolicy(
    int MaxAttempts,
    TimeSpan InitialDelay,
    TimeSpan MaxDelay,
    double BackoffMultiplier = 2.0,
    bool RespectRetryAfter = true,
    TimeSpan? MaxTotalDuration = null)
{
    /// <summary>
    /// Default retry policy (3 attempts, 1s..30s exponential backoff).
    /// </summary>
    public static RetryPolicy Default { get; } = new(3, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(30));

    /// <summary>
    /// Single-attempt policy with no automatic retries.
    /// </summary>
    public static RetryPolicy None { get; } = new(1, TimeSpan.Zero, TimeSpan.Zero, 1.0);
}

/// <summary>
/// Deduplication policy attached to a request or task specification.
/// </summary>
/// <param name="ScopeKind">Deduplication scope boundary.</param>
/// <param name="Enabled">Whether deduplication is active.</param>
/// <param name="CustomScopeId">Optional explicit cross-run scope identifier.</param>
/// <param name="RefreshInterval">Optional minimum refresh interval for periodic re-collection.</param>
public sealed record DedupPolicy(
    DedupScopeKind ScopeKind,
    bool Enabled = true,
    string? CustomScopeId = null,
    TimeSpan? RefreshInterval = null)
{
    /// <summary>
    /// Default per-Run exact deduplication policy.
    /// </summary>
    public static DedupPolicy Default { get; } = new(DedupScopeKind.Run, Enabled: true);

    /// <summary>
    /// Deduplication disabled policy.
    /// </summary>
    public static DedupPolicy Disabled { get; } = new(DedupScopeKind.Run, Enabled: false);
}

/// <summary>
/// Immutable, serializable declarative request specification.
/// </summary>
public sealed record RequestSpec
{
    /// <summary>
    /// Initializes a new <see cref="RequestSpec"/>.
    /// </summary>
    public RequestSpec(
        string method,
        Uri requestUri,
        RequestTarget target,
        IReadOnlyDictionary<string, IReadOnlyList<string>>? headers = null,
        RequestBodySpec? body = null,
        ResponseMode responseMode = ResponseMode.Auto,
        RequestIdempotency? idempotency = null,
        TimeSpan? timeout = null,
        RetryPolicy? retryPolicy = null,
        DedupPolicy? dedupPolicy = null,
        string? handlerId = null,
        string? sessionAffinityKey = null,
        int priority = 0,
        DateTimeOffset? dueAtUtc = null,
        DateTimeOffset? deadlineUtc = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        ArgumentNullException.ThrowIfNull(requestUri);
        ArgumentNullException.ThrowIfNull(target);

        if (!target.MatchesOrigin(requestUri))
        {
            throw new ArgumentException("RequestUri origin violates RequestTarget.AllowedOrigin.", nameof(requestUri));
        }

        string normalizedMethod = ValidateAndNormalizeHttpMethod(method);
        Method = normalizedMethod;
        RequestUri = requestUri;
        Target = target;
        Headers = FreezeHeaders(headers);
        Body = body ?? RequestBodySpec.Empty;
        ResponseMode = responseMode;
        Idempotency = idempotency ?? (normalizedMethod is "GET" or "HEAD"
            ? RequestIdempotency.SafeReplayable
            : RequestIdempotency.NonIdempotent);
        Timeout = timeout ?? TimeSpan.FromSeconds(30);
        RetryPolicy = retryPolicy ?? RetryPolicy.Default;
        DedupPolicy = dedupPolicy ?? DedupPolicy.Default;
        HandlerId = string.IsNullOrWhiteSpace(handlerId) ? null : handlerId.Trim();
        SessionAffinityKey = string.IsNullOrWhiteSpace(sessionAffinityKey) ? null : sessionAffinityKey.Trim();
        Priority = priority;
        DueAtUtc = dueAtUtc;
        DeadlineUtc = deadlineUtc;
    }

    /// <summary>
    /// Gets the HTTP method.
    /// </summary>
    public string Method { get; }

    /// <summary>
    /// Gets the target URI (relative or absolute).
    /// </summary>
    public Uri RequestUri { get; }

    /// <summary>
    /// Gets the pre-admission <see cref="RequestTarget"/>.
    /// </summary>
    public RequestTarget Target { get; }

    /// <summary>
    /// Gets the immutable request headers.
    /// </summary>
    public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers { get; }

    /// <summary>
    /// Gets the durable request body specification.
    /// </summary>
    public RequestBodySpec Body { get; }

    /// <summary>
    /// Gets the requested response consumption mode.
    /// </summary>
    public ResponseMode ResponseMode { get; }

    /// <summary>
    /// Gets the idempotency classification.
    /// </summary>
    public RequestIdempotency Idempotency { get; }

    /// <summary>
    /// Gets the per-request timeout.
    /// </summary>
    public TimeSpan Timeout { get; }

    /// <summary>
    /// Gets the retry policy.
    /// </summary>
    public RetryPolicy RetryPolicy { get; }

    /// <summary>
    /// Gets the deduplication policy.
    /// </summary>
    public DedupPolicy DedupPolicy { get; }

    /// <summary>
    /// Gets the target <c>[SpiderHandler]</c> identifier for declarative dispatch, when present.
    /// </summary>
    public string? HandlerId { get; }

    /// <summary>
    /// Gets the optional session affinity key.
    /// </summary>
    public string? SessionAffinityKey { get; }

    /// <summary>
    /// Gets the scheduling priority.
    /// </summary>
    public int Priority { get; }

    /// <summary>
    /// Gets the optional earliest execution time in UTC.
    /// </summary>
    public DateTimeOffset? DueAtUtc { get; }

    /// <summary>
    /// Gets the optional hard deadline in UTC.
    /// </summary>
    public DateTimeOffset? DeadlineUtc { get; }

    /// <summary>
    /// Gets a value indicating whether business request signing headers have been sealed on this request.
    /// </summary>
    public bool IsSigned { get; init; }

    /// <summary>
    /// Gets the read-only set of header names covered by business request signing.
    /// </summary>
    public IReadOnlyCollection<string> SignedHeaderNames { get; init; } = Array.Empty<string>();

    /// <summary>
    /// Returns a copy with an added or replaced header value.
    /// </summary>
    /// <param name="name">Header name.</param>
    /// <param name="value">Header value.</param>
    /// <returns>A new immutable <see cref="RequestSpec"/>.</returns>
    public RequestSpec WithHeader(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);

        string trimmedName = name.Trim();
        foreach (string signed in SignedHeaderNames)
        {
            if (string.Equals(signed, trimmedName, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    $"Cannot modify signed header '{trimmedName}' after request signing has been sealed.");
            }
        }

        Dictionary<string, IReadOnlyList<string>> copy = new(Headers, StringComparer.OrdinalIgnoreCase)
        {
            [trimmedName] = [value],
        };

        return new RequestSpec(
            Method,
            RequestUri,
            Target,
            copy,
            Body,
            ResponseMode,
            Idempotency,
            Timeout,
            RetryPolicy,
            DedupPolicy,
            HandlerId,
            SessionAffinityKey,
            Priority,
            DueAtUtc,
            DeadlineUtc)
        {
            IsSigned = IsSigned,
            SignedHeaderNames = SignedHeaderNames,
        };
    }

    private static string ValidateAndNormalizeHttpMethod(string method)
    {
        if (string.IsNullOrEmpty(method))
        {
            throw new ArgumentException("HTTP method cannot be empty.", nameof(method));
        }

        for (int i = 0; i < method.Length; i++)
        {
            char c = method[i];
            if (!IsHttpTokenChar(c))
            {
                throw new ArgumentException($"Invalid HTTP method token '{SanitizeTokenForError(method)}'.", nameof(method));
            }
        }

        return method.ToUpperInvariant();
    }

    private static bool IsHttpTokenChar(char c) =>
        (c is >= 'A' and <= 'Z') ||
        (c is >= 'a' and <= 'z') ||
        (c is >= '0' and <= '9') ||
        c is '!' or '#' or '$' or '%' or '&' or '\'' or '*' or '+' or '-' or '.' or '^' or '_' or '`' or '|' or '~';

    private static string SanitizeTokenForError(string raw)
    {
        StringBuilder sb = new(Math.Min(raw.Length, 32));
        int len = Math.Min(raw.Length, 32);
        for (int i = 0; i < len; i++)
        {
            char c = raw[i];
            sb.Append(char.IsControl(c) ? '?' : c);
        }

        return sb.ToString();
    }

    private static ReadOnlyDictionary<string, IReadOnlyList<string>> FreezeHeaders(
        IReadOnlyDictionary<string, IReadOnlyList<string>>? source)
    {
        Dictionary<string, IReadOnlyList<string>> frozen = new(StringComparer.OrdinalIgnoreCase);
        if (source is not null)
        {
            foreach ((string key, IReadOnlyList<string> values) in source)
            {
                if (!string.IsNullOrWhiteSpace(key))
                {
                    frozen[key.Trim()] = Array.AsReadOnly(values.ToArray());
                }
            }
        }

        return new ReadOnlyDictionary<string, IReadOnlyList<string>>(frozen);
    }
}

/// <summary>
/// Fully resolved physical request snapshot created only after resource admission immediately before transport send.
/// </summary>
/// <param name="Spec">The immutable request specification.</param>
/// <param name="Target">The pre-admission target declaration.</param>
/// <param name="ResolvedUri">The resolved absolute target URI.</param>
/// <param name="EffectiveHeaders">The immutable headers finalized for wire transmission.</param>
/// <param name="Body">The request body specification.</param>
/// <param name="PreparedAtUtc">UTC timestamp when preparation completed.</param>
public sealed record PreparedRequest(
    RequestSpec Spec,
    RequestTarget Target,
    Uri ResolvedUri,
    IReadOnlyDictionary<string, IReadOnlyList<string>> EffectiveHeaders,
    RequestBodySpec Body,
    DateTimeOffset PreparedAtUtc)
{
    /// <summary>
    /// Gets a value indicating whether business request signing headers have been sealed on this request.
    /// </summary>
    public bool IsSigned { get; init; }

    /// <summary>
    /// Gets the read-only set of header names covered by business request signing.
    /// </summary>
    public IReadOnlyCollection<string> SignedHeaderNames { get; init; } = Array.Empty<string>();
}
