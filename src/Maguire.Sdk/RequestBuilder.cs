using System.Collections.ObjectModel;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Sdk;

/// <summary>
/// Fluent factory for constructing immutable, durable <see cref="RequestSpec"/> definitions without middleware chains.
/// </summary>
public static class Request
{
    /// <summary>
    /// Creates an immutable GET <see cref="RequestSpec"/>.
    /// </summary>
    public static RequestSpec Get(
        string uri,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default") =>
        Create("GET", uri, handler: handler, sourceId: sourceId, authorizationScope: authorizationScope);

    /// <summary>
    /// Creates an immutable HEAD <see cref="RequestSpec"/>.
    /// </summary>
    public static RequestSpec Head(
        string uri,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default") =>
        Create("HEAD", uri, handler: handler, sourceId: sourceId, authorizationScope: authorizationScope);

    /// <summary>
    /// Creates an immutable POST <see cref="RequestSpec"/> with an optional body.
    /// </summary>
    public static RequestSpec Post(
        string uri,
        RequestBodySpec? body = null,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default") =>
        Create("POST", uri, body: body, handler: handler, sourceId: sourceId, authorizationScope: authorizationScope);

    /// <summary>
    /// Creates an immutable POST <see cref="RequestSpec"/> with a UTF-8 JSON serialized payload.
    /// </summary>
    public static RequestSpec Post<TBody>(
        string uri,
        TBody jsonBody,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default",
        JsonSerializerOptions? jsonOptions = null)
    {
        PersistenceContractValidator.ValidateOrThrow(jsonBody);
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(jsonBody, jsonOptions ?? SpiderJsonDefaults.Options);
        return Create(
            "POST",
            uri,
            body: RequestBodySpec.FromUtf8Json(bytes),
            handler: handler,
            sourceId: sourceId,
            authorizationScope: authorizationScope);
    }

    /// <summary>
    /// Creates an immutable PUT <see cref="RequestSpec"/> with an optional body.
    /// </summary>
    public static RequestSpec Put(
        string uri,
        RequestBodySpec? body = null,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default") =>
        Create("PUT", uri, body: body, handler: handler, sourceId: sourceId, authorizationScope: authorizationScope);

    /// <summary>
    /// Creates an immutable PUT <see cref="RequestSpec"/> with a UTF-8 JSON serialized payload.
    /// </summary>
    public static RequestSpec Put<TBody>(
        string uri,
        TBody jsonBody,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default",
        JsonSerializerOptions? jsonOptions = null)
    {
        PersistenceContractValidator.ValidateOrThrow(jsonBody);
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(jsonBody, jsonOptions ?? SpiderJsonDefaults.Options);
        return Create(
            "PUT",
            uri,
            body: RequestBodySpec.FromUtf8Json(bytes),
            handler: handler,
            sourceId: sourceId,
            authorizationScope: authorizationScope);
    }

    /// <summary>
    /// Creates an immutable DELETE <see cref="RequestSpec"/>.
    /// </summary>
    public static RequestSpec Delete(
        string uri,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default") =>
        Create("DELETE", uri, handler: handler, sourceId: sourceId, authorizationScope: authorizationScope);

    /// <summary>
    /// Creates an immutable <see cref="RequestSpec"/> for an explicit HTTP method.
    /// </summary>
    public static RequestSpec Create(
        string method,
        string uri,
        RequestBodySpec? body = null,
        string? handler = null,
        string sourceId = "default",
        string authorizationScope = "default",
        ResponseMode responseMode = ResponseMode.Auto,
        RequestIdempotency? idempotency = null,
        TimeSpan? timeout = null,
        RetryPolicy? retryPolicy = null,
        DedupPolicy? dedupPolicy = null,
        string? sessionAffinityKey = null,
        int priority = 0)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        ArgumentException.ThrowIfNullOrWhiteSpace(uri);

        RequestTarget target = RequestTarget.ForSource(sourceId, uri, sessionAffinityKey, authorizationScope);
        Uri parsedUri = new(uri, UriKind.RelativeOrAbsolute);

        return new RequestSpec(
            method: method,
            requestUri: parsedUri,
            target: target,
            body: body,
            responseMode: responseMode,
            idempotency: idempotency,
            timeout: timeout,
            retryPolicy: retryPolicy,
            dedupPolicy: dedupPolicy,
            handlerId: handler,
            sessionAffinityKey: sessionAffinityKey,
            priority: priority);
    }
}

/// <summary>
/// Single-use synchronous request builder invoked inside the current Attempt ONLY after resource admission
/// to construct ephemeral signed headers, queries, and bodies (<c>01-SPIDER-SDK.md</c> §3, <c>02-DOWNLOADER.md</c> §2–3).
/// </summary>
public sealed class RequestBuilder : IPostAdmissionRequestBuilder
{
    private readonly RequestTarget _target;
    private readonly Dictionary<string, IReadOnlyList<string>> _headers = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<KeyValuePair<string, string>> _queryParams = [];
    private string _method = "GET";
    private string _pathOrUri;
    private RequestBodySpec _body = RequestBodySpec.Empty;
    private ResponseMode _responseMode = ResponseMode.Auto;
    private RequestIdempotency? _idempotency;
    private TimeSpan _timeout = TimeSpan.FromSeconds(30);
    private RetryPolicy _retryPolicy = RetryPolicy.Default;
    private DedupPolicy _dedupPolicy = DedupPolicy.Default;
    private string? _sessionAffinityKey;

    /// <summary>
    /// Initializes a new <see cref="RequestBuilder"/> bound to an already-admitted <see cref="RequestTarget"/>.
    /// </summary>
    /// <param name="target">Pre-admission target declaration.</param>
    public RequestBuilder(RequestTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        _target = target;
        _pathOrUri = target.TargetPathOrUri ?? "/";
        _sessionAffinityKey = target.SessionId;
    }

    /// <summary>
    /// Gets the pre-admission <see cref="RequestTarget"/> governing this builder.
    /// </summary>
    public RequestTarget Target => _target;

    /// <summary>
    /// Gets the configured HTTP method.
    /// </summary>
    public string Method => _method;

    /// <summary>
    /// Gets the configured path or URI string before query string expansion.
    /// </summary>
    public string PathOrUri => _pathOrUri;

    /// <summary>
    /// Gets the currently configured headers.
    /// </summary>
    public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers => _headers;

    /// <summary>
    /// Gets the currently configured body specification.
    /// </summary>
    public RequestBodySpec Body => _body;

    /// <summary>
    /// Sets the HTTP method (e.g., <c>GET</c>, <c>POST</c>).
    /// </summary>
    public RequestBuilder WithMethod(string method)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        _method = method.Trim().ToUpperInvariant();
        return this;
    }

    /// <summary>
    /// Sets the target relative path or URI (must satisfy <see cref="RequestTarget.AllowedOrigin"/>).
    /// </summary>
    public RequestBuilder WithUri(string pathOrUri)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(pathOrUri);
        Uri candidate = new(pathOrUri, UriKind.RelativeOrAbsolute);
        if (!_target.MatchesOrigin(candidate))
        {
            throw new UnauthorizedAccessException(
                $"URI '{pathOrUri}' violates pre-admitted RequestTarget origin '{_target.AllowedOrigin}'.");
        }

        _pathOrUri = pathOrUri.Trim();
        return this;
    }

    /// <summary>
    /// Adds or replaces a single request header.
    /// </summary>
    public RequestBuilder WithHeader(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);
        _headers[name.Trim()] = [value];
        return this;
    }

    /// <summary>
    /// Appends a query parameter without discarding or reordering prior query parameters.
    /// </summary>
    public RequestBuilder WithQuery(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);
        _queryParams.Add(new KeyValuePair<string, string>(name.Trim(), value));
        return this;
    }

    /// <summary>
    /// Sets a UTF-8 JSON body serialized with <see cref="SpiderJsonDefaults.Options"/>.
    /// </summary>
    public RequestBuilder WithJsonBody<T>(T payload, JsonSerializerOptions? jsonOptions = null)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(payload, jsonOptions ?? SpiderJsonDefaults.Options);
        _body = RequestBodySpec.FromUtf8Json(bytes);
        return this;
    }

    /// <summary>
    /// Sets a form URL-encoded body.
    /// </summary>
    public RequestBuilder WithFormBody(IEnumerable<KeyValuePair<string, string>> fields)
    {
        _body = RequestBodySpec.FromForm(fields);
        return this;
    }

    /// <summary>
    /// Sets a raw binary body.
    /// </summary>
    public RequestBuilder WithBytesBody(ReadOnlyMemory<byte> bytes, string contentType = "application/octet-stream")
    {
        _body = RequestBodySpec.FromBytes(bytes, contentType);
        return this;
    }

    /// <summary>
    /// Sets a durable request body specification directly.
    /// </summary>
    public RequestBuilder WithBody(RequestBodySpec body)
    {
        ArgumentNullException.ThrowIfNull(body);
        _body = body;
        return this;
    }

    /// <summary>
    /// Sets the response consumption mode.
    /// </summary>
    public RequestBuilder WithResponseMode(ResponseMode mode)
    {
        _responseMode = mode;
        return this;
    }

    /// <summary>
    /// Sets request idempotency semantics.
    /// </summary>
    public RequestBuilder WithIdempotency(RequestIdempotency idempotency)
    {
        _idempotency = idempotency;
        return this;
    }

    /// <summary>
    /// Sets the per-request timeout.
    /// </summary>
    public RequestBuilder WithTimeout(TimeSpan timeout)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
        _timeout = timeout;
        return this;
    }

    /// <summary>
    /// Sets the retry policy.
    /// </summary>
    public RequestBuilder WithRetryPolicy(RetryPolicy retryPolicy)
    {
        ArgumentNullException.ThrowIfNull(retryPolicy);
        _retryPolicy = retryPolicy;
        return this;
    }

    /// <summary>
    /// Sets the deduplication policy.
    /// </summary>
    public RequestBuilder WithDedupPolicy(DedupPolicy dedupPolicy)
    {
        ArgumentNullException.ThrowIfNull(dedupPolicy);
        _dedupPolicy = dedupPolicy;
        return this;
    }

    /// <summary>
    /// Sets the session affinity key.
    /// </summary>
    public RequestBuilder WithSessionAffinity(string? sessionAffinityKey)
    {
        _sessionAffinityKey = string.IsNullOrWhiteSpace(sessionAffinityKey) ? null : sessionAffinityKey.Trim();
        return this;
    }

    /// <summary>
    /// Builds an immutable <see cref="RequestSpec"/> snapshot from this builder.
    /// </summary>
    public RequestSpec BuildSpec()
    {
        Uri finalUri = BuildFinalUri();
        return new RequestSpec(
            method: _method,
            requestUri: finalUri,
            target: _target,
            headers: _headers,
            body: _body,
            responseMode: _responseMode,
            idempotency: _idempotency,
            timeout: _timeout,
            retryPolicy: _retryPolicy,
            dedupPolicy: _dedupPolicy,
            sessionAffinityKey: _sessionAffinityKey);
    }

    /// <summary>
    /// Builds a finalized <see cref="PreparedRequest"/> ready for immediate physical transmission.
    /// </summary>
    public PreparedRequest BuildPrepared(DateTimeOffset preparedAtUtc)
    {
        RequestSpec spec = BuildSpec();
        Uri resolved = spec.RequestUri.IsAbsoluteUri
            ? spec.RequestUri
            : (_target.AllowedOrigin is not null
                ? new Uri(_target.AllowedOrigin, spec.RequestUri)
                : spec.RequestUri);

        if (!_target.MatchesOrigin(resolved))
        {
            throw new UnauthorizedAccessException(
                $"Resolved URI '{resolved}' violates pre-admitted RequestTarget origin '{_target.AllowedOrigin}'.");
        }

        IReadOnlyDictionary<string, IReadOnlyList<string>> frozenHeaders =
            new ReadOnlyDictionary<string, IReadOnlyList<string>>(
                new Dictionary<string, IReadOnlyList<string>>(_headers, StringComparer.OrdinalIgnoreCase));

        return new PreparedRequest(spec, _target, resolved, frozenHeaders, _body, preparedAtUtc);
    }

    private Uri BuildFinalUri()
    {
        if (_queryParams.Count == 0)
        {
            return new Uri(_pathOrUri, UriKind.RelativeOrAbsolute);
        }

        int fragmentIndex = _pathOrUri.IndexOf('#', StringComparison.Ordinal);
        string basePart = fragmentIndex >= 0 ? _pathOrUri[..fragmentIndex] : _pathOrUri;
        string fragmentPart = fragmentIndex >= 0 ? _pathOrUri[fragmentIndex..] : string.Empty;

        StringBuilder sb = new(basePart);
        char separator = basePart.Contains('?', StringComparison.Ordinal) ? '&' : '?';
        foreach ((string key, string value) in _queryParams)
        {
            sb.Append(separator);
            sb.Append(Uri.EscapeDataString(key));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(value));
            separator = '&';
        }

        if (fragmentPart.Length > 0)
        {
            sb.Append(fragmentPart);
        }

        return new Uri(sb.ToString(), UriKind.RelativeOrAbsolute);
    }

    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithMethod(string method) => WithMethod(method);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithUri(string pathOrUri) => WithUri(pathOrUri);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithHeader(string name, string value) => WithHeader(name, value);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithQuery(string name, string value) => WithQuery(name, value);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithBody(RequestBodySpec body) => WithBody(body);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithResponseMode(ResponseMode mode) => WithResponseMode(mode);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithIdempotency(RequestIdempotency idempotency) => WithIdempotency(idempotency);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithTimeout(TimeSpan timeout) => WithTimeout(timeout);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithRetryPolicy(RetryPolicy retryPolicy) => WithRetryPolicy(retryPolicy);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithDedupPolicy(DedupPolicy dedupPolicy) => WithDedupPolicy(dedupPolicy);
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.WithSessionAffinity(string? sessionAffinityKey) => WithSessionAffinity(sessionAffinityKey);
}
