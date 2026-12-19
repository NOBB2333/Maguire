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
        byte[] bytes = SpiderJsonDefaults.SerializeToUtf8Bytes(jsonBody, jsonOptions);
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
        byte[] bytes = SpiderJsonDefaults.SerializeToUtf8Bytes(jsonBody, jsonOptions);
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
    private readonly ReadOnlyDictionary<string, IReadOnlyList<string>> _readOnlyHeaders;
    private readonly List<KeyValuePair<string, string>> _queryParams = [];
    private readonly HashSet<string> _signedHeaders = new(StringComparer.OrdinalIgnoreCase);
    private readonly ReadOnlySet<string> _readOnlySignedHeaders;
    private string _method = "GET";
    private string _pathOrUri;
    private RequestBodySpec _body = RequestBodySpec.Empty;
    private ResponseMode _responseMode = ResponseMode.Auto;
    private RequestIdempotency? _idempotency;
    private TimeSpan _timeout = TimeSpan.FromSeconds(30);
    private RetryPolicy _retryPolicy = RetryPolicy.Default;
    private DedupPolicy _dedupPolicy = DedupPolicy.Default;
    private string? _sessionAffinityKey;
    private bool _isSigned;

    /// <summary>
    /// Initializes a new <see cref="RequestBuilder"/> bound to an already-admitted <see cref="RequestTarget"/>.
    /// </summary>
    /// <param name="target">Pre-admission target declaration.</param>
    public RequestBuilder(RequestTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        _target = target;
        _readOnlyHeaders = new ReadOnlyDictionary<string, IReadOnlyList<string>>(_headers);
        _readOnlySignedHeaders = new ReadOnlySet<string>(_signedHeaders);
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
    /// Gets a read-only view of the currently configured headers.
    /// </summary>
    public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers => _readOnlyHeaders;

    /// <summary>
    /// Gets the currently configured body specification.
    /// </summary>
    public RequestBodySpec Body => _body;

    /// <summary>
    /// Gets a value indicating whether signed headers have been sealed on this builder.
    /// </summary>
    public bool IsSigned => _isSigned;

    /// <summary>
    /// Gets the read-only set of header names covered by the business signature.
    /// </summary>
    public IReadOnlyCollection<string> SignedHeaderNames => _readOnlySignedHeaders;

    /// <summary>
    /// Sets and validates the HTTP method token (RFC 9110; rejects CR/LF, whitespace, and control characters).
    /// </summary>
    public RequestBuilder WithMethod(string method)
    {
        ThrowIfAlreadySigned("Cannot change HTTP method after marking request signed.");
        ArgumentException.ThrowIfNullOrWhiteSpace(method);
        _method = ValidateAndNormalizeMethod(method);
        return this;
    }

    /// <summary>
    /// Sets the target relative path or URI (must satisfy <see cref="RequestTarget.AllowedOrigin"/> and must not
    /// use protocol-relative or backslash-prefixed smuggling prefixes).
    /// </summary>
    public RequestBuilder WithUri(string pathOrUri)
    {
        ThrowIfAlreadySigned("Cannot change request URI after marking request signed.");
        ArgumentException.ThrowIfNullOrWhiteSpace(pathOrUri);

        string trimmed = pathOrUri.Trim();
        if (IsSmugglingPrefix(trimmed))
        {
            throw new UnauthorizedAccessException(
                "Protocol-relative or backslash-prefixed URI is forbidden post-admission because it can escape the admitted RequestTarget origin.");
        }

        Uri candidate = new(trimmed, UriKind.RelativeOrAbsolute);
        if (!_target.MatchesOrigin(candidate))
        {
            throw new UnauthorizedAccessException(
                $"URI '{SanitizeUriForError(candidate)}' violates pre-admitted RequestTarget origin '{FormatOriginForError(_target.AllowedOrigin)}'.");
        }

        _pathOrUri = trimmed;
        return this;
    }

    /// <summary>
    /// Adds or replaces a single request header.
    /// </summary>
    public RequestBuilder WithHeader(string name, string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);

        string normalizedName = name.Trim();
        if (ContainsCrLf(normalizedName) || ContainsCrLf(value))
        {
            throw new ArgumentException("HTTP header name and value must not contain CR or LF characters.");
        }

        ThrowIfHeaderSigned(normalizedName);
        _headers[normalizedName] = [value];
        return this;
    }

    /// <summary>
    /// Appends a query parameter without discarding or reordering prior query parameters.
    /// </summary>
    public RequestBuilder WithQuery(string name, string value)
    {
        ThrowIfAlreadySigned("Cannot add query parameters after marking request signed.");
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);
        _queryParams.Add(new KeyValuePair<string, string>(name.Trim(), value));
        return this;
    }

    /// <summary>
    /// Sets a UTF-8 JSON body serialized with ALC-safe <see cref="SpiderJsonDefaults"/> options.
    /// </summary>
    public RequestBuilder WithJsonBody<T>(T payload, JsonSerializerOptions? jsonOptions = null)
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        byte[] bytes = SpiderJsonDefaults.SerializeToUtf8Bytes(payload, jsonOptions);
        _body = RequestBodySpec.FromUtf8Json(bytes);
        return this;
    }

    /// <summary>
    /// Sets a form URL-encoded body.
    /// </summary>
    public RequestBuilder WithFormBody(IEnumerable<KeyValuePair<string, string>> fields)
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        _body = RequestBodySpec.FromForm(fields);
        return this;
    }

    /// <summary>
    /// Sets a raw binary body.
    /// </summary>
    public RequestBuilder WithBytesBody(ReadOnlyMemory<byte> bytes, string contentType = "application/octet-stream")
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
        _body = RequestBodySpec.FromBytes(bytes, contentType);
        return this;
    }

    /// <summary>
    /// Sets a durable request body specification directly.
    /// </summary>
    public RequestBuilder WithBody(RequestBodySpec body)
    {
        ThrowIfAlreadySigned("Cannot modify request body after marking request signed.");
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
    /// Marks the specified header names as covered by the business signature and freezes method, URI, query,
    /// body, and signed headers against further mutation (<c>02-DOWNLOADER.md</c> §3, D04).
    /// </summary>
    public RequestBuilder MarkSignedHeaders(params string[] headerNames)
    {
        ArgumentNullException.ThrowIfNull(headerNames);
        if (headerNames.Length == 0)
        {
            throw new ArgumentException("At least one signed header name must be specified.", nameof(headerNames));
        }

        for (int i = 0; i < headerNames.Length; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(headerNames[i], nameof(headerNames));
            _signedHeaders.Add(headerNames[i].Trim());
        }

        _isSigned = true;
        return this;
    }

    /// <summary>
    /// Builds an immutable <see cref="RequestSpec"/> snapshot from this builder.
    /// </summary>
    public RequestSpec BuildSpec()
    {
        Uri finalUri = BuildFinalUri();
        if (!_target.MatchesOrigin(finalUri))
        {
            throw new UnauthorizedAccessException(
                $"URI '{SanitizeUriForError(finalUri)}' violates pre-admitted RequestTarget origin '{FormatOriginForError(_target.AllowedOrigin)}'.");
        }

        IReadOnlyCollection<string> signedSnapshot = _signedHeaders.Count == 0
            ? Array.Empty<string>()
            : Array.AsReadOnly(_signedHeaders.ToArray());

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
            sessionAffinityKey: _sessionAffinityKey)
        {
            IsSigned = _isSigned,
            SignedHeaderNames = signedSnapshot,
        };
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
                $"Resolved URI '{SanitizeUriForError(resolved)}' violates pre-admitted RequestTarget origin '{FormatOriginForError(_target.AllowedOrigin)}'.");
        }

        Dictionary<string, IReadOnlyList<string>> copiedHeaders = new(_headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach ((string key, IReadOnlyList<string> values) in _headers)
        {
            copiedHeaders[key] = Array.AsReadOnly(values.ToArray());
        }

        IReadOnlyDictionary<string, IReadOnlyList<string>> frozenHeaders =
            new ReadOnlyDictionary<string, IReadOnlyList<string>>(copiedHeaders);

        return new PreparedRequest(spec, _target, resolved, frozenHeaders, _body, preparedAtUtc)
        {
            IsSigned = spec.IsSigned,
            SignedHeaderNames = spec.SignedHeaderNames,
        };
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

        StringBuilder sb = new(basePart.Length + (_queryParams.Count * 24) + fragmentPart.Length);
        sb.Append(basePart);

        bool hasQuery = basePart.Contains('?', StringComparison.Ordinal);
        bool endsWithSeparator = basePart.Length > 0 && (basePart[^1] == '?' || basePart[^1] == '&');

        foreach ((string key, string value) in _queryParams)
        {
            if (!hasQuery)
            {
                sb.Append('?');
                hasQuery = true;
            }
            else if (!endsWithSeparator)
            {
                sb.Append('&');
            }

            endsWithSeparator = false;
            sb.Append(Uri.EscapeDataString(key));
            sb.Append('=');
            sb.Append(Uri.EscapeDataString(value));
        }

        if (fragmentPart.Length > 0)
        {
            sb.Append(fragmentPart);
        }

        return new Uri(sb.ToString(), UriKind.RelativeOrAbsolute);
    }

    private void ThrowIfHeaderSigned(string headerName)
    {
        if (_signedHeaders.Contains(headerName))
        {
            throw new InvalidOperationException(
                $"Cannot modify signed header '{headerName}' after MarkSignedHeaders has been called.");
        }
    }

    private void ThrowIfAlreadySigned(string message)
    {
        if (_isSigned)
        {
            throw new InvalidOperationException(message);
        }
    }

    private static string ValidateAndNormalizeMethod(string method)
    {
        for (int i = 0; i < method.Length; i++)
        {
            char c = method[i];
            if (!IsHttpTokenChar(c))
            {
                throw new ArgumentException("Invalid HTTP method token.", nameof(method));
            }
        }

        return method.ToUpperInvariant();
    }

    private static bool IsHttpTokenChar(char c) =>
        (c is >= 'A' and <= 'Z') ||
        (c is >= 'a' and <= 'z') ||
        (c is >= '0' and <= '9') ||
        c is '!' or '#' or '$' or '%' or '&' or '\'' or '*' or '+' or '-' or '.' or '^' or '_' or '`' or '|' or '~';

    private static bool ContainsCrLf(string text) =>
        text.IndexOfAny(['\r', '\n']) >= 0;

    private static bool IsSmugglingPrefix(string raw) =>
        raw.StartsWith("//", StringComparison.Ordinal) ||
        raw.StartsWith(@"\\", StringComparison.Ordinal) ||
        raw.StartsWith(@"/\", StringComparison.Ordinal) ||
        raw.StartsWith(@"\/", StringComparison.Ordinal);

    private static string FormatOriginForError(Uri? origin) =>
        origin is null ? "<none>" : $"{origin.Scheme}://{origin.IdnHost}:{origin.Port}";

    private static string SanitizeUriForError(Uri uri)
    {
        if (!uri.IsAbsoluteUri)
        {
            string raw = uri.OriginalString;
            int cut = raw.IndexOfAny(['?', '#']);
            return cut >= 0 ? raw[..cut] : raw;
        }

        if (string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            return $"{uri.Scheme}://{uri.IdnHost}:{uri.Port}{uri.AbsolutePath}";
        }

        return $"{uri.Scheme}:<redacted>";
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
    IPostAdmissionRequestBuilder IPostAdmissionRequestBuilder.MarkSignedHeaders(params string[] headerNames) => MarkSignedHeaders(headerNames);
}
