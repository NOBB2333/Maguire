using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Post-admission synchronous request builder exposed by <see cref="IRequestExecutor"/> so Spider code
/// can construct ephemeral headers, signatures, queries, and bodies only after resource admission succeeds.
/// </summary>
public interface IPostAdmissionRequestBuilder
{
    /// <summary>
    /// Gets the pre-admission target declaration governing this request.
    /// </summary>
    RequestTarget Target { get; }

    /// <summary>
    /// Gets the configured HTTP method.
    /// </summary>
    string Method { get; }

    /// <summary>
    /// Gets the configured target path or URI.
    /// </summary>
    string PathOrUri { get; }

    /// <summary>
    /// Gets the currently configured request headers.
    /// </summary>
    IReadOnlyDictionary<string, IReadOnlyList<string>> Headers { get; }

    /// <summary>
    /// Gets the currently configured request body specification.
    /// </summary>
    RequestBodySpec Body { get; }

    /// <summary>
    /// Sets the HTTP method.
    /// </summary>
    /// <param name="method">HTTP method name.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithMethod(string method);

    /// <summary>
    /// Sets the relative path or target URI (must stay within <see cref="RequestTarget.AllowedOrigin"/>).
    /// </summary>
    /// <param name="pathOrUri">Relative path or target URI.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithUri(string pathOrUri);

    /// <summary>
    /// Adds or replaces a request header.
    /// </summary>
    /// <param name="name">Header name.</param>
    /// <param name="value">Header value.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithHeader(string name, string value);

    /// <summary>
    /// Appends a query parameter.
    /// </summary>
    /// <param name="name">Parameter name.</param>
    /// <param name="value">Parameter value.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithQuery(string name, string value);

    /// <summary>
    /// Sets the request body specification.
    /// </summary>
    /// <param name="body">Durable request body specification.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithBody(RequestBodySpec body);

    /// <summary>
    /// Sets the response consumption mode.
    /// </summary>
    /// <param name="mode">Response mode.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithResponseMode(ResponseMode mode);

    /// <summary>
    /// Sets request idempotency classification.
    /// </summary>
    /// <param name="idempotency">Idempotency classification.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithIdempotency(RequestIdempotency idempotency);

    /// <summary>
    /// Sets the per-request timeout.
    /// </summary>
    /// <param name="timeout">Request timeout.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithTimeout(TimeSpan timeout);

    /// <summary>
    /// Sets the retry policy.
    /// </summary>
    /// <param name="retryPolicy">Retry policy.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithRetryPolicy(RetryPolicy retryPolicy);

    /// <summary>
    /// Sets the deduplication policy.
    /// </summary>
    /// <param name="dedupPolicy">Deduplication policy.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithDedupPolicy(DedupPolicy dedupPolicy);

    /// <summary>
    /// Sets the session affinity key.
    /// </summary>
    /// <param name="sessionAffinityKey">Optional session affinity key.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder WithSessionAffinity(string? sessionAffinityKey);

    /// <summary>
    /// Gets a value indicating whether signed headers have been sealed on this builder.
    /// </summary>
    bool IsSigned => false;

    /// <summary>
    /// Gets the read-only set of header names covered by business request signing.
    /// </summary>
    IReadOnlyCollection<string> SignedHeaderNames => Array.Empty<string>();

    /// <summary>
    /// Marks the specified header names as covered by the business signature and freezes signed fields against further mutation.
    /// </summary>
    /// <param name="headerNames">Header names included in the request signature.</param>
    /// <returns>This builder instance.</returns>
    IPostAdmissionRequestBuilder MarkSignedHeaders(params string[] headerNames) => this;
}

/// <summary>
/// Execution correlation and authorization context passed to <see cref="IRequestExecutor"/>.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SolutionId">Owning solution identifier.</param>
/// <param name="SpiderId">Owning spider identifier.</param>
/// <param name="SpiderVersion">Pinned spider version identity.</param>
/// <param name="RunId">Current Run identifier.</param>
/// <param name="GlobalTaskId">Current logical Task identifier.</param>
/// <param name="AttemptEpoch">Current attempt fencing epoch.</param>
/// <param name="WorkerIdentity">Executing worker identity.</param>
/// <param name="Session">Optional isolated session handle bound to the attempt.</param>
/// <param name="CancellationToken">Cancellation token governing the execution.</param>
public sealed record RequestExecutionContext(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunId RunId,
    GlobalTaskId GlobalTaskId,
    AttemptEpoch AttemptEpoch,
    WorkerIdentity WorkerIdentity,
    ISessionHandle? Session = null,
    CancellationToken CancellationToken = default);

/// <summary>
/// Fixed-sequence physical request execution port implemented by <c>Maguire.Runtime</c> (<c>02-DOWNLOADER.md</c> §3).
/// </summary>
public interface IRequestExecutor
{
    /// <summary>
    /// Executes an immutable declarative <see cref="RequestSpec"/> through the fixed 7-step execution pipeline.
    /// </summary>
    /// <param name="context">Execution correlation context.</param>
    /// <param name="request">Immutable request specification.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>A single-owner <see cref="TransportResponse"/>.</returns>
    ValueTask<TransportResponse> ExecuteAsync(
        RequestExecutionContext context,
        RequestSpec request,
        CancellationToken ct = default);

    /// <summary>
    /// Acquires resource admission for <paramref name="target"/> first, invokes <paramref name="configureAfterAdmission"/>
    /// synchronously after admission, validates origin invariants, and executes the request.
    /// </summary>
    /// <param name="context">Execution correlation context.</param>
    /// <param name="target">Pre-admission target declaration.</param>
    /// <param name="configureAfterAdmission">Post-admission synchronous builder callback.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>A single-owner <see cref="TransportResponse"/>.</returns>
    ValueTask<TransportResponse> ExecuteAsync(
        RequestExecutionContext context,
        RequestTarget target,
        Action<IPostAdmissionRequestBuilder> configureAfterAdmission,
        CancellationToken ct = default);
}

/// <summary>
/// Optional read-only probe implemented by <see cref="IRequestExecutor"/> implementations that track
/// undisposed streaming HTTP response permits per Task attempt.
/// </summary>
public interface IAttemptStreamingHttpProbe
{
    /// <summary>
    /// Returns <see langword="true"/> when the specified Task attempt currently holds at least one active
    /// streaming HTTP response permit (released on EOF or stream disposal).
    /// </summary>
    bool HasActiveStreamingHttpPermit(GlobalTaskId taskId, AttemptEpoch attemptEpoch);
}

/// <summary>
/// Isolated authorization session state scoped strictly to <c>(TenantId, AuthorizationScope, SessionId)</c>
/// (<c>02-DOWNLOADER.md</c> §4, <c>03-EXECUTION-AND-STATE.md</c> §2).
/// </summary>
public interface ISessionHandle
{
    /// <summary>
    /// Gets the session identifier.
    /// </summary>
    string SessionId { get; }

    /// <summary>
    /// Gets the owning tenant identifier.
    /// </summary>
    TenantId TenantId { get; }

    /// <summary>
    /// Gets the isolated authorization scope.
    /// </summary>
    string AuthorizationScope { get; }

    /// <summary>
    /// Gets a snapshot of current session headers.
    /// </summary>
    IReadOnlyDictionary<string, string> Headers { get; }

    /// <summary>
    /// Gets a snapshot of current session cookies.
    /// </summary>
    IReadOnlyDictionary<string, string> Cookies { get; }

    /// <summary>
    /// Gets the UTC expiration timestamp of this session.
    /// </summary>
    DateTimeOffset ExpiresAtUtc { get; }

    /// <summary>
    /// Gets a value indicating whether this session has been invalidated.
    /// </summary>
    bool IsInvalidated { get; }

    /// <summary>
    /// Gets a session cookie value by name.
    /// </summary>
    ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default);

    /// <summary>
    /// Sets a session cookie value by name.
    /// </summary>
    ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default);

    /// <summary>
    /// Sets a session header value by name.
    /// </summary>
    ValueTask SetHeaderAsync(string name, string value, CancellationToken ct = default);

    /// <summary>
    /// Parses and applies HTTP <c>Set-Cookie</c> response headers into this isolated session.
    /// </summary>
    ValueTask ApplySetCookieHeadersAsync(IEnumerable<string> setCookieHeaders, CancellationToken ct = default);

    /// <summary>
    /// Invalidates the session so subsequent attempts cannot reuse stale credentials or cookies.
    /// </summary>
    ValueTask InvalidateAsync(CancellationToken ct = default);
}

/// <summary>
/// Port managing tenant- and scope-isolated sessions (<c>02-DOWNLOADER.md</c> §4).
/// </summary>
public interface ISessionManager
{
    /// <summary>
    /// Gets an existing active session or creates a new one for <c>(tenantId, authorizationScope, sessionId)</c>.
    /// </summary>
    ValueTask<ISessionHandle> GetOrCreateAsync(
        TenantId tenantId,
        string authorizationScope,
        string sessionId,
        TimeSpan? ttl = null,
        CancellationToken ct = default);

    /// <summary>
    /// Attempts to retrieve an active non-expired, non-invalidated session.
    /// </summary>
    ValueTask<ISessionHandle?> TryGetAsync(
        TenantId tenantId,
        string authorizationScope,
        string sessionId,
        CancellationToken ct = default);

    /// <summary>
    /// Invalidates the session identified by <c>(tenantId, authorizationScope, sessionId)</c>.
    /// </summary>
    ValueTask InvalidateAsync(
        TenantId tenantId,
        string authorizationScope,
        string sessionId,
        CancellationToken ct = default);
}

/// <summary>
/// Request payload for seeding a Run via <see cref="ISpiderPackageExecutor"/>.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SolutionId">Owning solution identifier.</param>
/// <param name="SpiderId">Target spider identifier.</param>
/// <param name="SpiderVersion">Pinned spider version identity.</param>
/// <param name="RunId">Current Run identifier.</param>
/// <param name="SeedInputUtf8Json">Serialized UTF-8 JSON seed input.</param>
/// <param name="Parameters">Optional string parameters.</param>
public sealed record SpiderSeedExecutionRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunId RunId,
    ReadOnlyMemory<byte> SeedInputUtf8Json,
    IReadOnlyDictionary<string, string>? Parameters = null);

/// <summary>
/// Request payload for invoking a <c>[SpiderOperation]</c> or <c>[SpiderHandler]</c> via <see cref="ISpiderPackageExecutor"/>.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SolutionId">Owning solution identifier.</param>
/// <param name="SpiderId">Target spider identifier.</param>
/// <param name="SpiderVersion">Pinned spider version identity.</param>
/// <param name="RunId">Current Run identifier.</param>
/// <param name="TaskId">Current Task identifier.</param>
/// <param name="AttemptEpoch">Current attempt fencing epoch.</param>
/// <param name="WorkerIdentity">Executing worker identity.</param>
/// <param name="TargetName">Stable operation or handler identifier.</param>
/// <param name="InputUtf8Json">Serialized UTF-8 JSON input for operations.</param>
/// <param name="DefaultSourceId">Default authorized source identifier.</param>
/// <param name="DefaultAuthorizationScope">Default authorization scope.</param>
/// <param name="Session">Isolated session handle bound to this attempt.</param>
/// <param name="CancellationToken">Cancellation token.</param>
/// <param name="SecretResolver">Optional tenant-scoped secret resolver bound to <paramref name="TenantId"/>.</param>
public sealed record SpiderExecutionRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    WorkerIdentity WorkerIdentity,
    string TargetName,
    ReadOnlyMemory<byte> InputUtf8Json,
    string DefaultSourceId,
    string DefaultAuthorizationScope,
    ISessionHandle Session,
    CancellationToken CancellationToken = default,
    Func<string, CancellationToken, ValueTask<string?>>? SecretResolver = null);

/// <summary>
/// Outcome produced by invoking a <c>[SpiderOperation]</c>.
/// </summary>
/// <param name="Effects">Accumulated non-mutually-exclusive task effects.</param>
/// <param name="SerializedOutputUtf8Json">Optional serialized UTF-8 JSON operation return payload.</param>
public sealed record SpiderExecutionResult(
    TaskEffects Effects,
    ReadOnlyMemory<byte>? SerializedOutputUtf8Json = null);

/// <summary>
/// Decoupled execution port bridging <c>Maguire.Runtime</c> to compiled Spider packages in <c>Maguire.Sdk</c>
/// without creating a project reference from <c>Runtime</c> to <c>Sdk</c> (<c>TECHNICAL-SPEC.md</c> §2.2).
/// </summary>
public interface ISpiderPackageExecutor
{
    /// <summary>
    /// Streams initial declarative seed requests produced by <c>SeedAsync</c>.
    /// </summary>
    IAsyncEnumerable<RequestSpec> SeedAsync(
        SpiderSeedExecutionRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Executes a compiled <c>[SpiderOperation]</c> and returns its <see cref="TaskEffects"/> and optional return bytes.
    /// </summary>
    ValueTask<SpiderExecutionResult> ExecuteOperationAsync(
        SpiderExecutionRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Executes a compiled <c>[SpiderHandler]</c> for an acquired <see cref="TransportResponse"/>.
    /// </summary>
    ValueTask<TaskEffects> ExecuteHandlerAsync(
        SpiderExecutionRequest request,
        TransportResponse response,
        CancellationToken ct = default);

    /// <summary>
    /// Returns whether the specified <c>[SpiderOperation]</c> allows automatic retry on transient failures.
    /// Returns <see langword="false"/> when <c>[SpiderOperation(IsRetryable = false)]</c> is declared.
    /// </summary>
    bool IsOperationRetryable(SpiderVersionId versionId, SpiderId spiderId, string operationId) => true;

    /// <summary>
    /// Attempts to resolve compiled <c>[SpiderOperation]</c> metadata (<c>IsOpenApi</c>, <c>IsRetryable</c>).
    /// Returns <see langword="null"/> when the spider, version, or operation is unknown to this executor.
    /// </summary>
    (bool IsOpenApi, bool IsRetryable)? TryGetOperationMetadata(
        SpiderVersionId versionId,
        SpiderId spiderId,
        string operationId) => null;
}
