using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;

namespace Maguire.Runtime.Execution;

/// <summary>
/// Options controlling <see cref="RequestExecutor"/> redirect, timeout, and byte-budget behavior.
/// </summary>
public sealed class RequestExecutorOptions
{
    /// <summary>
    /// Gets a value indicating whether HTTP 301/302/303/307/308 redirects are automatically followed with per-hop metering (defaults to <see langword="true"/>).
    /// </summary>
    public bool FollowRedirects { get; init; } = true;

    /// <summary>
    /// Gets the maximum number of redirect hops per logical request execution (defaults to 5).
    /// </summary>
    public int MaxRedirects { get; init; } = 5;

    /// <summary>
    /// Gets a value indicating whether signed requests (<see cref="PreparedRequest.IsSigned"/>) may automatically
    /// follow 3xx redirects (defaults to <see langword="false"/> so business logic can re-sign explicitly).
    /// </summary>
    public bool AllowSignedRequestRedirects { get; init; }

    /// <summary>
    /// Gets the default initial byte reservation for admission when response length is unknown (defaults to 4 KiB).
    /// </summary>
    public long DefaultEstimatedResponseBytes { get; init; } = 4096;

    /// <summary>
    /// Gets the maximum response byte ceiling enforced per physical request (defaults to 16 MiB).
    /// </summary>
    public long MaxResponseBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Gets an optional base URI used to resolve relative target URIs when <see cref="RequestTarget.AllowedOrigin"/> is omitted.
    /// </summary>
    public Uri? DefaultBaseUri { get; init; }

    /// <summary>
    /// Gets the maximum in-process retry sleep duration permitted before returning the transient response
    /// to the caller instead of stalling a worker slot (defaults to 60 seconds; set to <see cref="Timeout.InfiniteTimeSpan"/> to disable).
    /// </summary>
    public TimeSpan MaxRetrySleepDuration { get; init; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps and retry delays.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Gets an optional <see cref="IHttpExchangeStore"/> for persisting unified HTTP/HTTPS request/response traces (Schema V13).
    /// </summary>
    public IHttpExchangeStore? HttpExchangeStore { get; init; }

    /// <summary>
    /// Gets configuration controlling unified HTTP/HTTPS exchange capture (defaults to <see cref="HttpTraceCaptureLevel.Full"/>, 180-day retention).
    /// </summary>
    public HttpTraceOptions? HttpTraceOptions { get; init; }
}

/// <summary>
/// Fixed 7-step physical request execution engine (<c>02-DOWNLOADER.md</c> §3, <c>04-MIDDLEWARE-DECISION.md</c>).
/// Enforces admission before post-admission signing, origin re-verification, isolated session cookies,
/// per-hop redirect metering &amp; header stripping, body-tied permit release, and safe idempotent retries.
/// </summary>
public sealed class RequestExecutor : IRequestExecutor, IAttemptStreamingHttpProbe
{
    private const long MaxRetryAfterSeconds = 86_400L;

    private readonly IResourceGovernor _resourceGovernor;
    private readonly ISessionManager _sessionManager;
    private readonly IReadOnlyDictionary<string, ITransport> _transports;
    private readonly IExecutionObserver _observer;
    private readonly RequestExecutorOptions _options;
    private readonly Lock _streamingGate = new();
    private readonly Dictionary<(long TaskId, long Epoch), int> _activeStreamingByAttempt = new();
    private long _nextRequestId;

    /// <summary>
    /// Initializes a new <see cref="RequestExecutor"/> with a single default <c>"http"</c> transport.
    /// </summary>
    public RequestExecutor(
        IResourceGovernor resourceGovernor,
        ISessionManager sessionManager,
        ITransport httpTransport,
        IExecutionObserver? observer = null,
        RequestExecutorOptions? options = null)
        : this(
            resourceGovernor,
            sessionManager,
            new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase) { ["http"] = httpTransport },
            observer,
            options)
    {
    }

    /// <summary>
    /// Initializes a new <see cref="RequestExecutor"/> with named <see cref="ITransport"/> implementations.
    /// </summary>
    public RequestExecutor(
        IResourceGovernor resourceGovernor,
        ISessionManager sessionManager,
        IReadOnlyDictionary<string, ITransport> transports,
        IExecutionObserver? observer = null,
        RequestExecutorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(resourceGovernor);
        ArgumentNullException.ThrowIfNull(sessionManager);
        ArgumentNullException.ThrowIfNull(transports);

        _resourceGovernor = resourceGovernor;
        _sessionManager = sessionManager;
        _transports = new Dictionary<string, ITransport>(transports, StringComparer.OrdinalIgnoreCase);
        _observer = observer ?? new FaultIsolatedExecutionObserver();
        _options = options ?? new RequestExecutorOptions();
    }

    /// <inheritdoc />
    public bool HasActiveStreamingHttpPermit(GlobalTaskId taskId, AttemptEpoch attemptEpoch)
    {
        using (_streamingGate.EnterScope())
        {
            return _activeStreamingByAttempt.TryGetValue((taskId.Value, attemptEpoch.Value), out int openStreams) && openStreams > 0;
        }
    }

    /// <inheritdoc />
    public ValueTask<TransportResponse> ExecuteAsync(
        RequestExecutionContext context,
        RequestSpec request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(request);
        return ExecuteCoreAsync(context, request.Target, request, configureAfterAdmission: null, ct);
    }

    /// <inheritdoc />
    public ValueTask<TransportResponse> ExecuteAsync(
        RequestExecutionContext context,
        RequestTarget target,
        Action<IPostAdmissionRequestBuilder> configureAfterAdmission,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(configureAfterAdmission);
        return ExecuteCoreAsync(context, target, staticSpec: null, configureAfterAdmission, ct);
    }

    private async ValueTask<TransportResponse> ExecuteCoreAsync(
        RequestExecutionContext context,
        RequestTarget target,
        RequestSpec? staticSpec,
        Action<IPostAdmissionRequestBuilder>? configureAfterAdmission,
        CancellationToken ct)
    {
        using CancellationTokenSource linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, context.CancellationToken);
        CancellationToken effectiveCt = linkedCts.Token;
        effectiveCt.ThrowIfCancellationRequested();

        // Step 1: Validate active attempt state, nested-permit guard, deadline, transport, and isolated session.
        (long TaskId, long Epoch) attemptKey = (context.GlobalTaskId.Value, context.AttemptEpoch.Value);
        int openStreams;
        using (_streamingGate.EnterScope())
        {
            _activeStreamingByAttempt.TryGetValue(attemptKey, out openStreams);
        }

        if (openStreams > 0)
        {
            throw new InvalidOperationException(
                "Cannot initiate a nested HTTP request while holding an undisposed streaming response permit in the same Task attempt.");
        }

        if (!_transports.TryGetValue(target.TransportId, out ITransport? transport))
        {
            throw new NotSupportedException($"No transport registered for TransportId '{target.TransportId}'.");
        }

        if (staticSpec?.DeadlineUtc is DateTimeOffset upfrontDeadline &&
            _options.TimeProvider.GetUtcNow() >= upfrontDeadline)
        {
            throw new TimeoutException($"Request deadline '{upfrontDeadline:O}' has already expired.");
        }

        ISessionHandle? session = await ResolveSessionAsync(context, target, staticSpec?.SessionAffinityKey, effectiveCt)
            .ConfigureAwait(false);

        DateTimeOffset sequenceStartUtc = _options.TimeProvider.GetUtcNow();
        int maxAttempts = staticSpec?.RetryPolicy.MaxAttempts ?? RetryPolicy.Default.MaxAttempts;
        int attemptNumber = 0;

        while (true)
        {
            attemptNumber++;
            effectiveCt.ThrowIfCancellationRequested();

            // Step 2: Acquire resource admission BEFORE constructing ephemeral post-admission signatures.
            long intentTimestamp = Stopwatch.GetTimestamp();
            DateTimeOffset startedAtUtc = _options.TimeProvider.GetUtcNow();
            long requestId = Interlocked.Increment(ref _nextRequestId);

            long estimatedBytes = _options.DefaultEstimatedResponseBytes;
            IResourcePermit permit = await _resourceGovernor.AcquireHttpPermitAsync(
                new HttpAdmissionRequest(
                    context.TenantId,
                    context.SolutionId,
                    context.SpiderId,
                    context.RunId,
                    target,
                    context.WorkerIdentity,
                    estimatedBytes,
                    ConsumeRateToken: true),
                effectiveCt).ConfigureAwait(false);

            TimeSpan admissionWait = Stopwatch.GetElapsedTime(intentTimestamp);
            ResourceWaitReason waitReason = (permit as IAdmissionMetadataPermit)?.WaitReason
                ?? (permit as IResourcePermitMetadata)?.WaitReason
                ?? ResourceWaitReason.None;
            bool permitTransferred = false;
            bool startedEmitted = false;
            bool completedEmitted = false;

            RequestSpec? effectiveSpec = staticSpec;
            TimeSpan? pendingRetryDelay = null;
            try
            {
                // Step 3: Build request after admission, attach isolated session cookies, and re-verify origin.
                BuiltRequest built;
                try
                {
                    built = BuildPreparedAfterAdmission(target, staticSpec, configureAfterAdmission, session);
                }
                catch (UnauthorizedAccessException ex)
                {
                    EmitStartedIfNeeded(ref startedEmitted, context, startedAtUtc, requestId, permit.PolicyRevision);
                    EmitCompletedOnce(
                        ref completedEmitted,
                        ExecutionOutcomeKind.Rejected,
                        Stopwatch.GetElapsedTime(intentTimestamp),
                        admissionWait,
                        waitReason,
                        context,
                        requestId,
                        permit.PolicyRevision,
                        ex.GetType().Name);
                    throw;
                }

                effectiveSpec = built.Spec;
                maxAttempts = effectiveSpec.RetryPolicy.MaxAttempts;

                if (effectiveSpec.DeadlineUtc is DateTimeOffset deadline &&
                    _options.TimeProvider.GetUtcNow() >= deadline)
                {
                    TimeoutException timeoutEx = new($"Request deadline '{deadline:O}' expired after admission.");
                    EmitStartedIfNeeded(ref startedEmitted, context, startedAtUtc, requestId, permit.PolicyRevision);
                    EmitCompletedOnce(
                        ref completedEmitted,
                        ExecutionOutcomeKind.Rejected,
                        Stopwatch.GetElapsedTime(intentTimestamp),
                        admissionWait,
                        waitReason,
                        context,
                        requestId,
                        permit.PolicyRevision,
                        nameof(TimeoutException));
                    throw timeoutEx;
                }

                PreparedRequest currentPrepared = built.Prepared;
                RequestTarget currentTarget = target;
                IResourcePermit currentPermit = permit;
                long currentIntentTs = intentTimestamp;
                TimeSpan currentAdmissionWait = admissionWait;
                ResourceWaitReason currentWaitReason = waitReason;
                long currentRequestId = requestId;

                // Step 4: Send physical request + handle metered redirects.
                EmitStartedIfNeeded(ref startedEmitted, context, startedAtUtc, currentRequestId, currentPermit.PolicyRevision);

                int redirectCount = 0;
                bool isCrossOriginRedirect = false;
                TransportResponse? transportResponse = null;

                while (true)
                {
                    int primaryPermitConsumed = 0;
                    IResourcePermit? transferablePermit = currentPermit;
                    PolicyRevision capturedRevision = currentPermit.PolicyRevision;
                    TransportContext transportCtx = new(
                        currentTarget,
                        context.WorkerIdentity,
                        isCrossOriginRedirect ? null : session?.SessionId,
                        currentRequestId,
                        Activity.Current?.TraceId.ToString(),
                        _options.MaxResponseBytes,
                        context.TenantId,
                        context.SolutionId,
                        context.SpiderId,
                        context.RunId,
                        () => Interlocked.Exchange(ref primaryPermitConsumed, 1) == 0,
                        () =>
                        {
                            Interlocked.Exchange(ref primaryPermitConsumed, 1);
                            return Interlocked.Exchange(ref transferablePermit, null);
                        });

                    try
                    {
                        transportResponse = await transport.SendAsync(currentPrepared, transportCtx, effectiveCt)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException ex)
                    {
                        await CaptureErrorExchangeAsync(
                            context,
                            currentPrepared,
                            startedAtUtc,
                            currentIntentTs,
                            currentAdmissionWait,
                            ex,
                            CancellationToken.None).ConfigureAwait(false);
                        EmitCompletedOnce(
                            ref completedEmitted,
                            ExecutionOutcomeKind.Cancelled,
                            Stopwatch.GetElapsedTime(currentIntentTs),
                            currentAdmissionWait,
                            currentWaitReason,
                            context,
                            currentRequestId,
                            capturedRevision,
                            nameof(OperationCanceledException));
                        Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                        permitTransferred = true;
                        throw;
                    }
                    catch (Exception ex) when (IsTransientException(ex))
                    {
                        await CaptureErrorExchangeAsync(
                            context,
                            currentPrepared,
                            startedAtUtc,
                            currentIntentTs,
                            currentAdmissionWait,
                            ex,
                            CancellationToken.None).ConfigureAwait(false);
                        if (TryComputeRetryDelay(effectiveSpec, attemptNumber, maxAttempts, sequenceStartUtc, retryAfter: null, out TimeSpan backoffDelay))
                        {
                            EmitCompletedOnce(
                                ref completedEmitted,
                                ExecutionOutcomeKind.Retrying,
                                Stopwatch.GetElapsedTime(currentIntentTs),
                                currentAdmissionWait,
                                currentWaitReason,
                                context,
                                currentRequestId,
                                capturedRevision,
                                ex.GetType().Name);
                            Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                            permitTransferred = true;
                            pendingRetryDelay = backoffDelay;
                            transportResponse = null;
                            break;
                        }

                        EmitCompletedOnce(
                            ref completedEmitted,
                            ExecutionOutcomeKind.Failed,
                            Stopwatch.GetElapsedTime(currentIntentTs),
                            currentAdmissionWait,
                            currentWaitReason,
                            context,
                            currentRequestId,
                            capturedRevision,
                            ex.GetType().Name);
                        Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                        permitTransferred = true;
                        throw;
                    }
                    catch (Exception ex)
                    {
                        await CaptureErrorExchangeAsync(
                            context,
                            currentPrepared,
                            startedAtUtc,
                            currentIntentTs,
                            currentAdmissionWait,
                            ex,
                            CancellationToken.None).ConfigureAwait(false);
                        ExecutionOutcomeKind kind = ex is UnauthorizedAccessException
                            ? ExecutionOutcomeKind.Rejected
                            : ExecutionOutcomeKind.Failed;
                        EmitCompletedOnce(
                            ref completedEmitted,
                            kind,
                            Stopwatch.GetElapsedTime(currentIntentTs),
                            currentAdmissionWait,
                            currentWaitReason,
                            context,
                            currentRequestId,
                            capturedRevision,
                            ex.GetType().Name);
                        Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                        permitTransferred = true;
                        throw;
                    }

                    bool responseTransferred = false;
                    try
                    {
                        // Step 5: Apply Set-Cookie headers ONLY to same-origin isolated sessions (never poison across origins).
                        if (!isCrossOriginRedirect &&
                            session is not null &&
                            TryGetHeaderValues(transportResponse.Metadata.Headers, "Set-Cookie", out IReadOnlyList<string>? setCookies) &&
                            setCookies.Count > 0)
                        {
                            await session.ApplySetCookieHeadersAsync(setCookies, effectiveCt).ConfigureAwait(false);
                        }

                        // Check redirect (301/302/303/307/308). Signed requests do NOT auto-redirect by default so callers can re-sign.
                        bool isSigned = currentPrepared.IsSigned ||
                                        currentPrepared.Spec.IsSigned ||
                                        currentPrepared.SignedHeaderNames.Count > 0 ||
                                        currentPrepared.Spec.SignedHeaderNames.Count > 0;

                        if (_options.FollowRedirects &&
                            (!isSigned || _options.AllowSignedRequestRedirects) &&
                            IsRedirectStatus(transportResponse.Metadata.StatusCode) &&
                            TryResolveRedirectLocation(
                                currentPrepared.ResolvedUri,
                                transportResponse.Metadata.Headers,
                                out Uri? redirectUri,
                                out string? redirectRejectReason))
                        {
                            if (redirectRejectReason is not null)
                            {
                                await transportResponse.DisposeAsync().ConfigureAwait(false);
                                transportResponse = null;
                                responseTransferred = true;
                                EmitCompletedOnce(
                                    ref completedEmitted,
                                    ExecutionOutcomeKind.Rejected,
                                    Stopwatch.GetElapsedTime(currentIntentTs),
                                    currentAdmissionWait,
                                    currentWaitReason,
                                    context,
                                    currentRequestId,
                                    capturedRevision,
                                    "DisallowedRedirectUri");
                                Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                                permitTransferred = true;
                                throw new UnauthorizedAccessException(
                                    $"Redirect from '{SanitizeUriForError(currentPrepared.ResolvedUri)}' rejected: {redirectRejectReason}");
                            }

                            if (redirectCount >= _options.MaxRedirects)
                            {
                                await transportResponse.DisposeAsync().ConfigureAwait(false);
                                transportResponse = null;
                                responseTransferred = true;
                                EmitCompletedOnce(
                                    ref completedEmitted,
                                    ExecutionOutcomeKind.Failed,
                                    Stopwatch.GetElapsedTime(currentIntentTs),
                                    currentAdmissionWait,
                                    currentWaitReason,
                                    context,
                                    currentRequestId,
                                    capturedRevision,
                                    "MaxRedirectsExceeded");
                                Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                                permitTransferred = true;
                                throw new HttpRequestException($"Exceeded maximum redirect count ({_options.MaxRedirects}).");
                            }

                            int statusCode = transportResponse.Metadata.StatusCode;
                            if (transportResponse.Body.Kind == ResponseBodyKind.Buffered)
                            {
                                ReadOnlyMemory<byte> redirSlice = transportResponse.Body.TransferBuffered(out IMemoryOwner<byte>? redirOwner);
                                using (redirOwner)
                                {
                                    await CaptureResponseExchangeAsync(
                                        context,
                                        currentPrepared,
                                        transportResponse.Metadata,
                                        redirSlice.Span,
                                        transportResponse.Metadata.ContentLength ?? redirSlice.Length,
                                        currentIntentTs,
                                        currentAdmissionWait,
                                        errorCategory: null,
                                        errorMessage: null).ConfigureAwait(false);
                                }
                            }
                            else
                            {
                                await CaptureResponseExchangeAsync(
                                    context,
                                    currentPrepared,
                                    transportResponse.Metadata,
                                    ReadOnlySpan<byte>.Empty,
                                    transportResponse.Metadata.ContentLength ?? 0,
                                    currentIntentTs,
                                    currentAdmissionWait,
                                    errorCategory: null,
                                    errorMessage: null).ConfigureAwait(false);
                            }

                            await transportResponse.DisposeAsync().ConfigureAwait(false);
                            transportResponse = null;
                            responseTransferred = true;
                            EmitCompletedOnce(
                                ref completedEmitted,
                                ExecutionOutcomeKind.Succeeded,
                                Stopwatch.GetElapsedTime(currentIntentTs),
                                currentAdmissionWait,
                                currentWaitReason,
                                context,
                                currentRequestId,
                                capturedRevision,
                                errorCategory: null);
                            Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                            if (!ReferenceEquals(currentPermit, permit))
                            {
                                permit = currentPermit;
                            }

                            permitTransferred = true;
                            redirectCount++;

                            bool sameOrigin = SameOrigin(currentPrepared.ResolvedUri, redirectUri!);
                            if (!sameOrigin)
                            {
                                isCrossOriginRedirect = true;
                            }

                            string nextMethod = (statusCode == 303 || ((statusCode is 301 or 302) && currentPrepared.Spec.Method is not ("GET" or "HEAD")))
                                ? "GET"
                                : currentPrepared.Spec.Method;
                            RequestBodySpec nextBody = nextMethod is "GET" or "HEAD"
                                ? RequestBodySpec.Empty
                                : currentPrepared.Body;

                            string? hopSessionId = isCrossOriginRedirect ? null : currentTarget.SessionId;
                            RequestTarget hopTarget = new(
                                currentTarget.SourceId,
                                BuildSafeOriginUri(redirectUri!),
                                currentTarget.AuthorizationScope,
                                hopSessionId,
                                currentTarget.TransportId,
                                redirectUri!.PathAndQuery);

                            long hopIntentTs = Stopwatch.GetTimestamp();
                            DateTimeOffset hopStartedAt = _options.TimeProvider.GetUtcNow();
                            currentRequestId = Interlocked.Increment(ref _nextRequestId);

                            currentPermit = await _resourceGovernor.AcquireHttpPermitAsync(
                                new HttpAdmissionRequest(
                                    context.TenantId,
                                    context.SolutionId,
                                    context.SpiderId,
                                    context.RunId,
                                    hopTarget,
                                    context.WorkerIdentity,
                                    estimatedBytes,
                                    ConsumeRateToken: true),
                                effectiveCt).ConfigureAwait(false);

                            permit = currentPermit;
                            permitTransferred = false;
                            startedEmitted = false;
                            completedEmitted = false;

                            currentIntentTs = hopIntentTs;
                            currentAdmissionWait = Stopwatch.GetElapsedTime(hopIntentTs);
                            currentWaitReason = (currentPermit as IAdmissionMetadataPermit)?.WaitReason
                                ?? (currentPermit as IResourcePermitMetadata)?.WaitReason
                                ?? ResourceWaitReason.None;

                            // Always strip Host, Authorization, Proxy-Authorization, Cookie, X-Sign*, X-Auth*, X-Api-Key*,
                            // and all SignedHeaderNames on redirects; re-attach isolated session cookies ONLY on same-origin hops.
                            Dictionary<string, IReadOnlyList<string>> hopHeaders = FilterRedirectHeaders(
                                currentPrepared.EffectiveHeaders,
                                currentPrepared.SignedHeaderNames,
                                currentPrepared.Spec.SignedHeaderNames);
                            if (!isCrossOriginRedirect && sameOrigin && session is not null && !session.IsInvalidated && session.Cookies.Count > 0)
                            {
                                hopHeaders["Cookie"] = [FormatCookieHeader(session.Cookies)];
                            }

                            RequestSpec hopSpec = new(
                                nextMethod,
                                redirectUri,
                                hopTarget,
                                hopHeaders,
                                nextBody,
                                currentPrepared.Spec.ResponseMode,
                                currentPrepared.Spec.Idempotency,
                                currentPrepared.Spec.Timeout,
                                currentPrepared.Spec.RetryPolicy,
                                currentPrepared.Spec.DedupPolicy,
                                currentPrepared.Spec.HandlerId,
                                isCrossOriginRedirect ? null : currentPrepared.Spec.SessionAffinityKey,
                                currentPrepared.Spec.Priority,
                                currentPrepared.Spec.DueAtUtc,
                                currentPrepared.Spec.DeadlineUtc);

                            currentTarget = hopTarget;
                            currentPrepared = new PreparedRequest(
                                hopSpec,
                                hopTarget,
                                redirectUri,
                                new ReadOnlyDictionary<string, IReadOnlyList<string>>(hopHeaders),
                                nextBody,
                                _options.TimeProvider.GetUtcNow());

                            EmitStartedIfNeeded(ref startedEmitted, context, hopStartedAt, currentRequestId, currentPermit.PolicyRevision);
                            continue;
                        }

                        // Step 7: Retryable HTTP status codes (429, 502, 503, 504) when SafeReplayable.
                        if (IsTransientStatusCode(transportResponse.Metadata.StatusCode))
                        {
                            TimeSpan? retryAfter = ParseRetryAfter(transportResponse.Metadata.Headers);
                            if (TryComputeRetryDelay(effectiveSpec, attemptNumber, maxAttempts, sequenceStartUtc, retryAfter, out TimeSpan statusBackoffDelay))
                            {
                                int status = transportResponse.Metadata.StatusCode;
                                if (transportResponse.Body.Kind == ResponseBodyKind.Buffered)
                                {
                                    ReadOnlyMemory<byte> retrySlice = transportResponse.Body.TransferBuffered(out IMemoryOwner<byte>? retryOwner);
                                    using (retryOwner)
                                    {
                                        await CaptureResponseExchangeAsync(
                                            context,
                                            currentPrepared,
                                            transportResponse.Metadata,
                                            retrySlice.Span,
                                            transportResponse.Metadata.ContentLength ?? retrySlice.Length,
                                            currentIntentTs,
                                            currentAdmissionWait,
                                            errorCategory: $"HttpStatus:{status}",
                                            errorMessage: null).ConfigureAwait(false);
                                    }
                                }
                                else
                                {
                                    await CaptureResponseExchangeAsync(
                                        context,
                                        currentPrepared,
                                        transportResponse.Metadata,
                                        ReadOnlySpan<byte>.Empty,
                                        transportResponse.Metadata.ContentLength ?? 0,
                                        currentIntentTs,
                                        currentAdmissionWait,
                                        errorCategory: $"HttpStatus:{status}",
                                        errorMessage: null).ConfigureAwait(false);
                                }

                                await transportResponse.DisposeAsync().ConfigureAwait(false);
                                transportResponse = null;
                                responseTransferred = true;
                                EmitCompletedOnce(
                                    ref completedEmitted,
                                    ExecutionOutcomeKind.Retrying,
                                    Stopwatch.GetElapsedTime(currentIntentTs),
                                    currentAdmissionWait,
                                    currentWaitReason,
                                    context,
                                    currentRequestId,
                                    capturedRevision,
                                    $"HttpStatus:{status}");
                                Interlocked.Exchange(ref transferablePermit, null)?.Dispose();
                                permitTransferred = true;
                                pendingRetryDelay = statusBackoffDelay;
                                break;
                            }
                        }

                        // Step 6: Bind remaining permit (if not already transferred to transport) and observer completion to ResponseBody lifecycle!
                        IResourcePermit? remainingPermit = Interlocked.Exchange(ref transferablePermit, null);
                        TransportResponse finalized = FinalizeOwnedResponse(
                            transportResponse,
                            currentPrepared,
                            remainingPermit,
                            capturedRevision,
                            context,
                            attemptKey,
                            currentTarget.TransportId,
                            currentIntentTs,
                            currentAdmissionWait,
                            currentWaitReason,
                            currentRequestId);

                        responseTransferred = true;
                        permitTransferred = true;
                        return finalized;
                    }
                    finally
                    {
                        if (!responseTransferred && transportResponse is not null)
                        {
                            await transportResponse.DisposeAsync().ConfigureAwait(false);
                        }
                    }
                }
            }
            finally
            {
                if (!permitTransferred)
                {
                    permit.Dispose();
                }
            }

            // Sleep for retry backoff strictly AFTER releasing the HTTP concurrency permit!
            if (pendingRetryDelay.HasValue && pendingRetryDelay.Value > TimeSpan.Zero)
            {
                await Task.Delay(pendingRetryDelay.Value, _options.TimeProvider, effectiveCt).ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<ISessionHandle?> ResolveSessionAsync(
        RequestExecutionContext context,
        RequestTarget target,
        string? specSessionAffinityKey,
        CancellationToken ct)
    {
        if (context.Session is not null)
        {
            return context.Session;
        }

        string? sessionId = target.SessionId ?? specSessionAffinityKey;
        if (string.IsNullOrWhiteSpace(sessionId))
        {
            return null;
        }

        return await _sessionManager.GetOrCreateAsync(
            context.TenantId,
            target.AuthorizationScope,
            sessionId,
            ttl: null,
            ct).ConfigureAwait(false);
    }

    private BuiltRequest BuildPreparedAfterAdmission(
        RequestTarget target,
        RequestSpec? staticSpec,
        Action<IPostAdmissionRequestBuilder>? configureAfterAdmission,
        ISessionHandle? session)
    {
        RequestSpec spec;
        HashSet<string> explicitHeaders = new(StringComparer.OrdinalIgnoreCase);

        if (configureAfterAdmission is not null)
        {
            PostAdmissionRequestBuilder builder = new(target);
            configureAfterAdmission(builder);
            spec = builder.BuildSpec();
            foreach (string key in builder.ExplicitHeaderNames)
            {
                explicitHeaders.Add(key);
            }
        }
        else
        {
            spec = staticSpec!;
            foreach (string key in spec.Headers.Keys)
            {
                explicitHeaders.Add(key);
            }
        }

        Uri resolvedUri = ResolveUri(target, spec.RequestUri);
        if (!target.MatchesOrigin(resolvedUri))
        {
            throw new UnauthorizedAccessException(
                $"Resolved URI '{SanitizeUriForError(resolvedUri)}' violates pre-admitted RequestTarget origin '{FormatOriginForError(target.AllowedOrigin)}'.");
        }

        HashSet<string> signedHeadersSet = spec.SignedHeaderNames.Count == 0
            ? []
            : new HashSet<string>(spec.SignedHeaderNames, StringComparer.OrdinalIgnoreCase);

        Dictionary<string, IReadOnlyList<string>> mergedHeaders = new(spec.Headers, StringComparer.OrdinalIgnoreCase);
        if (session is not null && !session.IsInvalidated)
        {
            foreach ((string name, string value) in session.Headers)
            {
                if (!explicitHeaders.Contains(name) &&
                    !signedHeadersSet.Contains(name) &&
                    !mergedHeaders.ContainsKey(name))
                {
                    mergedHeaders[name] = [value];
                }
            }

            if (session.Cookies.Count > 0 &&
                !explicitHeaders.Contains("Cookie") &&
                !signedHeadersSet.Contains("Cookie") &&
                !mergedHeaders.ContainsKey("Cookie"))
            {
                mergedHeaders["Cookie"] = [FormatCookieHeader(session.Cookies)];
            }
        }

        PreparedRequest prepared = new(
            spec,
            target,
            resolvedUri,
            new ReadOnlyDictionary<string, IReadOnlyList<string>>(mergedHeaders),
            spec.Body,
            _options.TimeProvider.GetUtcNow())
        {
            IsSigned = spec.IsSigned,
            SignedHeaderNames = spec.SignedHeaderNames,
        };

        return new BuiltRequest(spec, prepared);
    }

    private Uri ResolveUri(RequestTarget target, Uri candidate)
    {
        if (candidate.IsAbsoluteUri)
        {
            return candidate;
        }

        Uri? baseUri = target.AllowedOrigin ?? _options.DefaultBaseUri;
        if (baseUri is null)
        {
            throw new InvalidOperationException(
                $"Relative request URI '{candidate}' cannot be resolved without RequestTarget.AllowedOrigin or DefaultBaseUri.");
        }

        return new Uri(baseUri, candidate);
    }

    private TransportResponse FinalizeOwnedResponse(
        TransportResponse response,
        PreparedRequest preparedRequest,
        IResourcePermit? permit,
        PolicyRevision policyRevision,
        RequestExecutionContext context,
        (long TaskId, long Epoch) attemptKey,
        string transportId,
        long intentTimestamp,
        TimeSpan admissionWait,
        ResourceWaitReason waitReason,
        long requestId)
    {
        TransportTimings updatedTimings = response.Metadata.Timings with
        {
            AdmissionWait = admissionWait,
            TotalElapsed = Stopwatch.GetElapsedTime(intentTimestamp),
            CompletedAtUtc = _options.TimeProvider.GetUtcNow(),
        };

        long? observedBytes = response.Metadata.ContentLength
            ?? (response.Body.Kind == ResponseBodyKind.Buffered ? response.Body.ReservedBytes : response.Body.KnownLength);
        AttemptTelemetryScope.Current?.RecordTransport(
            transportId,
            admissionWaitMs: admissionWait.TotalMilliseconds,
            transportElapsedMs: Math.Max(0.0, (updatedTimings.TotalElapsed - admissionWait).TotalMilliseconds),
            httpStatusCode: response.Metadata.StatusCode,
            responseBytes: observedBytes);

        TransportMetadata updatedMetadata = response.Metadata with { Timings = updatedTimings };

        if (response.Body.Kind == ResponseBodyKind.Empty)
        {
            RecordResponseExchangeSync(
                context,
                preparedRequest,
                updatedMetadata,
                ReadOnlySpan<byte>.Empty,
                0,
                errorCategory: null,
                errorMessage: null);
            response.Body.Dispose();
            permit?.Dispose();
            EmitCompleted(
                ExecutionOutcomeKind.Succeeded,
                updatedTimings.TotalElapsed,
                admissionWait,
                waitReason,
                context,
                requestId,
                policyRevision,
                errorCategory: null);
            return new TransportResponse(updatedMetadata, ResponseBody.Empty());
        }

        if (response.Body.Kind == ResponseBodyKind.Buffered)
        {
            // Release HTTP concurrency immediately now that wire bytes are buffered; retain byte-budget permit until ResponseBody.Dispose.
            if (permit is IAdmissionMetadataPermit metadataPermit)
            {
                metadataPermit.ReleaseConcurrencyEarly();
            }
            else if (permit is IResourcePermitMetadata publicMetadataPermit)
            {
                publicMetadataPermit.ReleaseConcurrencyEarly();
            }

            long reservedBytes = response.Body.ReservedBytes;
            bool clearOnDispose = response.Body.ClearOnDispose;
            ReadOnlyMemory<byte> slice = response.Body.TransferBuffered(out IMemoryOwner<byte>? owner);
            RecordResponseExchangeSync(
                context,
                preparedRequest,
                updatedMetadata,
                slice.Span,
                slice.Length,
                errorCategory: null,
                errorMessage: null);
            // Dispose the drained original ResponseBody so any upstream byte-release callback still executes.
            response.Body.Dispose();

            Action<long>? releaseCallback = permit is null ? null : _ => permit.Dispose();
            ResponseBody wrappedBody = owner is not null
                ? ResponseBody.FromMemoryOwner(owner, slice.Length, releaseCallback, reservedBytes, clearOnDispose)
                : ResponseBody.FromMemory(slice, releaseCallback, reservedBytes);

            EmitCompleted(
                ExecutionOutcomeKind.Succeeded,
                updatedTimings.TotalElapsed,
                admissionWait,
                waitReason,
                context,
                requestId,
                policyRevision,
                errorCategory: null);

            return new TransportResponse(updatedMetadata, wrappedBody);
        }

        if (response.Body.Kind == ResponseBodyKind.Streaming)
        {
            Stream innerStream = response.Body.TransferStream();
            long? knownLength = response.Body.KnownLength;
            // Dispose the drained original ResponseBody so any upstream byte-release callback executes cleanly.
            response.Body.Dispose();

            Stream streamToTrack = innerStream;
            HttpTraceOptions traceOpts = _options.HttpTraceOptions ?? DefaultTraceOptions;
            AttemptHttpExchangeScope? activeScope = AttemptHttpExchangeScope.Current;
            bool shouldTraceStream = HttpExchangeSanitizer.ShouldPersist(traceOpts.CaptureLevel, updatedMetadata.StatusCode, errorCategory: null) &&
                                     (activeScope is not null || _options.HttpExchangeStore is not null);
            if (shouldTraceStream)
            {
                long streamExchangeId = ExchangeIdGenerator.NextId();
                short streamHopIndex = activeScope?.NextHopIndex() ?? 0;
                bool captureBodies = HttpExchangeSanitizer.ShouldCaptureBodies(traceOpts.CaptureLevel);
                CapturingReadStream capturing = new(
                    innerStream,
                    traceOpts.MaxCapturedBodyBytes,
                    captureBodies,
                    (capturedBytes, totalRead, streamErr) =>
                    {
                        HttpExchangeRecord record = BuildResponseExchangeRecord(
                            streamExchangeId,
                            streamHopIndex,
                            activeScope?.PartitionId ?? 0,
                            context,
                            preparedRequest,
                            updatedMetadata,
                            capturedBytes,
                            totalRead > 0 ? totalRead : updatedMetadata.ContentLength ?? 0,
                            Stopwatch.GetElapsedTime(intentTimestamp).TotalMilliseconds,
                            streamErr,
                            streamErr,
                            traceOpts);
                        PersistExchangeSync(activeScope, record);
                    });
                activeScope?.RegisterPending(streamExchangeId, capturing.ForceComplete);
                streamToTrack = capturing;
            }

            using (_streamingGate.EnterScope())
            {
                _activeStreamingByAttempt[attemptKey] = _activeStreamingByAttempt.GetValueOrDefault(attemptKey) + 1;
            }

            TrackedPermitStream trackedStream = new(
                streamToTrack,
                permit,
                outcome =>
                {
                    using (_streamingGate.EnterScope())
                    {
                        if (_activeStreamingByAttempt.TryGetValue(attemptKey, out int current))
                        {
                            if (current <= 1)
                            {
                                _activeStreamingByAttempt.Remove(attemptKey);
                            }
                            else
                            {
                                _activeStreamingByAttempt[attemptKey] = current - 1;
                            }
                        }
                    }

                    EmitCompleted(
                        outcome.Kind,
                        Stopwatch.GetElapsedTime(intentTimestamp),
                        admissionWait,
                        waitReason,
                        context,
                        requestId,
                        policyRevision,
                        outcome.ErrorCategory);
                });

            ResponseBody wrappedStreamBody = ResponseBody.FromStream(trackedStream, knownLength);
            return new TransportResponse(updatedMetadata, wrappedStreamBody);
        }

        permit?.Dispose();
        EmitCompleted(
            ExecutionOutcomeKind.Succeeded,
            updatedTimings.TotalElapsed,
            admissionWait,
            waitReason,
            context,
            requestId,
            policyRevision,
            errorCategory: null);
        return new TransportResponse(updatedMetadata, response.Body);
    }

    private static readonly HttpTraceOptions DefaultTraceOptions = new();

    private ValueTask CaptureErrorExchangeAsync(
        RequestExecutionContext context,
        PreparedRequest prepared,
        DateTimeOffset startedAtUtc,
        long intentTimestamp,
        TimeSpan admissionWait,
        Exception ex,
        CancellationToken ct)
    {
        HttpTraceOptions opts = _options.HttpTraceOptions ?? DefaultTraceOptions;
        string errCat = ex.GetType().Name;
        if (!HttpExchangeSanitizer.ShouldPersist(opts.CaptureLevel, statusCode: null, errCat))
        {
            return ValueTask.CompletedTask;
        }

        AttemptHttpExchangeScope? scope = AttemptHttpExchangeScope.Current;
        if (scope is null && _options.HttpExchangeStore is null)
        {
            return ValueTask.CompletedTask;
        }

        bool includeBodies = HttpExchangeSanitizer.ShouldCaptureBodies(opts.CaptureLevel);
        (string? reqCt, long reqBytes, string? reqBody, bool reqTrunc) = HttpExchangeSanitizer.CaptureRequestBody(
            prepared.Body,
            prepared.EffectiveHeaders,
            opts.MaxCapturedBodyBytes,
            includeBodies);

        DateTimeOffset completedAtUtc = _options.TimeProvider.GetUtcNow();
        double durationMs = Stopwatch.GetElapsedTime(intentTimestamp).TotalMilliseconds;
        Uri uri = prepared.ResolvedUri;
        string originHost = uri.IsDefaultPort ? uri.IdnHost : $"{uri.IdnHost}:{uri.Port}";
        long exchangeId = ExchangeIdGenerator.NextId();
        short hopIndex = scope?.NextHopIndex() ?? 0;

        HttpExchangeRecord record = new(
            ExchangeId: exchangeId,
            TenantId: context.TenantId.Value,
            RunId: context.RunId.Value,
            TaskId: context.GlobalTaskId.Value,
            AttemptEpoch: context.AttemptEpoch.Value,
            HopIndex: hopIndex,
            WorkerId: context.WorkerIdentity.WorkerId.Value,
            WorkerIncarnation: context.WorkerIdentity.Incarnation,
            WorkerHost: WorkerHostMetadata.HostName,
            WorkerIp: WorkerHostMetadata.WorkerIp,
            PartitionId: scope?.PartitionId ?? 0,
            Scheme: uri.Scheme.ToLowerInvariant(),
            Method: prepared.Spec.Method,
            Url: uri.AbsoluteUri,
            OriginHost: originHost,
            FinalUrl: null,
            RemoteIp: null,
            ProtocolVersion: null,
            RequestHeadersJson: HttpExchangeSanitizer.RedactHeadersToJson(prepared.EffectiveHeaders),
            RequestContentType: reqCt,
            RequestBytes: reqBytes,
            RequestBody: reqBody,
            RequestBodyTruncated: reqTrunc,
            StatusCode: null,
            ResponseHeadersJson: null,
            ResponseContentType: null,
            ResponseBytes: 0,
            ResponseBody: null,
            ResponseBodyTruncated: false,
            StartedAtUtc: startedAtUtc,
            CompletedAtUtc: completedAtUtc,
            AdmissionWaitMs: admissionWait.TotalMilliseconds,
            ConnectHeadersMs: null,
            BodyReadMs: null,
            DurationMs: durationMs,
            ErrorCategory: errCat,
            ErrorMessage: LogRedactor.SanitizeException(ex, 1024),
            ExpiresAtUtc: startedAtUtc.AddDays(Math.Max(1, opts.RetentionDays)));

        if (scope is not null)
        {
            scope.Record(record);
            return ValueTask.CompletedTask;
        }

        return _options.HttpExchangeStore!.WriteBatchAsync([record], ct);
    }

    private ValueTask CaptureResponseExchangeAsync(
        RequestExecutionContext context,
        PreparedRequest prepared,
        TransportMetadata metadata,
        ReadOnlySpan<byte> responseBodyBytes,
        long totalResponseBytes,
        long intentTimestamp,
        TimeSpan admissionWait,
        string? errorCategory,
        string? errorMessage)
    {
        HttpTraceOptions opts = _options.HttpTraceOptions ?? DefaultTraceOptions;
        if (!HttpExchangeSanitizer.ShouldPersist(opts.CaptureLevel, metadata.StatusCode, errorCategory))
        {
            return ValueTask.CompletedTask;
        }

        AttemptHttpExchangeScope? scope = AttemptHttpExchangeScope.Current;
        if (scope is null && _options.HttpExchangeStore is null)
        {
            return ValueTask.CompletedTask;
        }

        TransportMetadata adjusted = metadata with
        {
            Timings = metadata.Timings with
            {
                AdmissionWait = admissionWait,
                TotalElapsed = Stopwatch.GetElapsedTime(intentTimestamp),
                CompletedAtUtc = _options.TimeProvider.GetUtcNow(),
            },
        };

        long exchangeId = ExchangeIdGenerator.NextId();
        short hopIndex = scope?.NextHopIndex() ?? 0;
        HttpExchangeRecord record = BuildResponseExchangeRecord(
            exchangeId,
            hopIndex,
            scope?.PartitionId ?? 0,
            context,
            prepared,
            adjusted,
            responseBodyBytes,
            totalResponseBytes,
            adjusted.Timings.TotalElapsed.TotalMilliseconds,
            errorCategory,
            errorMessage,
            opts);

        if (scope is not null)
        {
            scope.Record(record);
            return ValueTask.CompletedTask;
        }

        return _options.HttpExchangeStore!.WriteBatchAsync([record], CancellationToken.None);
    }

    private void RecordResponseExchangeSync(
        RequestExecutionContext context,
        PreparedRequest prepared,
        TransportMetadata metadata,
        ReadOnlySpan<byte> responseBodyBytes,
        long totalResponseBytes,
        string? errorCategory,
        string? errorMessage)
    {
        HttpTraceOptions opts = _options.HttpTraceOptions ?? DefaultTraceOptions;
        if (!HttpExchangeSanitizer.ShouldPersist(opts.CaptureLevel, metadata.StatusCode, errorCategory))
        {
            return;
        }

        AttemptHttpExchangeScope? scope = AttemptHttpExchangeScope.Current;
        if (scope is null && _options.HttpExchangeStore is null)
        {
            return;
        }

        long exchangeId = ExchangeIdGenerator.NextId();
        short hopIndex = scope?.NextHopIndex() ?? 0;
        HttpExchangeRecord record = BuildResponseExchangeRecord(
            exchangeId,
            hopIndex,
            scope?.PartitionId ?? 0,
            context,
            prepared,
            metadata,
            responseBodyBytes,
            totalResponseBytes,
            metadata.Timings.TotalElapsed.TotalMilliseconds,
            errorCategory,
            errorMessage,
            opts);

        PersistExchangeSync(scope, record);
    }

    private void PersistExchangeSync(AttemptHttpExchangeScope? scope, HttpExchangeRecord record)
    {
        if (scope is not null)
        {
            scope.Record(record);
            return;
        }

        if (_options.HttpExchangeStore is not null)
        {
            _options.HttpExchangeStore.WriteBatchAsync([record], CancellationToken.None).AsTask().GetAwaiter().GetResult();
        }
    }

    private static HttpExchangeRecord BuildResponseExchangeRecord(
        long exchangeId,
        short hopIndex,
        int partitionId,
        RequestExecutionContext context,
        PreparedRequest prepared,
        TransportMetadata metadata,
        ReadOnlySpan<byte> responseBodyBytes,
        long totalResponseBytes,
        double durationMs,
        string? errorCategory,
        string? errorMessage,
        HttpTraceOptions opts)
    {
        bool includeBodies = HttpExchangeSanitizer.ShouldCaptureBodies(opts.CaptureLevel);
        (string? reqCt, long reqBytes, string? reqBody, bool reqTrunc) = HttpExchangeSanitizer.CaptureRequestBody(
            prepared.Body,
            prepared.EffectiveHeaders,
            opts.MaxCapturedBodyBytes,
            includeBodies);

        long effectiveRespBytes = Math.Max(totalResponseBytes, responseBodyBytes.Length);
        (string? respBody, bool respTrunc) = HttpExchangeSanitizer.CaptureResponseBody(
            responseBodyBytes,
            effectiveRespBytes,
            metadata.ContentType,
            opts.MaxCapturedBodyBytes,
            includeBodies);

        Uri uri = prepared.ResolvedUri;
        string originHost = uri.IsDefaultPort ? uri.IdnHost : $"{uri.IdnHost}:{uri.Port}";
        DateTimeOffset startedAtUtc = metadata.Timings.StartedAtUtc;

        return new HttpExchangeRecord(
            ExchangeId: exchangeId,
            TenantId: context.TenantId.Value,
            RunId: context.RunId.Value,
            TaskId: context.GlobalTaskId.Value,
            AttemptEpoch: context.AttemptEpoch.Value,
            HopIndex: hopIndex,
            WorkerId: context.WorkerIdentity.WorkerId.Value,
            WorkerIncarnation: context.WorkerIdentity.Incarnation,
            WorkerHost: WorkerHostMetadata.HostName,
            WorkerIp: WorkerHostMetadata.WorkerIp,
            PartitionId: partitionId,
            Scheme: uri.Scheme.ToLowerInvariant(),
            Method: prepared.Spec.Method,
            Url: uri.AbsoluteUri,
            OriginHost: originHost,
            FinalUrl: metadata.FinalUri.AbsoluteUri,
            RemoteIp: metadata.RemoteIp,
            ProtocolVersion: metadata.ProtocolVersion,
            RequestHeadersJson: HttpExchangeSanitizer.RedactHeadersToJson(prepared.EffectiveHeaders),
            RequestContentType: reqCt,
            RequestBytes: reqBytes,
            RequestBody: reqBody,
            RequestBodyTruncated: reqTrunc,
            StatusCode: metadata.StatusCode,
            ResponseHeadersJson: HttpExchangeSanitizer.RedactHeadersToJson(metadata.Headers),
            ResponseContentType: metadata.ContentType,
            ResponseBytes: effectiveRespBytes,
            ResponseBody: respBody,
            ResponseBodyTruncated: respTrunc,
            StartedAtUtc: startedAtUtc,
            CompletedAtUtc: metadata.Timings.CompletedAtUtc,
            AdmissionWaitMs: metadata.Timings.AdmissionWait.TotalMilliseconds,
            ConnectHeadersMs: metadata.Timings.ConnectAndHeaders.TotalMilliseconds,
            BodyReadMs: metadata.Timings.BodyRead.TotalMilliseconds,
            DurationMs: Math.Max(0.0, durationMs),
            ErrorCategory: errorCategory,
            ErrorMessage: errorMessage is null ? null : LogRedactor.Sanitize(errorMessage, 1024),
            ExpiresAtUtc: startedAtUtc.AddDays(Math.Max(1, opts.RetentionDays)));
    }

    private void EmitStartedIfNeeded(
        ref bool emitted,
        RequestExecutionContext context,
        DateTimeOffset startedAtUtc,
        long requestId,
        PolicyRevision revision)
    {
        if (emitted)
        {
            return;
        }

        emitted = true;
        ExecutionInfo info = new(
            ExecutionStage.PhysicalRequest,
            startedAtUtc,
            context.TenantId,
            context.SolutionId,
            context.SpiderId,
            context.SpiderVersion,
            context.RunId,
            context.GlobalTaskId,
            context.AttemptEpoch,
            requestId,
            context.WorkerIdentity.WorkerId,
            context.WorkerIdentity.Incarnation,
            Activity.Current?.TraceId.ToString(),
            Activity.Current?.SpanId.ToString(),
            revision);

        _observer.OnStarted(in info);
    }

    private void EmitCompletedOnce(
        ref bool emitted,
        ExecutionOutcomeKind kind,
        TimeSpan duration,
        TimeSpan waitDuration,
        ResourceWaitReason waitReason,
        RequestExecutionContext context,
        long requestId,
        PolicyRevision revision,
        string? errorCategory)
    {
        if (emitted)
        {
            return;
        }

        emitted = true;
        EmitCompleted(kind, duration, waitDuration, waitReason, context, requestId, revision, errorCategory);
    }

    private void EmitCompleted(
        ExecutionOutcomeKind kind,
        TimeSpan duration,
        TimeSpan waitDuration,
        ResourceWaitReason waitReason,
        RequestExecutionContext context,
        long requestId,
        PolicyRevision revision,
        string? errorCategory)
    {
        ExecutionOutcome outcome = new(
            ExecutionStage.PhysicalRequest,
            kind,
            duration.TotalMilliseconds,
            waitDuration.TotalMilliseconds,
            waitReason,
            context.TenantId,
            context.SolutionId,
            context.SpiderId,
            context.SpiderVersion,
            context.RunId,
            context.GlobalTaskId,
            context.AttemptEpoch,
            requestId,
            context.WorkerIdentity.WorkerId,
            context.WorkerIdentity.Incarnation,
            Activity.Current?.TraceId.ToString(),
            Activity.Current?.SpanId.ToString(),
            revision,
            errorCategory);

        _observer.OnCompleted(in outcome);
    }

    private static bool TryGetHeaderValues(
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
        string name,
        out IReadOnlyList<string> values)
    {
        if (headers.TryGetValue(name, out IReadOnlyList<string>? direct))
        {
            values = direct;
            return true;
        }

        foreach ((string key, IReadOnlyList<string> v) in headers)
        {
            if (key.Equals(name, StringComparison.OrdinalIgnoreCase))
            {
                values = v;
                return true;
            }
        }

        values = Array.Empty<string>();
        return false;
    }

    private static string FormatCookieHeader(IReadOnlyDictionary<string, string> cookies) =>
        string.Join("; ", cookies.Select(static kvp => $"{kvp.Key}={kvp.Value}"));

    private static bool IsTransientException(Exception ex) =>
        ex is HttpRequestException or TimeoutException;

    private static bool IsTransientStatusCode(int statusCode) =>
        statusCode is 429 or 502 or 503 or 504;

    private static bool IsRedirectStatus(int statusCode) =>
        statusCode is 301 or 302 or 303 or 307 or 308;

    private static bool TryResolveRedirectLocation(
        Uri currentUri,
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
        out Uri? redirectUri,
        out string? rejectReason)
    {
        redirectUri = null;
        rejectReason = null;

        if (!TryGetHeaderValues(headers, "Location", out IReadOnlyList<string> values) || values.Count == 0)
        {
            return false;
        }

        string location = values[0];
        if (string.IsNullOrWhiteSpace(location))
        {
            return false;
        }

        string trimmed = location.Trim();
        if (!Uri.TryCreate(currentUri, trimmed, out Uri? candidate) || !candidate.IsAbsoluteUri)
        {
            rejectReason = "Location header could not be resolved to a valid absolute URI.";
            return true;
        }

        if (!string.Equals(candidate.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(candidate.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            rejectReason = $"Redirect scheme '{candidate.Scheme}' is not allowed (only http/https permitted).";
            return true;
        }

        if (string.IsNullOrWhiteSpace(candidate.IdnHost))
        {
            rejectReason = "Redirect URI has an empty host.";
            return true;
        }

        if (!string.IsNullOrEmpty(candidate.UserInfo))
        {
            rejectReason = "Redirect URI contains embedded UserInfo credentials.";
            return true;
        }

        redirectUri = candidate;
        return true;
    }

    private static Uri BuildSafeOriginUri(Uri absoluteUri)
    {
        string host = absoluteUri.HostNameType == UriHostNameType.IPv6
            ? $"[{absoluteUri.IdnHost}]"
            : absoluteUri.IdnHost;
        return new Uri($"{absoluteUri.Scheme.ToLowerInvariant()}://{host}:{absoluteUri.Port}", UriKind.Absolute);
    }

    private static bool SameOrigin(Uri left, Uri right) =>
        string.Equals(left.Scheme, right.Scheme, StringComparison.OrdinalIgnoreCase) &&
        string.Equals(left.IdnHost, right.IdnHost, StringComparison.OrdinalIgnoreCase) &&
        left.Port == right.Port;

    private static Dictionary<string, IReadOnlyList<string>> FilterRedirectHeaders(
        IReadOnlyDictionary<string, IReadOnlyList<string>> source,
        IReadOnlyCollection<string> preparedSignedHeaders,
        IReadOnlyCollection<string> specSignedHeaders)
    {
        HashSet<string>? explicitSigned = null;
        if (preparedSignedHeaders.Count > 0 || specSignedHeaders.Count > 0)
        {
            explicitSigned = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (string h in preparedSignedHeaders)
            {
                explicitSigned.Add(h);
            }

            foreach (string h in specSignedHeaders)
            {
                explicitSigned.Add(h);
            }
        }

        Dictionary<string, IReadOnlyList<string>> result = new(StringComparer.OrdinalIgnoreCase);
        foreach ((string key, IReadOnlyList<string> values) in source)
        {
            if (IsRedirectStrippedHeader(key) || (explicitSigned is not null && explicitSigned.Contains(key)))
            {
                continue;
            }

            result[key] = values;
        }

        return result;
    }

    private static bool IsRedirectStrippedHeader(string headerName) =>
        headerName.Equals("Host", StringComparison.OrdinalIgnoreCase) ||
        headerName.Equals("Authorization", StringComparison.OrdinalIgnoreCase) ||
        headerName.Equals("Proxy-Authorization", StringComparison.OrdinalIgnoreCase) ||
        headerName.Equals("Cookie", StringComparison.OrdinalIgnoreCase) ||
        headerName.Equals("X-Maguire-Api-Key", StringComparison.OrdinalIgnoreCase) ||
        headerName.StartsWith("X-Sign", StringComparison.OrdinalIgnoreCase) ||
        headerName.StartsWith("X-Auth", StringComparison.OrdinalIgnoreCase) ||
        headerName.StartsWith("X-Api-Key", StringComparison.OrdinalIgnoreCase);

    private TimeSpan? ParseRetryAfter(IReadOnlyDictionary<string, IReadOnlyList<string>> headers)
    {
        if (!TryGetHeaderValues(headers, "Retry-After", out IReadOnlyList<string> values) || values.Count == 0)
        {
            return null;
        }

        string raw = values[0].Trim();
        if (long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out long seconds) && seconds >= 0)
        {
            return TimeSpan.FromSeconds(Math.Min(seconds, MaxRetryAfterSeconds));
        }

        if (DateTimeOffset.TryParse(raw, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out DateTimeOffset date))
        {
            TimeSpan delta = date - _options.TimeProvider.GetUtcNow();
            if (delta <= TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            TimeSpan maxDelay = TimeSpan.FromSeconds(MaxRetryAfterSeconds);
            return delta > maxDelay ? maxDelay : delta;
        }

        return null;
    }

    private bool TryComputeRetryDelay(
        RequestSpec spec,
        int attemptNumber,
        int maxAttempts,
        DateTimeOffset sequenceStartUtc,
        TimeSpan? retryAfter,
        out TimeSpan delay)
    {
        delay = TimeSpan.Zero;

        if (spec.Idempotency != RequestIdempotency.SafeReplayable)
        {
            return false;
        }

        if (attemptNumber >= maxAttempts)
        {
            return false;
        }

        RetryPolicy policy = spec.RetryPolicy;
        double maxAllowedMs = MaxRetryAfterSeconds * 1000.0;
        if (policy.RespectRetryAfter && retryAfter.HasValue)
        {
            // Honor server Retry-After (already clamped to MaxRetryAfterSeconds) without shortening below server guidance.
            delay = retryAfter.Value;
        }
        else
        {
            double multiplier = Math.Max(1.0, policy.BackoffMultiplier);
            double factor = Math.Pow(multiplier, Math.Max(0, attemptNumber - 1));
            double baseMs = double.IsFinite(factor)
                ? policy.InitialDelay.TotalMilliseconds * factor
                : maxAllowedMs;
            double cappedMs = policy.MaxDelay > TimeSpan.Zero
                ? Math.Min(baseMs, policy.MaxDelay.TotalMilliseconds)
                : baseMs;
            cappedMs = double.IsFinite(cappedMs) ? Math.Clamp(cappedMs, 0.0, maxAllowedMs) : maxAllowedMs;
            double jitterMs = cappedMs > 0 ? Random.Shared.NextDouble() * Math.Min(25.0, cappedMs * 0.2) : 0.0;
            double totalMs = Math.Clamp(cappedMs + jitterMs, 0.0, maxAllowedMs);
            delay = TimeSpan.FromMilliseconds(totalMs);
        }

        if (_options.MaxRetrySleepDuration != Timeout.InfiniteTimeSpan &&
            _options.MaxRetrySleepDuration >= TimeSpan.Zero &&
            delay > _options.MaxRetrySleepDuration)
        {
            return false;
        }

        DateTimeOffset now = _options.TimeProvider.GetUtcNow();
        if (policy.MaxTotalDuration is TimeSpan maxDuration &&
            (now - sequenceStartUtc) + delay >= maxDuration)
        {
            return false;
        }

        if (spec.DeadlineUtc is DateTimeOffset deadline && now + delay >= deadline)
        {
            return false;
        }

        return true;
    }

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

    private sealed record BuiltRequest(RequestSpec Spec, PreparedRequest Prepared);

    private sealed class PostAdmissionRequestBuilder : IPostAdmissionRequestBuilder
    {
        private readonly RequestTarget _target;
        private readonly Dictionary<string, IReadOnlyList<string>> _headers = new(StringComparer.OrdinalIgnoreCase);
        private readonly ReadOnlyDictionary<string, IReadOnlyList<string>> _readOnlyHeaders;
        private readonly HashSet<string> _explicitHeaderNames = new(StringComparer.OrdinalIgnoreCase);
        private readonly HashSet<string> _signedHeaderNames = new(StringComparer.OrdinalIgnoreCase);
        private readonly ReadOnlySet<string> _readOnlySignedHeaderNames;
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
        private bool _isSigned;

        public PostAdmissionRequestBuilder(RequestTarget target)
        {
            _target = target;
            _readOnlyHeaders = new ReadOnlyDictionary<string, IReadOnlyList<string>>(_headers);
            _readOnlySignedHeaderNames = new ReadOnlySet<string>(_signedHeaderNames);
            _pathOrUri = target.TargetPathOrUri ?? "/";
            _sessionAffinityKey = target.SessionId;
        }

        public RequestTarget Target => _target;
        public string Method => _method;
        public string PathOrUri => _pathOrUri;
        public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers => _readOnlyHeaders;
        public RequestBodySpec Body => _body;
        public IReadOnlySet<string> ExplicitHeaderNames => _explicitHeaderNames;
        public bool IsSigned => _isSigned;
        public IReadOnlyCollection<string> SignedHeaderNames => _readOnlySignedHeaderNames;

        public IPostAdmissionRequestBuilder WithMethod(string method)
        {
            if (_isSigned)
            {
                throw new InvalidOperationException("Cannot change HTTP method after marking request signed.");
            }

            ArgumentException.ThrowIfNullOrWhiteSpace(method);
            for (int i = 0; i < method.Length; i++)
            {
                char c = method[i];
                if (!IsHttpTokenChar(c))
                {
                    throw new ArgumentException("Invalid HTTP method token.", nameof(method));
                }
            }

            _method = method.ToUpperInvariant();
            return this;
        }

        public IPostAdmissionRequestBuilder WithUri(string pathOrUri)
        {
            if (_isSigned)
            {
                throw new InvalidOperationException("Cannot change request URI after marking request signed.");
            }

            ArgumentException.ThrowIfNullOrWhiteSpace(pathOrUri);
            string trimmed = pathOrUri.Trim();
            if (trimmed.StartsWith("//", StringComparison.Ordinal) ||
                trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
                trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
                trimmed.StartsWith(@"\/", StringComparison.Ordinal))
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

        public IPostAdmissionRequestBuilder WithHeader(string name, string value)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(value);
            string trimmed = name.Trim();
            if (trimmed.IndexOfAny(['\r', '\n']) >= 0 || value.IndexOfAny(['\r', '\n']) >= 0)
            {
                throw new ArgumentException("HTTP header name and value must not contain CR or LF characters.");
            }

            if (_signedHeaderNames.Contains(trimmed))
            {
                throw new InvalidOperationException(
                    $"Cannot modify signed header '{trimmed}' after MarkSignedHeaders has been called.");
            }

            _headers[trimmed] = [value];
            _explicitHeaderNames.Add(trimmed);
            return this;
        }

        public IPostAdmissionRequestBuilder WithQuery(string name, string value)
        {
            if (_isSigned)
            {
                throw new InvalidOperationException("Cannot add query parameters after marking request signed.");
            }

            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(value);
            _queryParams.Add(new KeyValuePair<string, string>(name.Trim(), value));
            return this;
        }

        public IPostAdmissionRequestBuilder WithBody(RequestBodySpec body)
        {
            if (_isSigned)
            {
                throw new InvalidOperationException("Cannot modify request body after marking request signed.");
            }

            ArgumentNullException.ThrowIfNull(body);
            _body = body;
            return this;
        }

        public IPostAdmissionRequestBuilder WithResponseMode(ResponseMode mode)
        {
            _responseMode = mode;
            return this;
        }

        public IPostAdmissionRequestBuilder WithIdempotency(RequestIdempotency idempotency)
        {
            _idempotency = idempotency;
            return this;
        }

        public IPostAdmissionRequestBuilder WithTimeout(TimeSpan timeout)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(timeout, TimeSpan.Zero);
            _timeout = timeout;
            return this;
        }

        public IPostAdmissionRequestBuilder WithRetryPolicy(RetryPolicy retryPolicy)
        {
            ArgumentNullException.ThrowIfNull(retryPolicy);
            _retryPolicy = retryPolicy;
            return this;
        }

        public IPostAdmissionRequestBuilder WithDedupPolicy(DedupPolicy dedupPolicy)
        {
            ArgumentNullException.ThrowIfNull(dedupPolicy);
            _dedupPolicy = dedupPolicy;
            return this;
        }

        public IPostAdmissionRequestBuilder WithSessionAffinity(string? sessionAffinityKey)
        {
            _sessionAffinityKey = string.IsNullOrWhiteSpace(sessionAffinityKey) ? null : sessionAffinityKey.Trim();
            return this;
        }

        public IPostAdmissionRequestBuilder MarkSignedHeaders(params string[] headerNames)
        {
            ArgumentNullException.ThrowIfNull(headerNames);
            if (headerNames.Length == 0)
            {
                throw new ArgumentException("At least one signed header name must be specified.", nameof(headerNames));
            }

            for (int i = 0; i < headerNames.Length; i++)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(headerNames[i], nameof(headerNames));
                _signedHeaderNames.Add(headerNames[i].Trim());
            }

            _isSigned = true;
            return this;
        }

        public RequestSpec BuildSpec()
        {
            Uri finalUri = BuildFinalUri();
            if (!_target.MatchesOrigin(finalUri))
            {
                throw new UnauthorizedAccessException(
                    $"URI '{SanitizeUriForError(finalUri)}' violates pre-admitted RequestTarget origin '{FormatOriginForError(_target.AllowedOrigin)}'.");
            }

            IReadOnlyCollection<string> signedSnapshot = _signedHeaderNames.Count == 0
                ? Array.Empty<string>()
                : Array.AsReadOnly(_signedHeaderNames.ToArray());

            return new RequestSpec(
                _method,
                finalUri,
                _target,
                _headers,
                _body,
                _responseMode,
                _idempotency,
                _timeout,
                _retryPolicy,
                _dedupPolicy,
                sessionAffinityKey: _sessionAffinityKey)
            {
                IsSigned = _isSigned,
                SignedHeaderNames = signedSnapshot,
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

        private static bool IsHttpTokenChar(char c) =>
            (c is >= 'A' and <= 'Z') ||
            (c is >= 'a' and <= 'z') ||
            (c is >= '0' and <= '9') ||
            c is '!' or '#' or '$' or '%' or '&' or '\'' or '*' or '+' or '-' or '.' or '^' or '_' or '`' or '|' or '~';
    }

    private readonly record struct StreamCompletionInfo(ExecutionOutcomeKind Kind, string? ErrorCategory);

    private sealed class TrackedPermitStream : Stream
    {
        private readonly Stream _inner;
        private IResourcePermit? _permit;
        private readonly Action<StreamCompletionInfo> _onCompleted;
        private readonly Lock _outcomeGate = new();
        private StreamCompletionInfo? _recordedFailure;
        private int _completed;
        private int _disposed;

        public TrackedPermitStream(
            Stream inner,
            IResourcePermit? permit,
            Action<StreamCompletionInfo> onCompleted)
        {
            _inner = inner;
            _permit = permit;
            _onCompleted = onCompleted;
        }

        public override bool CanRead => _inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position
        {
            get => _inner.Position;
            set => throw new NotSupportedException();
        }

        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override int Read(byte[] buffer, int offset, int count)
        {
            try
            {
                int read = _inner.Read(buffer, offset, count);
                if (read == 0)
                {
                    ReleasePermitAndCompleteOnce(ExecutionOutcomeKind.Succeeded, null);
                }

                return read;
            }
            catch (OperationCanceledException)
            {
                // Keep both _permit and _activeStreamingByAttempt held until Dispose/DisposeAsync closes _inner,
                // so callers catching read errors never observe a false-released permit (Codex P1-02).
                RecordFailureOnce(ExecutionOutcomeKind.Cancelled, nameof(OperationCanceledException));
                throw;
            }
            catch (Exception ex)
            {
                RecordFailureOnce(ExecutionOutcomeKind.Failed, ex.GetType().Name);
                throw;
            }
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            try
            {
                int read = await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
                if (read == 0)
                {
                    await ReleasePermitAndCompleteOnceAsync(ExecutionOutcomeKind.Succeeded, null).ConfigureAwait(false);
                }

                return read;
            }
            catch (OperationCanceledException)
            {
                RecordFailureOnce(ExecutionOutcomeKind.Cancelled, nameof(OperationCanceledException));
                throw;
            }
            catch (Exception ex)
            {
                RecordFailureOnce(ExecutionOutcomeKind.Failed, ex.GetType().Name);
                throw;
            }
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    _inner.Dispose();
                }
                finally
                {
                    StreamCompletionInfo outcome = GetRecordedFailureOr(ExecutionOutcomeKind.Cancelled, "DisposedBeforeEof");
                    ReleasePermitAndCompleteOnce(outcome.Kind, outcome.ErrorCategory);
                }
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    await _inner.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    StreamCompletionInfo outcome = GetRecordedFailureOr(ExecutionOutcomeKind.Cancelled, "DisposedBeforeEof");
                    await ReleasePermitAndCompleteOnceAsync(outcome.Kind, outcome.ErrorCategory).ConfigureAwait(false);
                }
            }

            await base.DisposeAsync().ConfigureAwait(false);
        }

        private void RecordFailureOnce(ExecutionOutcomeKind kind, string errorCategory)
        {
            using (_outcomeGate.EnterScope())
            {
                _recordedFailure ??= new StreamCompletionInfo(kind, errorCategory);
            }
        }

        private StreamCompletionInfo GetRecordedFailureOr(ExecutionOutcomeKind fallbackKind, string fallbackCategory)
        {
            using (_outcomeGate.EnterScope())
            {
                return _recordedFailure ?? new StreamCompletionInfo(fallbackKind, fallbackCategory);
            }
        }

        private void ReleasePermitAndCompleteOnce(ExecutionOutcomeKind kind, string? errorCategory)
        {
            IResourcePermit? permit = Interlocked.Exchange(ref _permit, null);
            try
            {
                permit?.Dispose();
            }
            finally
            {
                CompleteOnce(kind, errorCategory);
            }
        }

        private async ValueTask ReleasePermitAndCompleteOnceAsync(ExecutionOutcomeKind kind, string? errorCategory)
        {
            IResourcePermit? permit = Interlocked.Exchange(ref _permit, null);
            try
            {
                if (permit is not null)
                {
                    await permit.DisposeAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                CompleteOnce(kind, errorCategory);
            }
        }

        private void CompleteOnce(ExecutionOutcomeKind kind, string? errorCategory)
        {
            if (Interlocked.Exchange(ref _completed, 1) == 0)
            {
                _onCompleted(new StreamCompletionInfo(kind, errorCategory));
            }
        }
    }
}

/// <summary>
/// Async-flow-scoped accumulator capturing <see cref="RequestExecutor"/> transport timings, HTTP status codes,
/// and response bytes inside an active <see cref="ExecutionEngine"/> Task attempt (Schema V12).
/// </summary>
internal sealed class AttemptTelemetryScope : IDisposable
{
    private static readonly AsyncLocal<AttemptTelemetryScope?> ActiveScope = new();

    private readonly AttemptTelemetryScope? _previous;
    private readonly Lock _gate = new();
    private double _quotaWaitMs;
    private bool _hasQuotaWait;
    private double _httpMs;
    private bool _hasHttp;
    private double _playwrightMs;
    private bool _hasPlaywright;
    private double _downloadMs;
    private bool _hasDownload;
    private double _parseMs;
    private bool _hasParse;
    private double _commitMs;
    private bool _hasCommit;
    private int? _httpStatusCode;
    private long _responseBytes;
    private bool _hasResponseBytes;
    private long? _primaryExchangeId;
    private bool _disposed;

    private AttemptTelemetryScope()
    {
        _previous = ActiveScope.Value;
        ActiveScope.Value = this;
    }

    public static AttemptTelemetryScope? Current => ActiveScope.Value;

    public static AttemptTelemetryScope Begin() => new();

    public void RecordQuotaWait(double waitMs)
    {
        if (waitMs < 0)
        {
            waitMs = 0;
        }

        using (_gate.EnterScope())
        {
            _quotaWaitMs += waitMs;
            _hasQuotaWait = true;
        }
    }

    public void RecordTransport(
        string? transportId,
        double admissionWaitMs,
        double transportElapsedMs,
        int? httpStatusCode,
        long? responseBytes)
    {
        double clampedWait = Math.Max(0.0, admissionWaitMs);
        double clampedElapsed = Math.Max(0.0, transportElapsedMs);

        using (_gate.EnterScope())
        {
            _quotaWaitMs += clampedWait;
            _hasQuotaWait = true;

            if (string.Equals(transportId, "playwright", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(transportId, "browser", StringComparison.OrdinalIgnoreCase))
            {
                _playwrightMs += clampedElapsed;
                _hasPlaywright = true;
            }
            else if (string.Equals(transportId, "downloader", StringComparison.OrdinalIgnoreCase))
            {
                _downloadMs += clampedElapsed;
                _hasDownload = true;
            }
            else
            {
                _httpMs += clampedElapsed;
                _hasHttp = true;
            }

            if (httpStatusCode.HasValue)
            {
                _httpStatusCode = httpStatusCode.Value;
            }

            if (responseBytes.HasValue && responseBytes.Value >= 0)
            {
                _responseBytes += responseBytes.Value;
                _hasResponseBytes = true;
            }
        }
    }

    public void RecordDownload(double elapsedMs, long? sizeBytes)
    {
        using (_gate.EnterScope())
        {
            if (!_hasDownload)
            {
                _downloadMs = Math.Max(0.0, elapsedMs);
                _hasDownload = true;
            }

            if (!_hasResponseBytes && sizeBytes.HasValue && sizeBytes.Value >= 0)
            {
                _responseBytes = sizeBytes.Value;
                _hasResponseBytes = true;
            }
        }
    }

    public void RecordParse(double parseMs)
    {
        using (_gate.EnterScope())
        {
            _parseMs += Math.Max(0.0, parseMs);
            _hasParse = true;
        }
    }

    public void RecordCommit(double commitMs)
    {
        using (_gate.EnterScope())
        {
            _commitMs = Math.Max(0.0, commitMs);
            _hasCommit = true;
        }
    }

    public void SetPrimaryExchangeId(long? exchangeId)
    {
        if (!exchangeId.HasValue)
        {
            return;
        }

        using (_gate.EnterScope())
        {
            _primaryExchangeId = exchangeId.Value;
        }
    }

    public double TotalRecordedTransportMs
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _quotaWaitMs + _httpMs + _playwrightMs + _downloadMs;
            }
        }
    }

    public AttemptPhaseTimings Snapshot(double? queueWaitMs = null)
    {
        using (_gate.EnterScope())
        {
            return new AttemptPhaseTimings(
                QueueWaitMs: queueWaitMs,
                QuotaWaitMs: _hasQuotaWait ? _quotaWaitMs : null,
                HttpMs: _hasHttp ? _httpMs : null,
                PlaywrightMs: _hasPlaywright ? _playwrightMs : null,
                DownloadMs: _hasDownload ? _downloadMs : null,
                ParseMs: _hasParse ? _parseMs : null,
                CommitMs: _hasCommit ? _commitMs : null,
                HttpStatusCode: _httpStatusCode,
                ResponseBytes: _hasResponseBytes ? _responseBytes : null,
                PrimaryExchangeId: _primaryExchangeId);
        }
    }

    public void Dispose()
    {
        if (!_disposed)
        {
            _disposed = true;
            ActiveScope.Value = _previous;
        }
    }
}
