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
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps and retry delays.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Fixed 7-step physical request execution engine (<c>02-DOWNLOADER.md</c> §3, <c>04-MIDDLEWARE-DECISION.md</c>).
/// Enforces admission before post-admission signing, origin re-verification, isolated session cookies,
/// per-hop redirect metering &amp; header stripping, body-tied permit release, and safe idempotent retries.
/// </summary>
public sealed class RequestExecutor : IRequestExecutor
{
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
                TransportResponse? transportResponse = null;

                while (true)
                {
                    int primaryPermitConsumed = 0;
                    IResourcePermit? transferablePermit = currentPermit;
                    PolicyRevision capturedRevision = currentPermit.PolicyRevision;
                    TransportContext transportCtx = new(
                        currentTarget,
                        context.WorkerIdentity,
                        session?.SessionId,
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
                    catch (OperationCanceledException)
                    {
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
                        if (CanRetry(effectiveSpec, attemptNumber, maxAttempts, sequenceStartUtc, retryAfter: null))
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
                            await DelayForRetryAsync(effectiveSpec.RetryPolicy, attemptNumber, retryAfter: null, effectiveCt)
                                .ConfigureAwait(false);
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
                        // Step 5: Apply Set-Cookie headers to isolated session.
                        if (session is not null &&
                            TryGetHeaderValues(transportResponse.Metadata.Headers, "Set-Cookie", out IReadOnlyList<string>? setCookies) &&
                            setCookies.Count > 0)
                        {
                            await session.ApplySetCookieHeadersAsync(setCookies, effectiveCt).ConfigureAwait(false);
                        }

                        // Check redirect (301/302/303/307/308).
                        if (_options.FollowRedirects &&
                            IsRedirectStatus(transportResponse.Metadata.StatusCode) &&
                            TryResolveRedirectUri(
                                currentPrepared.ResolvedUri,
                                transportResponse.Metadata.Headers,
                                out Uri? redirectUri))
                        {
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
                            string nextMethod = (statusCode == 303 || ((statusCode is 301 or 302) && currentPrepared.Spec.Method is not ("GET" or "HEAD")))
                                ? "GET"
                                : currentPrepared.Spec.Method;
                            RequestBodySpec nextBody = nextMethod is "GET" or "HEAD"
                                ? RequestBodySpec.Empty
                                : currentPrepared.Body;

                            RequestTarget hopTarget = new(
                                currentTarget.SourceId,
                                new Uri(redirectUri!.GetLeftPart(UriPartial.Authority), UriKind.Absolute),
                                currentTarget.AuthorizationScope,
                                currentTarget.SessionId,
                                currentTarget.TransportId,
                                redirectUri.PathAndQuery);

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

                            Dictionary<string, IReadOnlyList<string>> hopHeaders = FilterRedirectHeaders(
                                currentPrepared.EffectiveHeaders,
                                sameOrigin);
                            if (sameOrigin && session is not null && !session.IsInvalidated && session.Cookies.Count > 0)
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
                                currentPrepared.Spec.SessionAffinityKey,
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
                            if (CanRetry(effectiveSpec, attemptNumber, maxAttempts, sequenceStartUtc, retryAfter))
                            {
                                int status = transportResponse.Metadata.StatusCode;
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
                                await DelayForRetryAsync(effectiveSpec.RetryPolicy, attemptNumber, retryAfter, effectiveCt)
                                    .ConfigureAwait(false);
                                break;
                            }
                        }

                        // Step 6: Bind remaining permit (if not already transferred to transport) and observer completion to ResponseBody lifecycle!
                        IResourcePermit? remainingPermit = Interlocked.Exchange(ref transferablePermit, null);
                        TransportResponse finalized = FinalizeOwnedResponse(
                            transportResponse,
                            remainingPermit,
                            capturedRevision,
                            context,
                            attemptKey,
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
                $"Resolved URI '{resolvedUri}' violates pre-admitted RequestTarget origin '{target.AllowedOrigin}'.");
        }

        Dictionary<string, IReadOnlyList<string>> mergedHeaders = new(spec.Headers, StringComparer.OrdinalIgnoreCase);
        if (session is not null && !session.IsInvalidated)
        {
            foreach ((string name, string value) in session.Headers)
            {
                if (!explicitHeaders.Contains(name) && !mergedHeaders.ContainsKey(name))
                {
                    mergedHeaders[name] = [value];
                }
            }

            if (session.Cookies.Count > 0 &&
                !explicitHeaders.Contains("Cookie") &&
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
            _options.TimeProvider.GetUtcNow());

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
        IResourcePermit? permit,
        PolicyRevision policyRevision,
        RequestExecutionContext context,
        (long TaskId, long Epoch) attemptKey,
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

        TransportMetadata updatedMetadata = response.Metadata with { Timings = updatedTimings };

        if (response.Body.Kind == ResponseBodyKind.Empty)
        {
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

            ResponseBody wrappedBody;
            if (permit is null)
            {
                long reservedBytes = response.Body.ReservedBytes;
                ReadOnlyMemory<byte> slice = response.Body.TransferBuffered(out IMemoryOwner<byte>? owner);
                wrappedBody = owner is not null
                    ? ResponseBody.FromMemoryOwner(owner, slice.Length, reservedBytes: reservedBytes)
                    : ResponseBody.FromMemory(slice, reservedBytes: reservedBytes);
            }
            else
            {
                long reservedBytes = response.Body.ReservedBytes;
                ReadOnlyMemory<byte> slice = response.Body.TransferBuffered(out IMemoryOwner<byte>? owner);
                wrappedBody = owner is not null
                    ? ResponseBody.FromMemoryOwner(owner, slice.Length, _ => permit.Dispose(), reservedBytes)
                    : ResponseBody.FromMemory(slice, _ => permit.Dispose(), reservedBytes);
            }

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
            using (_streamingGate.EnterScope())
            {
                _activeStreamingByAttempt[attemptKey] = _activeStreamingByAttempt.GetValueOrDefault(attemptKey) + 1;
            }

            TrackedPermitStream trackedStream = new(
                innerStream,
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

            ResponseBody wrappedStreamBody = ResponseBody.FromStream(trackedStream, response.Body.KnownLength);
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

    private static bool TryResolveRedirectUri(
        Uri currentUri,
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
        out Uri? redirectUri)
    {
        redirectUri = null;
        if (!headers.TryGetValue("Location", out IReadOnlyList<string>? values) || values.Count == 0)
        {
            return false;
        }

        string location = values[0];
        if (string.IsNullOrWhiteSpace(location))
        {
            return false;
        }

        return Uri.TryCreate(currentUri, location.Trim(), out redirectUri) && redirectUri.IsAbsoluteUri;
    }

    private static bool SameOrigin(Uri left, Uri right) =>
        string.Equals(left.Scheme, right.Scheme, StringComparison.OrdinalIgnoreCase) &&
        string.Equals(left.Host, right.Host, StringComparison.OrdinalIgnoreCase) &&
        left.Port == right.Port;

    private static Dictionary<string, IReadOnlyList<string>> FilterRedirectHeaders(
        IReadOnlyDictionary<string, IReadOnlyList<string>> source,
        bool sameOrigin)
    {
        Dictionary<string, IReadOnlyList<string>> result = new(StringComparer.OrdinalIgnoreCase);
        foreach ((string key, IReadOnlyList<string> values) in source)
        {
            if (!sameOrigin && IsCrossOriginSensitiveHeader(key))
            {
                continue;
            }

            result[key] = values;
        }

        return result;
    }

    private static bool IsCrossOriginSensitiveHeader(string headerName) =>
        headerName.Equals("Authorization", StringComparison.OrdinalIgnoreCase) ||
        headerName.Equals("Proxy-Authorization", StringComparison.OrdinalIgnoreCase) ||
        headerName.Equals("Cookie", StringComparison.OrdinalIgnoreCase) ||
        headerName.StartsWith("X-Sign", StringComparison.OrdinalIgnoreCase) ||
        headerName.StartsWith("X-Auth", StringComparison.OrdinalIgnoreCase) ||
        headerName.StartsWith("X-Api-Key", StringComparison.OrdinalIgnoreCase);

    private TimeSpan? ParseRetryAfter(IReadOnlyDictionary<string, IReadOnlyList<string>> headers)
    {
        if (!headers.TryGetValue("Retry-After", out IReadOnlyList<string>? values) || values.Count == 0)
        {
            return null;
        }

        string raw = values[0].Trim();
        if (int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out int seconds) && seconds >= 0)
        {
            return TimeSpan.FromSeconds(seconds);
        }

        if (DateTimeOffset.TryParse(raw, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out DateTimeOffset date))
        {
            TimeSpan delta = date - _options.TimeProvider.GetUtcNow();
            return delta > TimeSpan.Zero ? delta : TimeSpan.Zero;
        }

        return null;
    }

    private bool CanRetry(
        RequestSpec spec,
        int attemptNumber,
        int maxAttempts,
        DateTimeOffset sequenceStartUtc,
        TimeSpan? retryAfter)
    {
        if (spec.Idempotency != RequestIdempotency.SafeReplayable)
        {
            return false;
        }

        if (attemptNumber >= maxAttempts)
        {
            return false;
        }

        DateTimeOffset now = _options.TimeProvider.GetUtcNow();
        if (spec.RetryPolicy.MaxTotalDuration is TimeSpan maxDuration &&
            now - sequenceStartUtc >= maxDuration)
        {
            return false;
        }

        if (spec.DeadlineUtc is DateTimeOffset deadline && now >= deadline)
        {
            return false;
        }

        return true;
    }

    private async Task DelayForRetryAsync(
        RetryPolicy policy,
        int attemptNumber,
        TimeSpan? retryAfter,
        CancellationToken ct)
    {
        TimeSpan delay;
        if (policy.RespectRetryAfter && retryAfter.HasValue)
        {
            delay = retryAfter.Value;
        }
        else
        {
            double multiplier = Math.Max(1.0, policy.BackoffMultiplier);
            double factor = Math.Pow(multiplier, Math.Max(0, attemptNumber - 1));
            double baseMs = policy.InitialDelay.TotalMilliseconds * factor;
            double cappedMs = policy.MaxDelay > TimeSpan.Zero
                ? Math.Min(baseMs, policy.MaxDelay.TotalMilliseconds)
                : baseMs;
            double jitterMs = cappedMs > 0 ? Random.Shared.NextDouble() * Math.Min(25.0, cappedMs * 0.2) : 0;
            delay = TimeSpan.FromMilliseconds(cappedMs + jitterMs);
        }

        if (delay > TimeSpan.Zero)
        {
            await Task.Delay(delay, _options.TimeProvider, ct).ConfigureAwait(false);
        }
    }

    private sealed record BuiltRequest(RequestSpec Spec, PreparedRequest Prepared);

    private sealed class PostAdmissionRequestBuilder : IPostAdmissionRequestBuilder
    {
        private readonly RequestTarget _target;
        private readonly Dictionary<string, IReadOnlyList<string>> _headers = new(StringComparer.OrdinalIgnoreCase);
        private readonly HashSet<string> _explicitHeaderNames = new(StringComparer.OrdinalIgnoreCase);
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

        public PostAdmissionRequestBuilder(RequestTarget target)
        {
            _target = target;
            _pathOrUri = target.TargetPathOrUri ?? "/";
            _sessionAffinityKey = target.SessionId;
        }

        public RequestTarget Target => _target;
        public string Method => _method;
        public string PathOrUri => _pathOrUri;
        public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers => _headers;
        public RequestBodySpec Body => _body;
        public IReadOnlySet<string> ExplicitHeaderNames => _explicitHeaderNames;

        public IPostAdmissionRequestBuilder WithMethod(string method)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(method);
            _method = method.Trim().ToUpperInvariant();
            return this;
        }

        public IPostAdmissionRequestBuilder WithUri(string pathOrUri)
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

        public IPostAdmissionRequestBuilder WithHeader(string name, string value)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(value);
            string trimmed = name.Trim();
            _headers[trimmed] = [value];
            _explicitHeaderNames.Add(trimmed);
            return this;
        }

        public IPostAdmissionRequestBuilder WithQuery(string name, string value)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(value);
            _queryParams.Add(new KeyValuePair<string, string>(name.Trim(), value));
            return this;
        }

        public IPostAdmissionRequestBuilder WithBody(RequestBodySpec body)
        {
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

        public RequestSpec BuildSpec()
        {
            Uri finalUri = BuildFinalUri();
            if (!_target.MatchesOrigin(finalUri))
            {
                throw new UnauthorizedAccessException(
                    $"URI '{finalUri}' violates pre-admitted RequestTarget origin '{_target.AllowedOrigin}'.");
            }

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
                sessionAffinityKey: _sessionAffinityKey);
        }

        private Uri BuildFinalUri()
        {
            if (_queryParams.Count == 0)
            {
                return new Uri(_pathOrUri, UriKind.RelativeOrAbsolute);
            }

            StringBuilder sb = new(_pathOrUri);
            char separator = _pathOrUri.Contains('?', StringComparison.Ordinal) ? '&' : '?';
            foreach ((string key, string value) in _queryParams)
            {
                sb.Append(separator);
                sb.Append(Uri.EscapeDataString(key));
                sb.Append('=');
                sb.Append(Uri.EscapeDataString(value));
                separator = '&';
            }

            return new Uri(sb.ToString(), UriKind.RelativeOrAbsolute);
        }
    }

    private readonly record struct StreamCompletionInfo(ExecutionOutcomeKind Kind, string? ErrorCategory);

    private sealed class TrackedPermitStream : Stream
    {
        private readonly Stream _inner;
        private readonly IResourcePermit? _permit;
        private readonly Action<StreamCompletionInfo> _onCompleted;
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
                    _permit?.Dispose();
                    CompleteOnce(ExecutionOutcomeKind.Succeeded, null);
                }

                return read;
            }
            catch (OperationCanceledException)
            {
                CompleteOnce(ExecutionOutcomeKind.Cancelled, nameof(OperationCanceledException));
                throw;
            }
            catch (Exception ex)
            {
                CompleteOnce(ExecutionOutcomeKind.Failed, ex.GetType().Name);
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
                    _permit?.Dispose();
                    CompleteOnce(ExecutionOutcomeKind.Succeeded, null);
                }

                return read;
            }
            catch (OperationCanceledException)
            {
                CompleteOnce(ExecutionOutcomeKind.Cancelled, nameof(OperationCanceledException));
                throw;
            }
            catch (Exception ex)
            {
                CompleteOnce(ExecutionOutcomeKind.Failed, ex.GetType().Name);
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
                    _permit?.Dispose();
                    CompleteOnce(ExecutionOutcomeKind.Cancelled, "DisposedBeforeEof");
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
                    if (_permit is not null)
                    {
                        await _permit.DisposeAsync().ConfigureAwait(false);
                    }

                    CompleteOnce(ExecutionOutcomeKind.Cancelled, "DisposedBeforeEof");
                }
            }

            await base.DisposeAsync().ConfigureAwait(false);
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
