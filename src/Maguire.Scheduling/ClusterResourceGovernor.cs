using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Threading.Channels;
using System.Threading.RateLimiting;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Configuration options for <see cref="ClusterResourceGovernor"/>.
/// </summary>
public sealed class ClusterResourceGovernorOptions
{
    /// <summary>
    /// Gets or sets the small-batch credit grant size requested from <see cref="IQuotaGrantAuthority"/>
    /// (defaults to 1 so concurrency slots are never hoarded across peers unless explicitly opted in).
    /// </summary>
    public int GrantBatchSize { get; init; } = 1;

    /// <summary>
    /// Gets or sets the lease TTL for worker-held batch grants (defaults to 30 seconds).
    /// </summary>
    public TimeSpan GrantTtl { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the worker concurrency, pipeline stage slot, byte budget, and auto-throttle configuration.
    /// </summary>
    public MaguireConcurrencyOptions ConcurrencyOptions { get; init; } = new();

    /// <summary>
    /// Gets or sets the <see cref="System.TimeProvider"/> used for grant expiry checks.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Gets or sets an optional <see cref="IBrowserSessionTracker"/> exposed in read-only resource snapshots (<c>F03</c>).
    /// </summary>
    public IBrowserSessionTracker? BrowserSessionTracker { get; init; }

    /// <summary>
    /// Gets or sets an optional <see cref="AutoThrottleController"/> clamping per-source concurrency strictly inside hard caps.
    /// When omitted and <c>ConcurrencyOptions.AutoThrottle.Enabled</c> is true, an internal controller is instantiated automatically.
    /// </summary>
    public AutoThrottleController? AutoThrottle { get; init; }
}

/// <summary>
/// Cluster-aware <see cref="IResourceGovernor"/> coordinating worker-local small-batch credit caching
/// against an authoritative <see cref="IQuotaGrantAuthority"/>, independent local stage limiters
/// (<see cref="ConcurrencyLimiter"/>), and atomic worker buffered byte budgets (<c>TECHNICAL-SPEC.md</c> §12.3.4,
/// <c>08-CONCURRENCY-OPTIONS.md</c>, <c>A01</c>, <c>A05</c>, <c>A08</c>).
/// </summary>
public sealed class ClusterResourceGovernor : IResourceGovernor, IResourceGovernorSnapshotProvider, IAsyncDisposable, IDisposable
{
    private readonly WorkerIdentity _worker;
    private readonly IQuotaGrantAuthority _authority;
    private readonly ClusterResourceGovernorOptions _options;
    private readonly Lock _cacheLock = new();
    private readonly Dictionary<(string ScopesKey, bool ConsumeRate), List<LocalGrantBucket>> _cachedBuckets = new();
    private readonly Dictionary<string, LocalGrantBucket> _pendingSettlementBuckets = new(StringComparer.Ordinal);
    private readonly Lock _acquireGateLock = new();
    private readonly Dictionary<(string ScopesKey, bool ConsumeRate), RefCountedAcquireGate> _acquireGates = new();
    private readonly Dictionary<ResourceScopeKey, long> _knownRevisions = new();
    private readonly Dictionary<ResourceScopeKey, long> _scopeMaxBufferedBytes = new();
    private readonly Dictionary<ResourceScopeKey, long> _scopeBufferedBytes = new();
    private readonly Dictionary<string, int> _localSourceInFlight = new(StringComparer.Ordinal);
    private readonly AutoThrottleController? _autoThrottle;
    private readonly Dictionary<ResourceStageKind, ConcurrencyLimiter> _stageLimiters;
    private readonly Dictionary<ResourceStageKind, int> _stageLimits;
    private readonly int[] _stageInUse = new int[6];
    private readonly WaiterCounter[] _stageWaiters =
    [
        new(),
        new(),
        new(),
        new(),
        new(),
        new(),
    ];
    private readonly WaiterCounter _httpWaiters = new();
    private readonly WaiterCounter _byteWaiters = new();
    private readonly ConcurrentDictionary<ResourceScopeKey, WaiterCounter> _scopeWaiters = new();
    private readonly Channel<SettlementCommand> _settlementChannel;
    private readonly Task _settlementLoopTask;
    private static readonly TimeSpan _minRateRetryDelay = TimeSpan.FromMilliseconds(5);
    private static readonly TimeSpan _maxRateRetryDelay = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan _defaultRateRetryDelay = TimeSpan.FromMilliseconds(50);
    private const int MaxRateCooldownEntries = 256;
    private readonly Lock _signalLock = new();
    private readonly Dictionary<(string ScopesKey, bool ConsumeRate), long> _rateRetryNotBeforeTicks = new();
    private long _policyGeneration;
    private TaskCompletionSource _stateChanged = CreateSignal();
    private TaskCompletionSource _concurrencyChanged = CreateSignal();
    private TaskCompletionSource _policyChanged = CreateSignal();
    private long _workerBufferedBytes;
    private long _activeHttpPermits;
    private long _nextPermitId;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="ClusterResourceGovernor"/> for <paramref name="worker"/>.
    /// </summary>
    public ClusterResourceGovernor(
        WorkerIdentity worker,
        IQuotaGrantAuthority authority,
        ClusterResourceGovernorOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(authority);
        _worker = worker;
        _authority = authority;
        _options = options ?? new ClusterResourceGovernorOptions();

        if (_options.GrantBatchSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "GrantBatchSize must be positive.");
        }

        if (_options.GrantTtl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "GrantTtl must be positive.");
        }

        if (_options.ConcurrencyOptions.Resource.MaxBufferedBytesPerWorker < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxBufferedBytesPerWorker cannot be negative.");
        }

        PipelineSlotOptions pipeline = _options.ConcurrencyOptions.Pipeline;
        _stageLimits = new Dictionary<ResourceStageKind, int>
        {
            [ResourceStageKind.CpuParse] = Math.Max(1, pipeline.ParseSlots),
            [ResourceStageKind.Storage] = Math.Max(1, pipeline.StorageSlots),
            [ResourceStageKind.FileTransfer] = Math.Max(1, pipeline.FileSlots),
            [ResourceStageKind.Browser] = Math.Max(1, pipeline.BrowserSlots),
            [ResourceStageKind.JsSandbox] = Math.Max(1, pipeline.JsSandboxSlots),
        };
        _stageLimiters = new Dictionary<ResourceStageKind, ConcurrencyLimiter>
        {
            [ResourceStageKind.CpuParse] = CreateStageLimiter(_stageLimits[ResourceStageKind.CpuParse]),
            [ResourceStageKind.Storage] = CreateStageLimiter(_stageLimits[ResourceStageKind.Storage]),
            [ResourceStageKind.FileTransfer] = CreateStageLimiter(_stageLimits[ResourceStageKind.FileTransfer]),
            [ResourceStageKind.Browser] = CreateStageLimiter(_stageLimits[ResourceStageKind.Browser]),
            [ResourceStageKind.JsSandbox] = CreateStageLimiter(_stageLimits[ResourceStageKind.JsSandbox]),
        };

        _settlementChannel = Channel.CreateBounded<SettlementCommand>(new BoundedChannelOptions(4096)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleWriter = false,
            SingleReader = true,
        });
        _settlementLoopTask = Task.Run(RunSettlementLoopAsync);
        _autoThrottle = _options.AutoThrottle
            ?? (_options.ConcurrencyOptions.AutoThrottle.Enabled
                ? new AutoThrottleController(_options.ConcurrencyOptions.AutoThrottle, _options.TimeProvider)
                : null);

        if (_authority is IQuotaPolicyChangeNotifier notifier)
        {
            notifier.PolicyUpdated += OnAuthorityPolicyUpdated;
        }
    }

    /// <summary>
    /// Gets the active adaptive <see cref="AutoThrottleController"/> if enabled.
    /// </summary>
    public AutoThrottleController? AutoThrottle => _autoThrottle;

    /// <summary>
    /// Gets the number of currently active single-flight acquire gates (bounded &amp; ref-counted, zero P18 leak).
    /// </summary>
    public int TrackedAcquireGateCount
    {
        get
        {
            using (_acquireGateLock.EnterScope())
            {
                return _acquireGates.Count;
            }
        }
    }

    /// <summary>
    /// Records an adaptive latency/throttle observation for <paramref name="scopeKey"/> strictly within <paramref name="hardQuotaCeiling"/>.
    /// </summary>
    public void RecordThrottleFeedback(
        string scopeKey,
        TimeSpan observedLatency,
        bool isTransientThrottleOrError,
        int hardQuotaCeiling)
    {
        if (_autoThrottle is null)
        {
            return;
        }

        _autoThrottle.RecordSample(scopeKey, observedLatency, isTransientThrottleOrError, hardQuotaCeiling);
        NotifyWaiters();
    }

    /// <summary>
    /// Gets the current buffered response bytes reserved on this worker.
    /// </summary>
    public long CurrentWorkerBufferedBytes => Volatile.Read(ref _workerBufferedBytes);

    /// <summary>
    /// Gets the number of unused batch credits currently cached locally on this worker.
    /// </summary>
    public int CachedUnusedCreditCount
    {
        get
        {
            using (_cacheLock.EnterScope())
            {
                int total = 0;
                foreach (List<LocalGrantBucket> list in _cachedBuckets.Values)
                {
                    foreach (LocalGrantBucket bucket in list)
                    {
                        total += bucket.RemainingUnused;
                    }
                }

                return total;
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireHttpPermitAsync(
        HttpAdmissionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(request.EstimatedResponseBytes);

        List<ResourceScopeKey> scopes = BuildCanonicalHttpScopes(request);
        string scopesKey = FormatScopesKey(scopes);
        string? throttleSourceKey = _autoThrottle is not null && _autoThrottle.Options.Enabled
            ? request.Target.SourceId
            : null;
        ResourceScopeKey byteScope = new(ResourceScopeKind.Worker, request.Worker.WorkerId.Value);
        ResourceWaitReason firstWaitReason = ResourceWaitReason.None;
        bool enteredHttpWait = false;
        long httpWaitStartTicks = 0;
        KnownWaitCondition lastHttpWaitCondition = KnownWaitCondition.None;
        int concurrencyBackoffMs = 0;

        try
        {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            if (throttleSourceKey is not null && !TryReserveAutoThrottleSlot(throttleSourceKey))
            {
                if (firstWaitReason == ResourceWaitReason.None)
                {
                    firstWaitReason = ResourceWaitReason.SourceLimit;
                }

                if (!enteredHttpWait)
                {
                    enteredHttpWait = true;
                    httpWaitStartTicks = _httpWaiters.BeginWait(KnownWaitCondition.QuotaConcurrency);
                }

                lastHttpWaitCondition = KnownWaitCondition.QuotaConcurrency;
                await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
                continue;
            }

            bool throttleHeld = throttleSourceKey is not null;
            try
            {
            if (!TryReserveBytesCore(byteScope, scopes, request.EstimatedResponseBytes))
            {
                if (firstWaitReason == ResourceWaitReason.None)
                {
                    firstWaitReason = ResourceWaitReason.ByteBudget;
                }

                if (!enteredHttpWait)
                {
                    enteredHttpWait = true;
                    httpWaitStartTicks = _httpWaiters.BeginWait(KnownWaitCondition.BufferedBytes);
                }

                lastHttpWaitCondition = KnownWaitCondition.BufferedBytes;
                long byteWaitStart = _byteWaiters.BeginWait(KnownWaitCondition.BufferedBytes);
                try
                {
                    if (throttleHeld)
                    {
                        ReleaseAutoThrottleSlot(throttleSourceKey!);
                        throttleHeld = false;
                    }

                    await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
                }
                finally
                {
                    _byteWaiters.EndWait(byteWaitStart, KnownWaitCondition.BufferedBytes);
                }

                continue;
            }

            bool bytesHeld = true;
            try
            {
                if (request.ConsumeRateToken && TryConsumeLocalCredit(scopesKey, request.ConsumeRateToken, out LocalGrantBucket? localBucket))
                {
                    bytesHeld = false;
                    throttleHeld = false;
                    return CreateHttpPermit(localBucket!, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason, throttleSourceKey);
                }

                // Single-flight authority grant acquisition per (scopesKey, consumeRate) using ref-counted gates (zero P18 leak).
                (string ScopesKey, bool ConsumeRate) gateKey = (scopesKey, request.ConsumeRateToken);
                RefCountedAcquireGate acquireGate = RentAcquireGate(gateKey);
                bool gateAcquired = false;
                QuotaGrantReceipt? receipt = null;
                TimeSpan? localRateCooldownDelay = null;
                TimeSpan? computedRateDelay = null;
                long capturedPolicyGen = 0;
                Task capturedPolicySignal = Task.CompletedTask;
                Task capturedConcurrencySignal = Task.CompletedTask;
                try
                {
                    await acquireGate.Semaphore.WaitAsync(ct).ConfigureAwait(false);
                    gateAcquired = true;
                    ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                    if (request.ConsumeRateToken && TryConsumeLocalCredit(scopesKey, request.ConsumeRateToken, out LocalGrantBucket? sharedBucket))
                    {
                        bytesHeld = false;
                        throttleHeld = false;
                        return CreateHttpPermit(sharedBucket!, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason, throttleSourceKey);
                    }

                    // Capture generation & signals BEFORE checking cooldown or calling authority so policy updates/dispose can never be lost (P1-02).
                    (capturedPolicyGen, capturedPolicySignal, capturedConcurrencySignal) = CaptureWaitSignals();

                    if (request.ConsumeRateToken && TryGetRemainingRateCooldown(gateKey, out TimeSpan remainingCooldown))
                    {
                        localRateCooldownDelay = remainingCooldown;
                    }
                    else
                    {
                        try
                        {
                            // Drain any completed local settlements before requesting fresh capacity from the authority.
                            await FlushSettlementsAsync(ct).ConfigureAwait(false);

                            // NEVER hoard pure concurrency slots; when ConsumeRateToken == true and explicit GrantBatchSize > 1
                            // receives a partial/tight grant (GrantedCount < requestedCount), immediately return unused slots
                            // so peer workers on constrained concurrency ceilings are never starved!
                            int requestedCount = request.ConsumeRateToken ? _options.GrantBatchSize : 1;
                            QuotaGrantRequest grantRequest = new(
                                request.Worker,
                                scopes,
                                requestedCount,
                                request.ConsumeRateToken,
                                _options.GrantTtl);
                            receipt = await _authority.TryAcquireGrantAsync(grantRequest, ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception ex)
                        {
                            // On authority partition, allow spending ONLY already-held valid unexpired local credits; otherwise fail closed (A08).
                            if (request.ConsumeRateToken && TryConsumeLocalCredit(scopesKey, request.ConsumeRateToken, out LocalGrantBucket? fallbackBucket))
                            {
                                bytesHeld = false;
                                throttleHeld = false;
                                return CreateHttpPermit(fallbackBucket!, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason, throttleSourceKey);
                            }

                            lastHttpWaitCondition = KnownWaitCondition.GrantUnavailable;
                            throw new QuotaAdmissionException(
                                ResourceWaitReason.GrantUnavailable,
                                "Cluster quota grant authority is unavailable and no valid local unexpired credits remain.",
                                null,
                                ex);
                        }

                        // Publish shared cooldown INSIDE the single-flight acquireGate critical section before releasing (P1-01).
                        if (receipt.GrantedCount == 0 && receipt.WaitReason == ResourceWaitReason.RateLimit)
                        {
                            computedRateDelay = ComputeRateRetryDelay(receipt.SuggestedRetryDelay);
                            if (request.ConsumeRateToken)
                            {
                                RecordRateCooldown(gateKey, computedRateDelay.Value, capturedPolicyGen);
                            }
                        }
                    }

                    if (receipt is not null && receipt.GrantedCount > 0)
                    {
                        if (Volatile.Read(ref _disposed) != 0)
                        {
                            LocalGrantBucket disposedBucket = new(
                                receipt.GrantId,
                                scopesKey,
                                scopes,
                                request.ConsumeRateToken,
                                receipt.ExpiresAtUtc,
                                receipt.EffectiveMinPolicyRevision,
                                receipt.ScopeRevisions,
                                receipt.GrantedCount,
                                initialInFlight: 0)
                            {
                                Recalled = true,
                                UnusedReturnedCount = receipt.GrantedCount,
                                RemainingUnused = 0,
                            };

                            try
                            {
                                await SettleBucketAsync(disposedBucket, CancellationToken.None).ConfigureAwait(false);
                            }
                            catch
                            {
                                // Best-effort return during disposal; remaining grant expires via TTL/fencing.
                            }

                            throw new ObjectDisposedException(nameof(ClusterResourceGovernor));
                        }

                        ClearRateCooldown(gateKey);
                        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
                        if (receipt.ExpiresAtUtc <= now)
                        {
                            LocalGrantBucket expiredBucket = new(
                                receipt.GrantId,
                                scopesKey,
                                scopes,
                                request.ConsumeRateToken,
                                receipt.ExpiresAtUtc,
                                receipt.EffectiveMinPolicyRevision,
                                receipt.ScopeRevisions,
                                receipt.GrantedCount,
                                initialInFlight: 0)
                            {
                                Recalled = true,
                                UnusedReturnedCount = receipt.GrantedCount,
                                RemainingUnused = 0,
                            };

                            using (_cacheLock.EnterScope())
                            {
                                _pendingSettlementBuckets[expiredBucket.GrantId] = expiredBucket;
                            }

                            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                            ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                            bytesHeld = false;
                            if (throttleHeld)
                            {
                                ReleaseAutoThrottleSlot(throttleSourceKey!);
                                throttleHeld = false;
                            }

                            await WaitForSignalAsync(TimeSpan.FromMilliseconds(20), ct).ConfigureAwait(false);
                            continue;
                        }

                        LocalGrantBucket newBucket = RegisterGrantBucket(
                            scopesKey,
                            scopes,
                            request.ConsumeRateToken,
                            receipt,
                            reserveOneForCaller: true,
                            out List<LocalGrantBucket> staleToRecall);

                        // If an explicit batch request received fewer credits than requested, at least one scope is
                        // concurrency-saturated: return the unconsumed extra slots immediately rather than hoarding them!
                        int requestedBatch = request.ConsumeRateToken ? _options.GrantBatchSize : 1;
                        if (receipt.GrantedCount > 1 && receipt.GrantedCount < requestedBatch)
                        {
                            bool recallTight = false;
                            using (_cacheLock.EnterScope())
                            {
                                if (newBucket.RemainingUnused > 0)
                                {
                                    newBucket.UnusedReturnedCount += newBucket.RemainingUnused;
                                    newBucket.RemainingUnused = 0;
                                    newBucket.Recalled = true;
                                    _pendingSettlementBuckets[newBucket.GrantId] = newBucket;
                                    recallTight = true;
                                }
                            }

                            if (recallTight)
                            {
                                try
                                {
                                    await SettleBucketAsync(newBucket, ct).ConfigureAwait(false);
                                }
                                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                                {
                                    ReleaseReservedSlotBeforePermitCreated(newBucket);
                                    throw;
                                }
                                catch
                                {
                                    _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                                }
                            }
                        }

                        if (staleToRecall.Count > 0)
                        {
                            try
                            {
                                await ReturnStaleUnusedAsync(staleToRecall, ct).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException) when (ct.IsCancellationRequested)
                            {
                                ReleaseReservedSlotBeforePermitCreated(newBucket);
                                throw;
                            }
                            catch
                            {
                                // Stale buckets remain tracked in _pendingSettlementBuckets for idempotent retry.
                                _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                            }
                        }

                        bytesHeld = false;
                        throttleHeld = false;
                        return CreateHttpPermit(newBucket, byteScope, scopes, request.EstimatedResponseBytes, firstWaitReason, throttleSourceKey);
                    }
                }
                finally
                {
                    if (gateAcquired)
                    {
                        acquireGate.Semaphore.Release();
                    }

                    ReturnAcquireGate(gateKey, acquireGate);
                }

                if (localRateCooldownDelay.HasValue)
                {
                    if (firstWaitReason == ResourceWaitReason.None)
                    {
                        firstWaitReason = ResourceWaitReason.RateLimit;
                    }

                    lastHttpWaitCondition = KnownWaitCondition.QuotaRate;
                    if (!enteredHttpWait)
                    {
                        enteredHttpWait = true;
                        httpWaitStartTicks = _httpWaiters.BeginWait(KnownWaitCondition.QuotaRate);
                    }

                    ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                    bytesHeld = false;
                    if (throttleHeld)
                    {
                        ReleaseAutoThrottleSlot(throttleSourceKey!);
                        throttleHeld = false;
                    }

                    // Rate-limit waiters sleep strictly on the captured policy signal, timer expiry, or cancellation (never woken by byte releases).
                    await WaitForCapturedSignalAsync(capturedPolicySignal, localRateCooldownDelay.Value, ct).ConfigureAwait(false);
                    continue;
                }

                if (receipt is not null && receipt.GrantedCount == 0)
                {
                    if (firstWaitReason == ResourceWaitReason.None)
                    {
                        firstWaitReason = receipt.WaitReason;
                    }

                    KnownWaitCondition cond = MapWaitCondition(receipt.WaitReason);
                    lastHttpWaitCondition = cond;
                    if (!enteredHttpWait)
                    {
                        enteredHttpWait = true;
                        httpWaitStartTicks = _httpWaiters.BeginWait(cond);
                    }

                    ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                    bytesHeld = false;
                    if (throttleHeld)
                    {
                        ReleaseAutoThrottleSlot(throttleSourceKey!);
                        throttleHeld = false;
                    }

                    bool isRateLimit = receipt.WaitReason == ResourceWaitReason.RateLimit;
                    TimeSpan delay;
                    Task targetSignal;
                    if (isRateLimit)
                    {
                        delay = computedRateDelay ?? ComputeRateRetryDelay(receipt.SuggestedRetryDelay);
                        targetSignal = capturedPolicySignal;
                    }
                    else
                    {
                        concurrencyBackoffMs = concurrencyBackoffMs <= 0
                            ? 50
                            : Math.Min(500, concurrencyBackoffMs * 2);
                        delay = receipt.SuggestedRetryDelay is TimeSpan suggested && suggested > TimeSpan.FromMilliseconds(concurrencyBackoffMs)
                            ? (suggested > TimeSpan.FromMilliseconds(500) ? TimeSpan.FromMilliseconds(500) : suggested)
                            : TimeSpan.FromMilliseconds(concurrencyBackoffMs);
                        // Concurrency exhaustion waits on real capacity-release / policy signals rather than unrelated byte-release wakeups (P1-03).
                        targetSignal = capturedConcurrencySignal;
                    }

                    ResourceScopeKey? waitScope = TryMapReasonToScope(receipt.WaitReason, request);
                    if (waitScope.HasValue)
                    {
                        WaiterCounter sc = GetOrAddBoundedScopeWaiter(waitScope.Value);
                        long sw = sc.BeginWait(cond);
                        try
                        {
                            await WaitForCapturedSignalAsync(targetSignal, delay, ct).ConfigureAwait(false);
                        }
                        finally
                        {
                            sc.EndWait(sw, cond);
                        }
                    }
                    else
                    {
                        await WaitForCapturedSignalAsync(targetSignal, delay, ct).ConfigureAwait(false);
                    }

                    continue;
                }
            }
            finally
            {
                if (bytesHeld)
                {
                    ReleaseBytesCore(byteScope, scopes, request.EstimatedResponseBytes);
                }
            }
            }
            finally
            {
                if (throttleHeld)
                {
                    ReleaseAutoThrottleSlot(throttleSourceKey!);
                }
            }
        }
        }
        finally
        {
            if (enteredHttpWait)
            {
                _httpWaiters.EndWait(httpWaitStartTicks, lastHttpWaitCondition);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireJsSandboxPermitAsync(
        JsSandboxAdmissionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        List<ResourceScopeKey> scopes = BuildCanonicalJsScopes(request);
        string scopesKey = FormatScopesKey(scopes);
        ConcurrencyLimiter stageLimiter = _stageLimiters[ResourceStageKind.JsSandbox];
        WaiterCounter stageWaiter = _stageWaiters[(int)ResourceStageKind.JsSandbox];
        bool enteredWait = false;
        long waitStartTicks = 0;
        KnownWaitCondition lastWaitCondition = KnownWaitCondition.None;
        int concurrencyBackoffMs = 0;

        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                // Acquire local host safety slot first so a saturated worker never hoards a cluster-wide Spider/Run grant.
                RateLimitLease stageLease = stageLimiter.AttemptAcquire(1);
                if (!stageLease.IsAcquired)
                {
                    stageLease.Dispose();
                    lastWaitCondition = KnownWaitCondition.StageSlot;
                    if (!enteredWait)
                    {
                        enteredWait = true;
                        waitStartTicks = stageWaiter.BeginWait(KnownWaitCondition.StageSlot);
                    }

                    await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
                    continue;
                }

                bool stageHeld = true;
                try
                {
                    (string ScopesKey, bool ConsumeRate) gateKey = (scopesKey, false);
                    RefCountedAcquireGate acquireGate = RentAcquireGate(gateKey);
                    bool gateAcquired = false;
                    QuotaGrantReceipt? receipt = null;
                    Task capturedConcurrencySignal = Task.CompletedTask;
                    try
                    {
                        await acquireGate.Semaphore.WaitAsync(ct).ConfigureAwait(false);
                        gateAcquired = true;
                        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                        (_, _, capturedConcurrencySignal) = CaptureWaitSignals();

                        try
                        {
                            await FlushSettlementsAsync(ct).ConfigureAwait(false);
                            QuotaGrantRequest grantRequest = new(
                                request.Worker,
                                scopes,
                                RequestedCount: 1,
                                ConsumeRateTokens: false,
                                _options.GrantTtl);
                            receipt = await _authority.TryAcquireGrantAsync(grantRequest, ct).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (ct.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception ex)
                        {
                            lastWaitCondition = KnownWaitCondition.GrantUnavailable;
                            throw new QuotaAdmissionException(
                                ResourceWaitReason.GrantUnavailable,
                                "Cluster quota grant authority is unavailable for JS sandbox admission.",
                                null,
                                ex);
                        }

                        if (receipt.GrantedCount > 0)
                        {
                            if (Volatile.Read(ref _disposed) != 0)
                            {
                                LocalGrantBucket disposedBucket = new(
                                    receipt.GrantId,
                                    scopesKey,
                                    scopes,
                                    consumeRateTokens: false,
                                    receipt.ExpiresAtUtc,
                                    receipt.EffectiveMinPolicyRevision,
                                    receipt.ScopeRevisions,
                                    receipt.GrantedCount,
                                    initialInFlight: 0)
                                {
                                    Recalled = true,
                                    UnusedReturnedCount = receipt.GrantedCount,
                                    RemainingUnused = 0,
                                };
                                try
                                {
                                    await SettleBucketAsync(disposedBucket, CancellationToken.None).ConfigureAwait(false);
                                }
                                catch
                                {
                                    // Best-effort return during disposal.
                                }

                                throw new ObjectDisposedException(nameof(ClusterResourceGovernor));
                            }

                            DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
                            if (receipt.ExpiresAtUtc <= now)
                            {
                                LocalGrantBucket expiredBucket = new(
                                    receipt.GrantId,
                                    scopesKey,
                                    scopes,
                                    consumeRateTokens: false,
                                    receipt.ExpiresAtUtc,
                                    receipt.EffectiveMinPolicyRevision,
                                    receipt.ScopeRevisions,
                                    receipt.GrantedCount,
                                    initialInFlight: 0)
                                {
                                    Recalled = true,
                                    UnusedReturnedCount = receipt.GrantedCount,
                                    RemainingUnused = 0,
                                };
                                using (_cacheLock.EnterScope())
                                {
                                    _pendingSettlementBuckets[expiredBucket.GrantId] = expiredBucket;
                                }

                                _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                                stageLease.Dispose();
                                stageHeld = false;
                                await WaitForSignalAsync(TimeSpan.FromMilliseconds(20), ct).ConfigureAwait(false);
                                continue;
                            }

                            LocalGrantBucket newBucket = RegisterGrantBucket(
                                scopesKey,
                                scopes,
                                consumeRateToken: false,
                                receipt,
                                reserveOneForCaller: true,
                                out List<LocalGrantBucket> staleToRecall);

                            if (staleToRecall.Count > 0)
                            {
                                try
                                {
                                    await ReturnStaleUnusedAsync(staleToRecall, ct).ConfigureAwait(false);
                                }
                                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                                {
                                    ReleaseReservedSlotBeforePermitCreated(newBucket);
                                    throw;
                                }
                                catch
                                {
                                    _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
                                }
                            }

                            Interlocked.Increment(ref _stageInUse[(int)ResourceStageKind.JsSandbox]);
                            stageHeld = false;
                            return new JsResourcePermit(
                                Interlocked.Increment(ref _nextPermitId),
                                newBucket.EffectiveMinPolicyRevision,
                                stageLease,
                                newBucket,
                                this);
                        }
                    }
                    finally
                    {
                        if (gateAcquired)
                        {
                            acquireGate.Semaphore.Release();
                        }

                        ReturnAcquireGate(gateKey, acquireGate);
                    }

                    // Release local slot before waiting on cluster Spider/Run quota ceiling so other spiders on this Host can run.
                    stageLease.Dispose();
                    stageHeld = false;

                    KnownWaitCondition cond = receipt is not null ? MapWaitCondition(receipt.WaitReason) : KnownWaitCondition.QuotaConcurrency;
                    lastWaitCondition = cond;
                    if (!enteredWait)
                    {
                        enteredWait = true;
                        waitStartTicks = stageWaiter.BeginWait(cond);
                    }

                    concurrencyBackoffMs = concurrencyBackoffMs <= 0
                        ? 50
                        : Math.Min(500, concurrencyBackoffMs * 2);
                    TimeSpan delay = receipt?.SuggestedRetryDelay is TimeSpan suggested && suggested > TimeSpan.FromMilliseconds(concurrencyBackoffMs)
                        ? (suggested > TimeSpan.FromMilliseconds(500) ? TimeSpan.FromMilliseconds(500) : suggested)
                        : TimeSpan.FromMilliseconds(concurrencyBackoffMs);
                    await WaitForCapturedSignalAsync(capturedConcurrencySignal, delay, ct).ConfigureAwait(false);
                }
                finally
                {
                    if (stageHeld)
                    {
                        stageLease.Dispose();
                    }
                }
            }
        }
        finally
        {
            if (enteredWait)
            {
                stageWaiter.EndWait(waitStartTicks, lastWaitCondition);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireStagePermitAsync(
        ResourceStageKind stage,
        ResourceScopeKey scope,
        long estimatedBytes = 0,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(estimatedBytes);

        if (stage == ResourceStageKind.Http)
        {
            throw new ArgumentException("Use AcquireHttpPermitAsync for HTTP stage admissions.", nameof(stage));
        }

        ConcurrencyLimiter limiter = _stageLimiters[stage];
        WaiterCounter stageWaiter = _stageWaiters[(int)stage];
        RateLimitLease? lease = null;
        bool enteredWait = false;
        long waitStartTicks = 0;
        KnownWaitCondition lastWaitCondition = KnownWaitCondition.None;

        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                lease = limiter.AttemptAcquire(1);
                if (!lease.IsAcquired)
                {
                    lease.Dispose();
                    lease = null;
                    lastWaitCondition = KnownWaitCondition.StageSlot;
                    if (!enteredWait)
                    {
                        enteredWait = true;
                        waitStartTicks = stageWaiter.BeginWait(KnownWaitCondition.StageSlot);
                    }

                    await WaitForSignalAsync(TimeSpan.FromMilliseconds(10), ct).ConfigureAwait(false);
                    continue;
                }

                if (estimatedBytes > 0 && !TryReserveBytesCore(scope, [scope], estimatedBytes))
                {
                    lease.Dispose();
                    lease = null;
                    lastWaitCondition = KnownWaitCondition.BufferedBytes;
                    if (!enteredWait)
                    {
                        enteredWait = true;
                        waitStartTicks = stageWaiter.BeginWait(KnownWaitCondition.BufferedBytes);
                    }

                    long bwStart = _byteWaiters.BeginWait(KnownWaitCondition.BufferedBytes);
                    try
                    {
                        await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        _byteWaiters.EndWait(bwStart, KnownWaitCondition.BufferedBytes);
                    }

                    continue;
                }

                Interlocked.Increment(ref _stageInUse[(int)stage]);
                return new StagePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    PolicyRevision.Zero,
                    stage,
                    estimatedBytes,
                    lease,
                    scope,
                    tracksStageSlot: true,
                    this);
            }
        }
        finally
        {
            if (enteredWait)
            {
                stageWaiter.EndWait(waitStartTicks, lastWaitCondition);
            }
        }
    }

    /// <inheritdoc />
    public bool TryReserveBytes(ResourceScopeKey scope, long bytes, out IResourcePermit? permit)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);

        if (!TryReserveBytesCore(scope, [scope], bytes))
        {
            permit = null;
            return false;
        }

        permit = new StagePermit(
            Interlocked.Increment(ref _nextPermitId),
            PolicyRevision.Zero,
            ResourceStageKind.Http,
            bytes,
            lease: null,
            scope,
            tracksStageSlot: false,
            this);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireBytesAsync(
        ResourceScopeKey scope,
        long bytes,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);

        bool enteredWait = false;
        long waitStart = 0;
        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                if (TryReserveBytes(scope, bytes, out IResourcePermit? permit) && permit is not null)
                {
                    return permit;
                }

                if (!enteredWait)
                {
                    enteredWait = true;
                    waitStart = _byteWaiters.BeginWait(KnownWaitCondition.BufferedBytes);
                }

                await WaitForSignalAsync(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            if (enteredWait)
            {
                _byteWaiters.EndWait(waitStart, KnownWaitCondition.BufferedBytes);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        ResourcePolicySnapshot? snapshot = await _authority.GetPolicySnapshotAsync(scope, ct).ConfigureAwait(false);
        if (snapshot is null)
        {
            return null;
        }

        long buffered = GetScopeBufferedBytes(scope);
        ResourceWaitReason waitReason = snapshot.PrimaryWaitReason;
        if (waitReason == ResourceWaitReason.None &&
            snapshot.Policy.MaxBufferedBytes is long maxBytes &&
            buffered >= maxBytes)
        {
            waitReason = ResourceWaitReason.ByteBudget;
        }

        return snapshot with { CurrentBufferedBytes = buffered, PrimaryWaitReason = waitReason };
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot> UpdatePolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        ResourcePolicySnapshot snapshot = await _authority.UpsertPolicyAsync(policy, ct).ConfigureAwait(false);

        using (_cacheLock.EnterScope())
        {
            _knownRevisions[policy.Scope] = policy.Revision.Value;
            if (policy.MaxBufferedBytes.HasValue)
            {
                _scopeMaxBufferedBytes[policy.Scope] = policy.MaxBufferedBytes.Value;
            }
            else
            {
                _scopeMaxBufferedBytes.Remove(policy.Scope);
            }
        }

        await RecallUnusedCreditsAsync(policy.Scope, ct).ConfigureAwait(false);
        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        snapshot = await _authority.GetPolicySnapshotAsync(policy.Scope, ct).ConfigureAwait(false) ?? snapshot;
        NotifyPolicyChanged();
        return snapshot;
    }

    /// <summary>
    /// Recalls and returns all locally cached unused batch credits (optionally filtered to <paramref name="scope"/>)
    /// back to <see cref="IQuotaGrantAuthority"/>.
    /// </summary>
    public async ValueTask<int> RecallUnusedCreditsAsync(
        ResourceScopeKey? scope = null,
        CancellationToken ct = default)
    {
        List<(LocalGrantBucket Bucket, int UnusedReturnedNow)> toReturn = [];

        using (_cacheLock.EnterScope())
        {
            foreach (List<LocalGrantBucket> list in _cachedBuckets.Values)
            {
                foreach (LocalGrantBucket bucket in list)
                {
                    if (scope.HasValue && !bucket.Scopes.Contains(scope.Value))
                    {
                        continue;
                    }

                    if (bucket.RemainingUnused <= 0)
                    {
                        continue;
                    }

                    int unusedNow = bucket.RemainingUnused;
                    bucket.Recalled = true;
                    bucket.UnusedReturnedCount += unusedNow;
                    bucket.RemainingUnused = 0;
                    _pendingSettlementBuckets[bucket.GrantId] = bucket;
                    toReturn.Add((bucket, unusedNow));
                }
            }
        }

        int returned = 0;
        foreach ((LocalGrantBucket bucket, int unusedNow) in toReturn)
        {
            await SettleBucketAsync(bucket, ct).ConfigureAwait(false);
            returned += unusedNow;
        }

        await FlushSettlementsAsync(ct).ConfigureAwait(false);
        return returned;
    }

    /// <summary>
    /// Flushes all pending asynchronous credit settlements to <see cref="IQuotaGrantAuthority"/>.
    /// </summary>
    public async ValueTask FlushSettlementsAsync(CancellationToken ct = default)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        TaskCompletionSource barrier = new(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await _settlementChannel.Writer.WriteAsync(SettlementCommand.Barrier(barrier), ct).ConfigureAwait(false);
        }
        catch (ChannelClosedException) when (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        await barrier.Task.WaitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        // Wake all blocked waiters immediately upon disposal instead of waiting for recalls and settlement drain (P1-02).
        NotifyPolicyChanged();

        if (_authority is IQuotaPolicyChangeNotifier notifier)
        {
            notifier.PolicyUpdated -= OnAuthorityPolicyUpdated;
        }

        try
        {
            await RecallUnusedCreditsAsync(null, CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort recall during disposal; remaining credits expire safely via TTL/fencing.
        }

        _settlementChannel.Writer.TryComplete();
        try
        {
            await _settlementLoopTask.ConfigureAwait(false);
        }
        catch
        {
        }

        NotifyPolicyChanged();
        foreach (ConcurrencyLimiter limiter in _stageLimiters.Values)
        {
            limiter.Dispose();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_authority is IQuotaPolicyChangeNotifier notifier)
        {
            notifier.PolicyUpdated -= OnAuthorityPolicyUpdated;
        }

        _settlementChannel.Writer.TryComplete();
        NotifyPolicyChanged();
        foreach (ConcurrencyLimiter limiter in _stageLimiters.Values)
        {
            limiter.Dispose();
        }
    }

    private void OnAuthorityPolicyUpdated(ResourceScopeKey scope, PolicyRevision revision)
    {
        bool queuedAny = false;
        using (_cacheLock.EnterScope())
        {
            if (_knownRevisions.TryGetValue(scope, out long known) && revision.Value <= known)
            {
                return;
            }

            _knownRevisions[scope] = revision.Value;
            foreach (List<LocalGrantBucket> list in _cachedBuckets.Values)
            {
                foreach (LocalGrantBucket bucket in list)
                {
                    if (!bucket.Scopes.Contains(scope))
                    {
                        continue;
                    }

                    bucket.Recalled = true;
                    if (bucket.RemainingUnused > 0)
                    {
                        bucket.UnusedReturnedCount += bucket.RemainingUnused;
                        bucket.RemainingUnused = 0;
                        _pendingSettlementBuckets[bucket.GrantId] = bucket;
                        queuedAny = true;
                    }
                }
            }
        }

        if (queuedAny)
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }

        NotifyPolicyChanged();
    }

    private bool TryConsumeLocalCredit(string scopesKey, bool consumeRateToken, out LocalGrantBucket? selected)
    {
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        bool queuedSettlement = false;
        try
        {
            using (_cacheLock.EnterScope())
            {
                if (!_cachedBuckets.TryGetValue((scopesKey, consumeRateToken), out List<LocalGrantBucket>? buckets))
                {
                    selected = null;
                    return false;
                }

                for (int i = buckets.Count - 1; i >= 0; i--)
                {
                    LocalGrantBucket bucket = buckets[i];
                    BucketTakeResult take = TryTakeFromBucketLocked(bucket, now);
                    if (take == BucketTakeResult.Taken)
                    {
                        selected = bucket;
                        return true;
                    }

                    if (take is BucketTakeResult.Recalled or BucketTakeResult.RevisionMismatch or BucketTakeResult.Expired)
                    {
                        bucket.Recalled = true;
                        if (bucket.RemainingUnused > 0)
                        {
                            bucket.UnusedReturnedCount += bucket.RemainingUnused;
                            bucket.RemainingUnused = 0;
                            _pendingSettlementBuckets[bucket.GrantId] = bucket;
                            queuedSettlement = true;
                        }
                    }

                    if (bucket.IsFullySettled)
                    {
                        buckets.RemoveAt(i);
                    }
                }

                if (buckets.Count == 0)
                {
                    _cachedBuckets.Remove((scopesKey, consumeRateToken));
                }

                selected = null;
                return false;
            }
        }
        finally
        {
            if (queuedSettlement)
            {
                _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
            }
        }
    }

    private BucketTakeResult TryTakeFromBucketLocked(LocalGrantBucket bucket, DateTimeOffset now)
    {
        if (bucket.Recalled)
        {
            return BucketTakeResult.Recalled;
        }

        if (bucket.ExpiresAtUtc <= now)
        {
            return BucketTakeResult.Expired;
        }

        if (IsRevisionStale(bucket))
        {
            return BucketTakeResult.RevisionMismatch;
        }

        if (bucket.RemainingUnused <= 0)
        {
            return BucketTakeResult.Exhausted;
        }

        bucket.RemainingUnused--;
        bucket.InFlightCount++;
        return BucketTakeResult.Taken;
    }

    private LocalGrantBucket RegisterGrantBucket(
        string scopesKey,
        List<ResourceScopeKey> scopes,
        bool consumeRateToken,
        QuotaGrantReceipt receipt,
        bool reserveOneForCaller,
        out List<LocalGrantBucket> staleToRecall)
    {
        staleToRecall = [];
        LocalGrantBucket newBucket = new(
            receipt.GrantId,
            scopesKey,
            scopes,
            consumeRateToken,
            receipt.ExpiresAtUtc,
            receipt.EffectiveMinPolicyRevision,
            receipt.ScopeRevisions,
            receipt.GrantedCount,
            initialInFlight: reserveOneForCaller ? 1 : 0);

        using (_cacheLock.EnterScope())
        {
            if (receipt.ScopeRevisions is not null)
            {
                foreach ((ResourceScopeKey scope, PolicyRevision rev) in receipt.ScopeRevisions)
                {
                    if (!_knownRevisions.TryGetValue(scope, out long known) || rev.Value > known)
                    {
                        _knownRevisions[scope] = rev.Value;
                    }
                }
            }

            foreach (List<LocalGrantBucket> existingList in _cachedBuckets.Values)
            {
                for (int i = existingList.Count - 1; i >= 0; i--)
                {
                    LocalGrantBucket existing = existingList[i];
                    if (IsRevisionStale(existing))
                    {
                        existing.Recalled = true;
                        if (existing.RemainingUnused > 0)
                        {
                            existing.UnusedReturnedCount += existing.RemainingUnused;
                            existing.RemainingUnused = 0;
                            _pendingSettlementBuckets[existing.GrantId] = existing;
                            staleToRecall.Add(existing);
                        }

                        if (existing.IsFullySettled)
                        {
                            existingList.RemoveAt(i);
                        }
                    }
                }
            }

            if (IsRevisionStale(newBucket))
            {
                newBucket.Recalled = true;
                if (newBucket.RemainingUnused > 0)
                {
                    newBucket.UnusedReturnedCount += newBucket.RemainingUnused;
                    newBucket.RemainingUnused = 0;
                    _pendingSettlementBuckets[newBucket.GrantId] = newBucket;
                    staleToRecall.Add(newBucket);
                }
            }

            (string, bool) key = (scopesKey, consumeRateToken);
            if (!_cachedBuckets.TryGetValue(key, out List<LocalGrantBucket>? list))
            {
                list = [];
                _cachedBuckets[key] = list;
            }

            list.Add(newBucket);
        }

        return newBucket;
    }

    private bool IsRevisionStale(LocalGrantBucket bucket)
    {
        if (bucket.ScopeRevisions is null)
        {
            return false;
        }

        foreach ((ResourceScopeKey scope, PolicyRevision rev) in bucket.ScopeRevisions)
        {
            if (_knownRevisions.TryGetValue(scope, out long known) && rev.Value < known)
            {
                return true;
            }
        }

        return false;
    }

    private async ValueTask ReturnStaleUnusedAsync(List<LocalGrantBucket> staleToRecall, CancellationToken ct)
    {
        foreach (LocalGrantBucket bucket in staleToRecall)
        {
            await SettleBucketAsync(bucket, ct).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async ValueTask<ResourceGovernorSnapshot> GetSnapshotAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset asOfUtc = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        string coverage = "complete";

        List<ResourceScopeSnapshotEntry> scopeEntries = [];
        if (_authority is IQuotaScopeInspector inspector)
        {
            try
            {
                IReadOnlyList<QuotaScopeOccupancy> occupancies = await inspector
                    .ListScopeOccupanciesAsync(kind: null, ct)
                    .ConfigureAwait(false);

                foreach (QuotaScopeOccupancy occ in occupancies)
                {
                    long? currentBuffered = null;
                    using (_cacheLock.EnterScope())
                    {
                        if (occ.Scope.Kind == ResourceScopeKind.Worker &&
                            string.Equals(occ.Scope.ScopeId, _worker.WorkerId.Value, StringComparison.Ordinal))
                        {
                            currentBuffered = _workerBufferedBytes;
                        }
                        else if (_scopeBufferedBytes.TryGetValue(occ.Scope, out long buf))
                        {
                            currentBuffered = buf;
                        }
                        else if (occ.MaxBufferedBytes.HasValue)
                        {
                            currentBuffered = 0;
                        }
                    }

                    WaiterMetricsSnapshot? waiters = _scopeWaiters.TryGetValue(occ.Scope, out WaiterCounter? wc)
                        ? wc.Snapshot()
                        : null;

                    int granted = occ.ActiveConcurrency + occ.FrozenConcurrency;
                    KnownWaitCondition primaryWait = KnownWaitCondition.None;
                    if (waiters is { CurrentWaiting: > 0 } && waiters.LastWaitCondition != KnownWaitCondition.None)
                    {
                        primaryWait = waiters.LastWaitCondition;
                    }
                    else if (occ.AvailableConcurrency == 0)
                    {
                        primaryWait = KnownWaitCondition.QuotaConcurrency;
                    }
                    else if (occ.AvailableRateTokens is <= 0.0)
                    {
                        primaryWait = KnownWaitCondition.QuotaRate;
                    }
                    else if (occ.MaxBufferedBytes is long maxB && currentBuffered is long curB && curB >= maxB)
                    {
                        primaryWait = KnownWaitCondition.BufferedBytes;
                    }

                    // Preserve target MaxConcurrency alongside unclamped GrantedConcurrency & InUseConcurrency during drain (F03).
                    scopeEntries.Add(new ResourceScopeSnapshotEntry(
                        occ.Scope.Kind,
                        occ.Scope.ScopeId,
                        occ.PolicyRevision.Value,
                        occ.MaxConcurrency,
                        granted,
                        occ.ActiveConcurrency,
                        occ.FrozenConcurrency,
                        occ.AvailableConcurrency,
                        occ.MaxRequestsPerSecond,
                        occ.AvailableRateTokens,
                        occ.MaxBufferedBytes,
                        currentBuffered,
                        occ.EnforcementState.ToString(),
                        primaryWait,
                        waiters));
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                coverage = "partial";
            }
        }
        else
        {
            coverage = "partial";
        }

        StageResourceSnapshot[] stages =
        [
            BuildStageSnapshot(ResourceStageKind.CpuParse),
            BuildStageSnapshot(ResourceStageKind.Storage),
            BuildStageSnapshot(ResourceStageKind.FileTransfer),
            BuildStageSnapshot(ResourceStageKind.Browser),
            BuildStageSnapshot(ResourceStageKind.JsSandbox),
        ];

        WaiterMetricsSnapshot httpWaiters = _httpWaiters.Snapshot();
        WaiterMetricsSnapshot byteWaiters = _byteWaiters.Snapshot();
        long maxWorkerBytes = _options.ConcurrencyOptions.Resource.MaxBufferedBytesPerWorker;

        return new ResourceGovernorSnapshot(
            asOfUtc,
            coverage,
            _worker.WorkerId,
            _worker.Incarnation,
            maxWorkerBytes >= 0 ? maxWorkerBytes : null,
            Volatile.Read(ref _workerBufferedBytes),
            CachedUnusedCreditCount,
            Math.Max(0, Volatile.Read(ref _activeHttpPermits)),
            httpWaiters.CurrentWaiting,
            scopeEntries,
            stages,
            _options.BrowserSessionTracker?.GetSnapshot(),
            httpWaiters,
            byteWaiters);
    }

    /// <summary>
    /// Returns an in-memory local-only telemetry snapshot with zero database/authority calls and zero scope list allocations.
    /// </summary>
    public ResourceGovernorSnapshot GetLocalTelemetrySnapshot()
    {
        DateTimeOffset asOfUtc = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        StageResourceSnapshot[] stages =
        [
            BuildStageSnapshot(ResourceStageKind.CpuParse),
            BuildStageSnapshot(ResourceStageKind.Storage),
            BuildStageSnapshot(ResourceStageKind.FileTransfer),
            BuildStageSnapshot(ResourceStageKind.Browser),
            BuildStageSnapshot(ResourceStageKind.JsSandbox),
        ];
        WaiterMetricsSnapshot httpWaiters = _httpWaiters.Snapshot();
        WaiterMetricsSnapshot byteWaiters = _byteWaiters.Snapshot();
        long maxWorkerBytes = _options.ConcurrencyOptions.Resource.MaxBufferedBytesPerWorker;

        return new ResourceGovernorSnapshot(
            asOfUtc,
            "local",
            _worker.WorkerId,
            _worker.Incarnation,
            maxWorkerBytes >= 0 ? maxWorkerBytes : null,
            Volatile.Read(ref _workerBufferedBytes),
            CachedUnusedCreditCount,
            Math.Max(0, Volatile.Read(ref _activeHttpPermits)),
            httpWaiters.CurrentWaiting,
            Array.Empty<ResourceScopeSnapshotEntry>(),
            stages,
            _options.BrowserSessionTracker?.GetSnapshot(),
            httpWaiters,
            byteWaiters);
    }

    private StageResourceSnapshot BuildStageSnapshot(ResourceStageKind stage)
    {
        int limit = _stageLimits[stage];
        int inUse = Math.Max(0, Volatile.Read(ref _stageInUse[(int)stage]));
        return new StageResourceSnapshot(
            stage,
            limit,
            inUse,
            Math.Max(0, limit - inUse),
            _stageWaiters[(int)stage].Snapshot());
    }

    private void ReleaseStageSlot(ResourceStageKind stage)
    {
        int idx = (int)stage;
        while (true)
        {
            int cur = Volatile.Read(ref _stageInUse[idx]);
            if (cur <= 0)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _stageInUse[idx], cur - 1, cur) == cur)
            {
                return;
            }
        }
    }

    private static KnownWaitCondition MapWaitCondition(ResourceWaitReason reason) => reason switch
    {
        ResourceWaitReason.RateLimit => KnownWaitCondition.QuotaRate,
        ResourceWaitReason.ByteBudget => KnownWaitCondition.BufferedBytes,
        ResourceWaitReason.GrantUnavailable => KnownWaitCondition.GrantUnavailable,
        ResourceWaitReason.None => KnownWaitCondition.None,
        _ => KnownWaitCondition.QuotaConcurrency,
    };

    private static ResourceScopeKey? TryMapReasonToScope(ResourceWaitReason reason, HttpAdmissionRequest request) => reason switch
    {
        ResourceWaitReason.GlobalLimit => new ResourceScopeKey(ResourceScopeKind.Global, "global"),
        ResourceWaitReason.TenantLimit => new ResourceScopeKey(ResourceScopeKind.Tenant, request.TenantId.Value),
        ResourceWaitReason.SolutionLimit => new ResourceScopeKey(ResourceScopeKind.Solution, request.SolutionId.Value),
        ResourceWaitReason.SpiderLimit => new ResourceScopeKey(ResourceScopeKind.Spider, request.SpiderId.Value),
        ResourceWaitReason.RunLimit => new ResourceScopeKey(ResourceScopeKind.Run, request.RunId.Value.ToString(CultureInfo.InvariantCulture)),
        ResourceWaitReason.SourceLimit => new ResourceScopeKey(ResourceScopeKind.Source, request.Target.SourceId),
        ResourceWaitReason.DomainLimit when request.Target.AllowedOrigin is not null => new ResourceScopeKey(ResourceScopeKind.Domain, request.Target.AllowedOrigin.Host),
        ResourceWaitReason.IpLimit when !string.IsNullOrWhiteSpace(request.TargetIp) => new ResourceScopeKey(ResourceScopeKind.Ip, request.TargetIp.Trim()),
        ResourceWaitReason.WorkerCapacity => new ResourceScopeKey(ResourceScopeKind.Worker, request.Worker.WorkerId.Value),
        _ => null,
    };

    private HttpResourcePermit CreateHttpPermit(
        LocalGrantBucket bucket,
        ResourceScopeKey byteScope,
        List<ResourceScopeKey> scopes,
        long reservedBytes,
        ResourceWaitReason waitReason,
        string? throttleSourceKey)
    {
        Interlocked.Increment(ref _activeHttpPermits);
        return new HttpResourcePermit(
            Interlocked.Increment(ref _nextPermitId),
            bucket.EffectiveMinPolicyRevision,
            reservedBytes,
            waitReason,
            bucket,
            byteScope,
            scopes,
            throttleSourceKey,
            this);
    }

    private RefCountedAcquireGate RentAcquireGate((string ScopesKey, bool ConsumeRate) key)
    {
        using (_acquireGateLock.EnterScope())
        {
            if (!_acquireGates.TryGetValue(key, out RefCountedAcquireGate? gate))
            {
                gate = new RefCountedAcquireGate();
                _acquireGates[key] = gate;
            }

            gate.RefCount++;
            return gate;
        }
    }

    private void ReturnAcquireGate((string ScopesKey, bool ConsumeRate) key, RefCountedAcquireGate gate)
    {
        bool dispose = false;
        using (_acquireGateLock.EnterScope())
        {
            gate.RefCount--;
            if (gate.RefCount <= 0)
            {
                if (_acquireGates.TryGetValue(key, out RefCountedAcquireGate? current) && ReferenceEquals(current, gate))
                {
                    _acquireGates.Remove(key);
                }

                dispose = true;
            }
        }

        if (dispose)
        {
            gate.Semaphore.Dispose();
        }
    }

    private bool TryReserveAutoThrottleSlot(string sourceKey)
    {
        if (_autoThrottle is null || !_autoThrottle.Options.Enabled)
        {
            return true;
        }

        if (_options.ConcurrencyOptions.Concurrency.PerSourceRequests == 0)
        {
            return false;
        }

        int hardCeiling = _options.ConcurrencyOptions.Concurrency.PerSourceRequests is > 0
            ? _options.ConcurrencyOptions.Concurrency.PerSourceRequests.Value
            : _autoThrottle.Options.MaxConcurrency;
        int effectiveLimit = _autoThrottle.GetEffectiveLimit(sourceKey, hardCeiling);
        if (effectiveLimit <= 0)
        {
            return false;
        }

        using (_cacheLock.EnterScope())
        {
            int cur = _localSourceInFlight.GetValueOrDefault(sourceKey);
            if (cur >= effectiveLimit)
            {
                return false;
            }

            _localSourceInFlight[sourceKey] = cur + 1;
            return true;
        }
    }

    private void ReleaseAutoThrottleSlot(string? sourceKey)
    {
        if (string.IsNullOrEmpty(sourceKey))
        {
            return;
        }

        using (_cacheLock.EnterScope())
        {
            if (_localSourceInFlight.TryGetValue(sourceKey, out int cur))
            {
                if (cur <= 1)
                {
                    _localSourceInFlight.Remove(sourceKey);
                }
                else
                {
                    _localSourceInFlight[sourceKey] = cur - 1;
                }
            }
        }

        NotifyWaiters();
    }

    private WaiterCounter GetOrAddBoundedScopeWaiter(ResourceScopeKey scope)
    {
        if (_scopeWaiters.TryGetValue(scope, out WaiterCounter? existing))
        {
            return existing;
        }

        if (_scopeWaiters.Count >= 4_096)
        {
            foreach (KeyValuePair<ResourceScopeKey, WaiterCounter> kvp in _scopeWaiters)
            {
                if (kvp.Value.CurrentWaiting == 0)
                {
                    _scopeWaiters.TryRemove(kvp.Key, out _);
                }
            }
        }

        return _scopeWaiters.GetOrAdd(scope, static _ => new WaiterCounter());
    }

    private void ReleaseReservedSlotBeforePermitCreated(LocalGrantBucket bucket)
    {
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        NotifyConcurrencyChanged();
    }

    private void CompleteHttpConcurrency(LocalGrantBucket bucket, bool synchronous)
    {
        DecrementActiveHttpPermits();
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        if (synchronous)
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }

        NotifyConcurrencyChanged();
    }

    private async ValueTask CompleteHttpConcurrencyAsync(LocalGrantBucket bucket)
    {
        DecrementActiveHttpPermits();
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        try
        {
            await SettleBucketAsync(bucket, CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // During authority partition, DisposeAsync must not throw; bucket remains in _pendingSettlementBuckets for retry.
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }
        finally
        {
            NotifyConcurrencyChanged();
        }
    }

    private async ValueTask SettleBucketAsync(LocalGrantBucket bucket, CancellationToken ct)
    {
        int completed;
        int unused;
        using (_cacheLock.EnterScope())
        {
            completed = bucket.CompletedCount;
            unused = bucket.UnusedReturnedCount;
            if (completed <= bucket.LastAckedCompleted && unused <= bucket.LastAckedUnused)
            {
                _pendingSettlementBuckets.Remove(bucket.GrantId);
                TryCleanupSettledBucketLocked(bucket);
                return;
            }
        }

        await _authority.ReturnCreditsAsync(bucket.GrantId, _worker, completed, unused, ct)
            .ConfigureAwait(false);

        using (_cacheLock.EnterScope())
        {
            bucket.LastAckedCompleted = Math.Max(bucket.LastAckedCompleted, completed);
            bucket.LastAckedUnused = Math.Max(bucket.LastAckedUnused, unused);
            if (!bucket.HasPendingSettlement)
            {
                _pendingSettlementBuckets.Remove(bucket.GrantId);
            }

            TryCleanupSettledBucketLocked(bucket);
        }
    }

    private void TryCleanupSettledBucketLocked(LocalGrantBucket bucket)
    {
        if (!bucket.IsFullySettled)
        {
            return;
        }

        (string ScopesKey, bool ConsumeRateTokens) key = (bucket.ScopesKey, bucket.ConsumeRateTokens);
        if (_cachedBuckets.TryGetValue(key, out List<LocalGrantBucket>? list))
        {
            list.Remove(bucket);
            if (list.Count == 0)
            {
                _cachedBuckets.Remove(key);
            }
        }
    }

    private bool TryReserveBytesCore(ResourceScopeKey primaryScope, IReadOnlyList<ResourceScopeKey> scopes, long bytes)
    {
        if (bytes == 0)
        {
            return true;
        }

        long maxWorkerBytes = _options.ConcurrencyOptions.Resource.MaxBufferedBytesPerWorker;
        using (_cacheLock.EnterScope())
        {
            if (maxWorkerBytes >= 0 && _workerBufferedBytes + bytes > maxWorkerBytes)
            {
                return false;
            }

            foreach (ResourceScopeKey scope in scopes)
            {
                if (_scopeMaxBufferedBytes.TryGetValue(scope, out long scopeMax))
                {
                    long current = _scopeBufferedBytes.GetValueOrDefault(scope);
                    if (current + bytes > scopeMax)
                    {
                        return false;
                    }
                }
            }

            _workerBufferedBytes += bytes;
            foreach (ResourceScopeKey scope in scopes)
            {
                if (_scopeMaxBufferedBytes.ContainsKey(scope) || scope == primaryScope)
                {
                    _scopeBufferedBytes[scope] = _scopeBufferedBytes.GetValueOrDefault(scope) + bytes;
                }
            }

            return true;
        }
    }

    private void ReleaseBytesCore(ResourceScopeKey primaryScope, IReadOnlyList<ResourceScopeKey> scopes, long bytes)
    {
        if (bytes <= 0)
        {
            return;
        }

        using (_cacheLock.EnterScope())
        {
            _workerBufferedBytes = Math.Max(0, _workerBufferedBytes - bytes);
            foreach (ResourceScopeKey scope in scopes)
            {
                if (_scopeBufferedBytes.TryGetValue(scope, out long current))
                {
                    long next = Math.Max(0, current - bytes);
                    if (next == 0)
                    {
                        _scopeBufferedBytes.Remove(scope);
                    }
                    else
                    {
                        _scopeBufferedBytes[scope] = next;
                    }
                }
            }
        }

        NotifyWaiters();
    }

    private long GetScopeBufferedBytes(ResourceScopeKey scope)
    {
        using (_cacheLock.EnterScope())
        {
            if (scope.Kind == ResourceScopeKind.Worker &&
                string.Equals(scope.ScopeId, _worker.WorkerId.Value, StringComparison.Ordinal))
            {
                return _workerBufferedBytes;
            }

            return _scopeBufferedBytes.GetValueOrDefault(scope);
        }
    }

    private async Task RunSettlementLoopAsync()
    {
        try
        {
            while (true)
            {
                while (_settlementChannel.Reader.TryRead(out SettlementCommand cmd))
                {
                    if (cmd.BarrierTcs is not null)
                    {
                        try
                        {
                            await DrainPendingSettlementsAsync(throwOnFailure: true, CancellationToken.None)
                                .ConfigureAwait(false);
                            cmd.BarrierTcs.TrySetResult();
                        }
                        catch (Exception ex)
                        {
                            cmd.BarrierTcs.TrySetException(ex);
                        }
                    }
                }

                bool hasRemainingFailures = await DrainPendingSettlementsAsync(throwOnFailure: false, CancellationToken.None)
                    .ConfigureAwait(false);

                if (_settlementChannel.Reader.Completion.IsCompleted)
                {
                    break;
                }

                if (hasRemainingFailures)
                {
                    using CancellationTokenSource delayCts = new();
                    Task<bool> waitTask = _settlementChannel.Reader.WaitToReadAsync(delayCts.Token).AsTask();
                    Task delayTask = Task.Delay(TimeSpan.FromMilliseconds(50));
                    Task finished = await Task.WhenAny(waitTask, delayTask).ConfigureAwait(false);
                    if (finished == delayTask)
                    {
                        delayCts.Cancel();
                        try
                        {
                            await waitTask.ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    }
                    else if (!await waitTask.ConfigureAwait(false))
                    {
                        break;
                    }
                }
                else
                {
                    if (!await _settlementChannel.Reader.WaitToReadAsync(CancellationToken.None).ConfigureAwait(false))
                    {
                        break;
                    }
                }
            }
        }
        catch (ChannelClosedException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async ValueTask<bool> DrainPendingSettlementsAsync(bool throwOnFailure, CancellationToken ct)
    {
        List<LocalGrantBucket> snapshot;
        using (_cacheLock.EnterScope())
        {
            if (_pendingSettlementBuckets.Count == 0)
            {
                return false;
            }

            snapshot = new List<LocalGrantBucket>(_pendingSettlementBuckets.Values);
        }

        Exception? firstFailure = null;
        bool settledAny = false;
        foreach (LocalGrantBucket bucket in snapshot)
        {
            try
            {
                await SettleBucketAsync(bucket, ct).ConfigureAwait(false);
                settledAny = true;
            }
            catch (Exception ex)
            {
                firstFailure ??= ex;
            }
        }

        if (settledAny)
        {
            NotifyConcurrencyChanged();
        }

        if (throwOnFailure && firstFailure is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(firstFailure).Throw();
        }

        using (_cacheLock.EnterScope())
        {
            return _pendingSettlementBuckets.Count > 0;
        }
    }

    private async Task WaitForSignalAsync(TimeSpan timeout, CancellationToken ct)
    {
        Task signalTask;
        using (_signalLock.EnterScope())
        {
            signalTask = _stateChanged.Task;
        }

        try
        {
            await signalTask.WaitAsync(timeout, _options.TimeProvider, ct).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Normal fallback timeout when waiting for remote worker capacity release.
        }
    }

    private async Task WaitForCapturedSignalAsync(Task signalTask, TimeSpan timeout, CancellationToken ct)
    {
        try
        {
            await signalTask.WaitAsync(timeout, _options.TimeProvider, ct).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // Normal fallback timeout when waiting for token refill or remote capacity release.
        }
    }

    private (long PolicyGen, Task PolicySignal, Task ConcurrencySignal) CaptureWaitSignals()
    {
        // Lock order: _cacheLock -> _signalLock (matches NotifyPolicyChanged) so generation and signals are always from the same epoch.
        using (_cacheLock.EnterScope())
        {
            using (_signalLock.EnterScope())
            {
                return (_policyGeneration, _policyChanged.Task, _concurrencyChanged.Task);
            }
        }
    }

    private void NotifyWaiters()
    {
        TaskCompletionSource previous;
        using (_signalLock.EnterScope())
        {
            previous = _stateChanged;
            _stateChanged = CreateSignal();
        }

        previous.TrySetResult();
    }

    private void NotifyConcurrencyChanged()
    {
        TaskCompletionSource previousConcurrency;
        TaskCompletionSource previousState;
        using (_signalLock.EnterScope())
        {
            previousConcurrency = _concurrencyChanged;
            _concurrencyChanged = CreateSignal();
            previousState = _stateChanged;
            _stateChanged = CreateSignal();
        }

        previousConcurrency.TrySetResult();
        previousState.TrySetResult();
    }

    private void NotifyPolicyChanged()
    {
        TaskCompletionSource previousPolicy;
        TaskCompletionSource previousConcurrency;
        TaskCompletionSource previousState;
        // Lock order: _cacheLock -> _signalLock (matches CaptureWaitSignals).
        using (_cacheLock.EnterScope())
        {
            _policyGeneration++;
            _rateRetryNotBeforeTicks.Clear();
            using (_signalLock.EnterScope())
            {
                previousPolicy = _policyChanged;
                _policyChanged = CreateSignal();
                previousConcurrency = _concurrencyChanged;
                _concurrencyChanged = CreateSignal();
                previousState = _stateChanged;
                _stateChanged = CreateSignal();
            }
        }

        previousPolicy.TrySetResult();
        previousConcurrency.TrySetResult();
        previousState.TrySetResult();
    }

    private TimeSpan ComputeRateRetryDelay(TimeSpan? suggested)
    {
        TimeSpan baseDelay = suggested is TimeSpan value && value > TimeSpan.Zero
            ? value
            : _defaultRateRetryDelay;

        if (baseDelay < _minRateRetryDelay)
        {
            baseDelay = _minRateRetryDelay;
        }
        else if (baseDelay > _maxRateRetryDelay)
        {
            baseDelay = _maxRateRetryDelay;
        }

        // Add small positive jitter only on wall clock to prevent lockstep retries while keeping FakeTimeProvider tests deterministic.
        if (ReferenceEquals(_options.TimeProvider, TimeProvider.System))
        {
            TimeSpan jitter = TimeSpan.FromMilliseconds(Random.Shared.Next(10, 45));
            TimeSpan jittered = baseDelay + jitter;
            return jittered > _maxRateRetryDelay ? _maxRateRetryDelay : jittered;
        }

        return baseDelay;
    }

    private bool TryGetRemainingRateCooldown((string ScopesKey, bool ConsumeRate) gateKey, out TimeSpan remaining)
    {
        long nowTicks = _options.TimeProvider.GetTimestamp();
        using (_cacheLock.EnterScope())
        {
            if (_rateRetryNotBeforeTicks.TryGetValue(gateKey, out long notBeforeTicks))
            {
                if (nowTicks < notBeforeTicks)
                {
                    TimeSpan elapsed = _options.TimeProvider.GetElapsedTime(nowTicks, notBeforeTicks);
                    remaining = elapsed > _minRateRetryDelay ? elapsed : _minRateRetryDelay;
                    if (remaining > _maxRateRetryDelay)
                    {
                        remaining = _maxRateRetryDelay;
                    }

                    return true;
                }

                _rateRetryNotBeforeTicks.Remove(gateKey);
            }
        }

        remaining = TimeSpan.Zero;
        return false;
    }

    private void RecordRateCooldown((string ScopesKey, bool ConsumeRate) gateKey, TimeSpan delay, long expectedPolicyGen)
    {
        long nowTicks = _options.TimeProvider.GetTimestamp();
        long delayTicks = (long)Math.Ceiling(delay.TotalSeconds * _options.TimeProvider.TimestampFrequency);
        long notBeforeTicks = nowTicks + Math.Max(1L, delayTicks);

        using (_cacheLock.EnterScope())
        {
            // Discard stale rate-limit rejections that raced with a policy update or disposal (P1-02).
            if (_policyGeneration != expectedPolicyGen)
            {
                return;
            }

            if (_rateRetryNotBeforeTicks.Count >= MaxRateCooldownEntries && !_rateRetryNotBeforeTicks.ContainsKey(gateKey))
            {
                List<(string ScopesKey, bool ConsumeRate)> expired = [];
                (string ScopesKey, bool ConsumeRate)? earliestKey = null;
                long earliestTicks = long.MaxValue;
                foreach (KeyValuePair<(string ScopesKey, bool ConsumeRate), long> kv in _rateRetryNotBeforeTicks)
                {
                    if (nowTicks >= kv.Value)
                    {
                        expired.Add(kv.Key);
                    }
                    else if (kv.Value < earliestTicks)
                    {
                        earliestTicks = kv.Value;
                        earliestKey = kv.Key;
                    }
                }

                foreach ((string ScopesKey, bool ConsumeRate) key in expired)
                {
                    _rateRetryNotBeforeTicks.Remove(key);
                }

                if (_rateRetryNotBeforeTicks.Count >= MaxRateCooldownEntries && earliestKey.HasValue)
                {
                    _rateRetryNotBeforeTicks.Remove(earliestKey.Value);
                }
            }

            _rateRetryNotBeforeTicks[gateKey] = notBeforeTicks;
        }
    }

    private void ClearRateCooldown((string ScopesKey, bool ConsumeRate) gateKey)
    {
        using (_cacheLock.EnterScope())
        {
            _rateRetryNotBeforeTicks.Remove(gateKey);
        }
    }

    private static TaskCompletionSource CreateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async ValueTask CompleteJsConcurrencyAsync(LocalGrantBucket bucket)
    {
        ReleaseStageSlot(ResourceStageKind.JsSandbox);
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        try
        {
            await SettleBucketAsync(bucket, CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        }
        finally
        {
            NotifyConcurrencyChanged();
        }
    }

    private void CompleteJsConcurrency(LocalGrantBucket bucket)
    {
        ReleaseStageSlot(ResourceStageKind.JsSandbox);
        using (_cacheLock.EnterScope())
        {
            if (bucket.InFlightCount > 0)
            {
                bucket.InFlightCount--;
            }

            bucket.CompletedCount++;
            _pendingSettlementBuckets[bucket.GrantId] = bucket;
        }

        _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
        NotifyConcurrencyChanged();
    }

    private static List<ResourceScopeKey> BuildCanonicalJsScopes(JsSandboxAdmissionRequest request)
    {
        string tenantId = request.TenantId.Value;
        string solutionId = request.SolutionId.Value;
        string spiderId = request.SpiderId.Value;
        string runIdStr = request.RunId.Value.ToString(CultureInfo.InvariantCulture);

        List<ResourceScopeKey> scopes =
        [
            new ResourceScopeKey(ResourceScopeKind.Global, "global"),
            new ResourceScopeKey(ResourceScopeKind.Tenant, tenantId),
            new ResourceScopeKey(ResourceScopeKind.Solution, solutionId),
            new ResourceScopeKey(ResourceScopeKind.Solution, $"tenant:{tenantId}:{solutionId}"),
            new ResourceScopeKey(ResourceScopeKind.Spider, spiderId),
            new ResourceScopeKey(ResourceScopeKind.Spider, $"tenant:{tenantId}:{spiderId}"),
            new ResourceScopeKey(ResourceScopeKind.Run, runIdStr),
            new ResourceScopeKey(ResourceScopeKind.Run, $"tenant:{tenantId}:{runIdStr}"),
            new ResourceScopeKey(ResourceScopeKind.Worker, request.Worker.WorkerId.Value),
        ];

        scopes.Sort(static (a, b) =>
        {
            int kindCmp = a.Kind.CompareTo(b.Kind);
            return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });
        return scopes;
    }

    private sealed class JsResourcePermit(
        long permitId,
        PolicyRevision policyRevision,
        RateLimitLease stageLease,
        LocalGrantBucket bucket,
        ClusterResourceGovernor owner) : IResourcePermitMetadata
    {
        private RateLimitLease? _stageLease = stageLease;
        private int _released;

        public long PermitId { get; } = permitId;
        public PolicyRevision PolicyRevision { get; } = policyRevision;
        public ResourceStageKind Stage => ResourceStageKind.JsSandbox;
        public long ReservedBytes => 0;
        public ResourceWaitReason WaitReason => ResourceWaitReason.None;

        public void ReleaseConcurrencyEarly()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                Interlocked.Exchange(ref _stageLease, null)?.Dispose();
                owner.CompleteJsConcurrency(bucket);
            }
        }

        public void Dispose() => ReleaseConcurrencyEarly();

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                Interlocked.Exchange(ref _stageLease, null)?.Dispose();
                await owner.CompleteJsConcurrencyAsync(bucket).ConfigureAwait(false);
            }
        }
    }

    private static List<ResourceScopeKey> BuildCanonicalHttpScopes(HttpAdmissionRequest request)
    {
        string tenantId = request.TenantId.Value;
        string solutionId = request.SolutionId.Value;
        string spiderId = request.SpiderId.Value;
        string runIdStr = request.RunId.Value.ToString(CultureInfo.InvariantCulture);

        List<ResourceScopeKey> scopes = new(12)
        {
            new ResourceScopeKey(ResourceScopeKind.Global, "global"),
            new ResourceScopeKey(ResourceScopeKind.Tenant, tenantId),
            new ResourceScopeKey(ResourceScopeKind.Solution, solutionId),
            new ResourceScopeKey(ResourceScopeKind.Solution, $"tenant:{tenantId}:{solutionId}"),
            new ResourceScopeKey(ResourceScopeKind.Spider, spiderId),
            new ResourceScopeKey(ResourceScopeKind.Spider, $"tenant:{tenantId}:{spiderId}"),
            new ResourceScopeKey(ResourceScopeKind.Run, runIdStr),
            new ResourceScopeKey(ResourceScopeKind.Run, $"tenant:{tenantId}:{runIdStr}"),
            new ResourceScopeKey(ResourceScopeKind.Source, request.Target.SourceId),
            new ResourceScopeKey(ResourceScopeKind.Worker, request.Worker.WorkerId.Value),
        };

        if (request.Target.AllowedOrigin is not null)
        {
            string host = request.Target.AllowedOrigin.Host;
            scopes.Add(new ResourceScopeKey(ResourceScopeKind.Domain, host));
            if (string.IsNullOrWhiteSpace(request.TargetIp) && IPAddress.TryParse(host, out _))
            {
                scopes.Add(new ResourceScopeKey(ResourceScopeKind.Ip, host));
            }
        }

        if (!string.IsNullOrWhiteSpace(request.TargetIp))
        {
            scopes.Add(new ResourceScopeKey(ResourceScopeKind.Ip, request.TargetIp.Trim()));
        }

        scopes.Sort(static (a, b) =>
        {
            int kindCmp = a.Kind.CompareTo(b.Kind);
            return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });

        for (int i = scopes.Count - 1; i > 0; i--)
        {
            if (scopes[i] == scopes[i - 1])
            {
                scopes.RemoveAt(i);
            }
        }

        return scopes;
    }

    private static string FormatScopesKey(IReadOnlyList<ResourceScopeKey> scopes) =>
        string.Join('|', scopes.Select(static s => $"{(int)s.Kind}:{s.ScopeId}"));

    /// <summary>
    /// Evicts cached local credit buckets, policy revision entries, and byte-budget entries for a terminal <paramref name="runId"/>
    /// so long-running workers do not leak Run-scoped metadata over thousands of Runs (<c>Q11</c>).
    /// Buckets with in-flight permits or unacknowledged settlements are recalled and retained until settled (<c>Q09</c>).
    /// </summary>
    public void EvictRunScope(RunId runId)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        string runIdStr = runId.Value.ToString(CultureInfo.InvariantCulture);
        ResourceScopeKey runScope = new(ResourceScopeKind.Run, runIdStr);
        string runToken = $"{(int)ResourceScopeKind.Run}:{runScope.ScopeId}";
        string runPrefix = $"{(int)ResourceScopeKind.Run}:tenant:";
        string runSuffix = $":{runIdStr}";
        bool queuedSettlement = false;

        using (_cacheLock.EnterScope())
        {
            foreach (ResourceScopeKey key in _knownRevisions.Keys.Where(k => IsMatchingRunScope(k, runIdStr)).ToArray())
            {
                _knownRevisions.Remove(key);
            }

            foreach (ResourceScopeKey key in _scopeMaxBufferedBytes.Keys.Where(k => IsMatchingRunScope(k, runIdStr)).ToArray())
            {
                _scopeMaxBufferedBytes.Remove(key);
            }

            foreach (ResourceScopeKey key in _scopeBufferedBytes.Keys.Where(k => IsMatchingRunScope(k, runIdStr)).ToArray())
            {
                _scopeBufferedBytes.Remove(key);
            }

            List<(string ScopesKey, bool ConsumeRate)> matchingKeys = [];
            foreach ((string ScopesKey, bool ConsumeRate) key in _cachedBuckets.Keys)
            {
                if (ScopesKeyContainsRunToken(key.ScopesKey, runToken, runPrefix, runSuffix))
                {
                    matchingKeys.Add(key);
                }
            }

            foreach ((string ScopesKey, bool ConsumeRate) key in matchingKeys)
            {
                if (!_cachedBuckets.TryGetValue(key, out List<LocalGrantBucket>? buckets))
                {
                    continue;
                }

                for (int i = buckets.Count - 1; i >= 0; i--)
                {
                    LocalGrantBucket bucket = buckets[i];
                    bucket.Recalled = true;
                    bucket.EvictWhenSettled = true;

                    if (bucket.RemainingUnused > 0)
                    {
                        bucket.UnusedReturnedCount += bucket.RemainingUnused;
                        bucket.RemainingUnused = 0;
                    }

                    if (bucket.HasPendingSettlement)
                    {
                        _pendingSettlementBuckets[bucket.GrantId] = bucket;
                        queuedSettlement = true;
                    }

                    if (bucket.IsFullySettled)
                    {
                        buckets.RemoveAt(i);
                    }
                }

                if (buckets.Count == 0)
                {
                    _cachedBuckets.Remove(key);
                }
            }
        }

        if (queuedSettlement)
        {
            _settlementChannel.Writer.TryWrite(SettlementCommand.Wakeup());
            NotifyWaiters();
        }

        foreach (KeyValuePair<ResourceScopeKey, WaiterCounter> kvp in _scopeWaiters)
        {
            if (IsMatchingRunScope(kvp.Key, runIdStr) && kvp.Value.CurrentWaiting == 0)
            {
                _scopeWaiters.TryRemove(kvp.Key, out _);
            }
        }
    }

    private static bool IsMatchingRunScope(ResourceScopeKey key, string runIdStr) =>
        key.Kind == ResourceScopeKind.Run &&
        (string.Equals(key.ScopeId, runIdStr, StringComparison.Ordinal) ||
         (key.ScopeId.StartsWith("tenant:", StringComparison.Ordinal) &&
          key.ScopeId.EndsWith($":{runIdStr}", StringComparison.Ordinal)));

    private static bool ScopesKeyContainsRunToken(string scopesKey, string runToken, string runPrefix, string runSuffix)
    {
        if (string.Equals(scopesKey, runToken, StringComparison.Ordinal))
        {
            return true;
        }

        foreach (Range segment in scopesKey.AsSpan().Split('|'))
        {
            ReadOnlySpan<char> seg = scopesKey.AsSpan(segment);
            if (seg.SequenceEqual(runToken.AsSpan()) ||
                (seg.StartsWith(runPrefix.AsSpan(), StringComparison.Ordinal) &&
                 seg.EndsWith(runSuffix.AsSpan(), StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    private static ConcurrencyLimiter CreateStageLimiter(int permitLimit) =>
        new(new ConcurrencyLimiterOptions
        {
            PermitLimit = Math.Max(1, permitLimit),
            QueueLimit = 0,
            QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
        });

    private enum BucketTakeResult
    {
        Taken = 0,
        Exhausted = 1,
        Recalled = 2,
        RevisionMismatch = 3,
        Expired = 4,
    }

    private readonly record struct SettlementCommand(TaskCompletionSource? BarrierTcs)
    {
        public static SettlementCommand Wakeup() => new((TaskCompletionSource?)null);

        public static SettlementCommand Barrier(TaskCompletionSource tcs) => new(tcs);
    }

    private sealed class LocalGrantBucket(
        string grantId,
        string scopesKey,
        List<ResourceScopeKey> scopes,
        bool consumeRateTokens,
        DateTimeOffset expiresAtUtc,
        PolicyRevision minPolicyRevision,
        IReadOnlyDictionary<ResourceScopeKey, PolicyRevision>? scopeRevisions,
        int grantedCount,
        int initialInFlight)
    {
        public string GrantId { get; } = grantId;
        public string ScopesKey { get; } = scopesKey;
        public List<ResourceScopeKey> Scopes { get; } = scopes;
        public bool ConsumeRateTokens { get; } = consumeRateTokens;
        public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;
        public PolicyRevision EffectiveMinPolicyRevision { get; } = minPolicyRevision;
        public IReadOnlyDictionary<ResourceScopeKey, PolicyRevision>? ScopeRevisions { get; } = scopeRevisions;
        public int GrantedCount { get; } = grantedCount;
        public int RemainingUnused { get; set; } = grantedCount - initialInFlight;
        public int InFlightCount { get; set; } = initialInFlight;
        public int CompletedCount { get; set; }
        public int UnusedReturnedCount { get; set; }
        public int LastAckedCompleted { get; set; }
        public int LastAckedUnused { get; set; }
        public bool Recalled { get; set; }
        public bool EvictWhenSettled { get; set; }
        public bool HasPendingSettlement =>
            CompletedCount > LastAckedCompleted || UnusedReturnedCount > LastAckedUnused;
        public bool IsFullySettled =>
            InFlightCount == 0 &&
            RemainingUnused == 0 &&
            !HasPendingSettlement &&
            (CompletedCount + UnusedReturnedCount) >= GrantedCount;
    }

    private sealed class RefCountedAcquireGate
    {
        public readonly SemaphoreSlim Semaphore = new(1, 1);
        public int RefCount;
    }

    private sealed class HttpResourcePermit(
        long permitId,
        PolicyRevision policyRevision,
        long reservedBytes,
        ResourceWaitReason waitReason,
        LocalGrantBucket bucket,
        ResourceScopeKey byteScope,
        List<ResourceScopeKey> scopes,
        string? throttleSourceKey,
        ClusterResourceGovernor owner) : IResourcePermitMetadata
    {
        private int _concurrencyReleased;
        private int _bytesReleased;

        public long PermitId { get; } = permitId;
        public PolicyRevision PolicyRevision { get; } = policyRevision;
        public ResourceStageKind Stage => ResourceStageKind.Http;
        public long ReservedBytes { get; } = reservedBytes;
        public ResourceWaitReason WaitReason { get; } = waitReason;

        public void ReleaseConcurrencyEarly()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                owner.ReleaseAutoThrottleSlot(throttleSourceKey);
                owner.CompleteHttpConcurrency(bucket, synchronous: true);
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                owner.ReleaseAutoThrottleSlot(throttleSourceKey);
                owner.CompleteHttpConcurrency(bucket, synchronous: true);
            }

            if (Interlocked.Exchange(ref _bytesReleased, 1) == 0)
            {
                owner.ReleaseBytesCore(byteScope, scopes, ReservedBytes);
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                owner.ReleaseAutoThrottleSlot(throttleSourceKey);
                await owner.CompleteHttpConcurrencyAsync(bucket).ConfigureAwait(false);
            }

            if (Interlocked.Exchange(ref _bytesReleased, 1) == 0)
            {
                owner.ReleaseBytesCore(byteScope, scopes, ReservedBytes);
            }
        }
    }

    private void DecrementActiveHttpPermits()
    {
        while (true)
        {
            long current = Volatile.Read(ref _activeHttpPermits);
            if (current <= 0)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _activeHttpPermits, current - 1, current) == current)
            {
                return;
            }
        }
    }

    private sealed class WaiterCounter
    {
        private long _currentWaiting;
        private long _totalWaitCount;
        private long _cumulativeWaitTicks;
        private int _lastCondition;

        public long CurrentWaiting => Math.Max(0L, Volatile.Read(ref _currentWaiting));

        public long BeginWait(KnownWaitCondition condition)
        {
            Interlocked.Increment(ref _currentWaiting);
            Interlocked.Increment(ref _totalWaitCount);
            Volatile.Write(ref _lastCondition, (int)condition);
            return Stopwatch.GetTimestamp();
        }

        public void EndWait(long startTicks, KnownWaitCondition condition)
        {
            long elapsedTicks = Math.Max(0L, Stopwatch.GetTimestamp() - startTicks);
            Interlocked.Add(ref _cumulativeWaitTicks, elapsedTicks);
            Volatile.Write(ref _lastCondition, (int)condition);
            while (true)
            {
                long cur = Volatile.Read(ref _currentWaiting);
                if (cur <= 0)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _currentWaiting, cur - 1, cur) == cur)
                {
                    return;
                }
            }
        }

        public WaiterMetricsSnapshot Snapshot()
        {
            long waiting = Math.Max(0L, Volatile.Read(ref _currentWaiting));
            long total = Interlocked.Read(ref _totalWaitCount);
            long ticks = Interlocked.Read(ref _cumulativeWaitTicks);
            double ms = (double)ticks * 1000.0 / Stopwatch.Frequency;
            return new WaiterMetricsSnapshot(waiting, total, ms, (KnownWaitCondition)Volatile.Read(ref _lastCondition));
        }
    }

    private sealed class StagePermit(
        long permitId,
        PolicyRevision policyRevision,
        ResourceStageKind stage,
        long reservedBytes,
        RateLimitLease? lease,
        ResourceScopeKey scope,
        bool tracksStageSlot,
        ClusterResourceGovernor owner) : IResourcePermitMetadata
    {
        private RateLimitLease? _lease = lease;
        private int _slotReleased = tracksStageSlot ? 0 : 1;
        private int _disposed;

        public long PermitId { get; } = permitId;
        public PolicyRevision PolicyRevision { get; } = policyRevision;
        public ResourceStageKind Stage { get; } = stage;
        public long ReservedBytes { get; } = reservedBytes;
        public ResourceWaitReason WaitReason => ResourceWaitReason.None;

        public void ReleaseConcurrencyEarly()
        {
            Interlocked.Exchange(ref _lease, null)?.Dispose();
            if (Interlocked.Exchange(ref _slotReleased, 1) == 0)
            {
                owner.ReleaseStageSlot(Stage);
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                ReleaseConcurrencyEarly();
                owner.ReleaseBytesCore(scope, [scope], ReservedBytes);
                owner.NotifyWaiters();
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
