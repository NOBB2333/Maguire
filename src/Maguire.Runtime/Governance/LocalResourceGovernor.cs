using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Threading.RateLimiting;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;

namespace Maguire.Runtime.Governance;

internal interface IAdmissionMetadataPermit : IResourcePermit
{
    ResourceWaitReason WaitReason { get; }

    void ReleaseConcurrencyEarly();
}

/// <summary>
/// Local in-process <see cref="IResourceGovernor"/> backed by <see cref="ConcurrencyLimiter"/>,
/// <see cref="TokenBucketRateLimiter"/>, and atomic byte-budget accounting across hierarchical and cross-cutting scopes
/// (<c>TECHNICAL-SPEC.md</c> §8.4, <c>08-CONCURRENCY-OPTIONS.md</c>).
/// </summary>
public sealed class LocalResourceGovernor : IResourceGovernor, IResourceGovernorSnapshotProvider, IDisposable
{
    private readonly ConcurrentDictionary<ResourceScopeKey, ScopeState> _scopes = new();
    private readonly ConcurrentDictionary<(ResourceStageKind Stage, ResourceScopeKey Scope), ScopeState> _stageScopes = new();
    private readonly Lock _admissionGate = new();
    private readonly object _waiterLock = new();
    private readonly List<TaskCompletionSource<bool>> _waiters = [];
    private readonly IBrowserSessionTracker? _browserSessionTracker;
    private readonly int[] _stageInUse = new int[6];
    private readonly LocalWaiterCounter[] _stageWaiters =
    [
        new(),
        new(),
        new(),
        new(),
        new(),
        new(),
    ];
    private readonly LocalWaiterCounter _httpWaiters = new();
    private readonly LocalWaiterCounter _byteWaiters = new();
    private long _activeHttpPermits;
    private long _nextPermitId;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="LocalResourceGovernor"/> with optional initial <see cref="ResourceQuotaPolicy"/> policies.
    /// </summary>
    public LocalResourceGovernor(
        IEnumerable<ResourceQuotaPolicy>? initialPolicies = null,
        IBrowserSessionTracker? browserSessionTracker = null)
    {
        _browserSessionTracker = browserSessionTracker;
        if (initialPolicies is not null)
        {
            foreach (ResourceQuotaPolicy policy in initialPolicies)
            {
                ApplyPolicySync(policy);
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

        List<ResourceScopeKey> candidateScopes = BuildHttpScopes(request);
        return await AcquireScopesAsync(
            ResourceStageKind.Http,
            candidateScopes,
            request.EstimatedResponseBytes,
            request.ConsumeRateToken,
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IResourcePermit> AcquireJsSandboxPermitAsync(
        JsSandboxAdmissionRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        List<ResourceScopeKey> candidateScopes = BuildJsScopes(request);
        ResourceScopeKey stageScope = new(ResourceScopeKind.Worker, $"stage:{ResourceStageKind.JsSandbox}");
        LocalWaiterCounter stageWaiter = _stageWaiters[(int)ResourceStageKind.JsSandbox];
        ResourceWaitReason firstObservedWaitReason = ResourceWaitReason.None;
        bool enteredWait = false;
        long waitStart = 0;
        KnownWaitCondition lastCondition = KnownWaitCondition.None;
        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                if (TryAcquireJsScopes(candidateScopes, stageScope, out LocalResourcePermit? permit, out ResourceWaitReason waitReason))
                {
                    if (firstObservedWaitReason != ResourceWaitReason.None && permit is not null)
                    {
                        permit = permit.WithObservedWaitReason(firstObservedWaitReason);
                    }

                    Interlocked.Increment(ref _stageInUse[(int)ResourceStageKind.JsSandbox]);
                    return permit!;
                }

                if (firstObservedWaitReason == ResourceWaitReason.None)
                {
                    firstObservedWaitReason = waitReason;
                }

                lastCondition = waitReason == ResourceWaitReason.WorkerCapacity
                    ? KnownWaitCondition.StageSlot
                    : KnownWaitCondition.QuotaConcurrency;
                if (!enteredWait)
                {
                    enteredWait = true;
                    waitStart = stageWaiter.BeginWait(lastCondition);
                }

                await WaitForCapacitySignalAsync(TimeSpan.FromMilliseconds(20), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            if (enteredWait)
            {
                stageWaiter.EndWait(waitStart, lastCondition);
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

        ResourceScopeKey stageScope = new(ResourceScopeKind.Worker, $"stage:{stage}");
        (ResourceStageKind Stage, ResourceScopeKey Scope)[] candidateStageKeys = scope == stageScope
            ? [(stage, scope)]
            : [(stage, scope), (stage, stageScope)];

        ResourceWaitReason firstObservedWaitReason = ResourceWaitReason.None;
        LocalWaiterCounter stageWaiter = _stageWaiters[(int)stage];
        bool enteredWait = false;
        long waitStart = 0;
        KnownWaitCondition lastCondition = KnownWaitCondition.None;
        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                if (TryAcquireStageScopes(
                    stage,
                    scope,
                    candidateStageKeys,
                    estimatedBytes,
                    out LocalResourcePermit? permit,
                    out ResourceWaitReason waitReason))
                {
                    if (firstObservedWaitReason != ResourceWaitReason.None && permit is not null)
                    {
                        permit = permit.WithObservedWaitReason(firstObservedWaitReason);
                    }

                    Interlocked.Increment(ref _stageInUse[(int)stage]);
                    return permit!;
                }

                if (firstObservedWaitReason == ResourceWaitReason.None)
                {
                    firstObservedWaitReason = waitReason;
                }

                lastCondition = waitReason == ResourceWaitReason.ByteBudget ? KnownWaitCondition.BufferedBytes : KnownWaitCondition.StageSlot;
                if (!enteredWait)
                {
                    enteredWait = true;
                    waitStart = stageWaiter.BeginWait(lastCondition);
                }

                await WaitForCapacitySignalAsync(TimeSpan.FromMilliseconds(20), ct).ConfigureAwait(false);
            }
        }
        finally
        {
            if (enteredWait)
            {
                stageWaiter.EndWait(waitStart, lastCondition);
            }
        }
    }

    /// <inheritdoc />
    public bool TryReserveBytes(
        ResourceScopeKey scope,
        long bytes,
        out IResourcePermit? permit)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);

        using (_admissionGate.EnterScope())
        {
            if (_scopes.TryGetValue(scope, out ScopeState? state))
            {
                if (!state.TryReserveBytes(bytes))
                {
                    permit = null;
                    return false;
                }

                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    state.Policy.Revision,
                    ResourceStageKind.Http,
                    bytes,
                    [new AcquiredScopeReservation(state, HasConcurrency: false, ReservedBytes: bytes, Lease: null)],
                    ResourceWaitReason.None,
                    NotifyWaiters);
                return true;
            }

            permit = new LocalResourcePermit(
                Interlocked.Increment(ref _nextPermitId),
                PolicyRevision.Zero,
                ResourceStageKind.Http,
                bytes,
                Array.Empty<AcquiredScopeReservation>(),
                ResourceWaitReason.None,
                NotifyWaiters);
            return true;
        }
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

                await WaitForCapacitySignalAsync(TimeSpan.FromMilliseconds(25), ct).ConfigureAwait(false);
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
    public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        if (TryResolveExplicitStageScope(scope, out ResourceStageKind stage) &&
            _stageScopes.TryGetValue((stage, scope), out ScopeState? stageState))
        {
            return ValueTask.FromResult<ResourcePolicySnapshot?>(stageState.GetSnapshot());
        }

        if (!_scopes.TryGetValue(scope, out ScopeState? state))
        {
            return ValueTask.FromResult<ResourcePolicySnapshot?>(null);
        }

        return ValueTask.FromResult<ResourcePolicySnapshot?>(state.GetSnapshot());
    }

    /// <inheritdoc />
    public ValueTask<ResourcePolicySnapshot> UpdatePolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        ResourcePolicySnapshot snapshot = ApplyPolicySync(policy);
        NotifyWaiters();
        return ValueTask.FromResult(snapshot);
    }

    /// <inheritdoc />
    public ValueTask<ResourceGovernorSnapshot> GetSnapshotAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        List<ResourceScopeSnapshotEntry> scopeEntries = [];
        long totalBuffered = 0;

        foreach ((_, ScopeState state) in _scopes)
        {
            ResourcePolicySnapshot snap = state.GetSnapshot();
            totalBuffered += snap.CurrentBufferedBytes;
            KnownWaitCondition primaryWait = snap.PrimaryWaitReason switch
            {
                ResourceWaitReason.RateLimit => KnownWaitCondition.QuotaRate,
                ResourceWaitReason.ByteBudget => KnownWaitCondition.BufferedBytes,
                ResourceWaitReason.None => KnownWaitCondition.None,
                _ => KnownWaitCondition.QuotaConcurrency,
            };
            scopeEntries.Add(new ResourceScopeSnapshotEntry(
                snap.Policy.Scope.Kind,
                snap.Policy.Scope.ScopeId,
                snap.Policy.Revision.Value,
                snap.Policy.MaxConcurrency,
                snap.CurrentInFlight,
                snap.CurrentInFlight,
                FrozenConcurrency: 0,
                snap.AvailableConcurrency,
                snap.Policy.MaxRequestsPerSecond,
                AvailableRateTokens: null,
                snap.Policy.MaxBufferedBytes,
                snap.CurrentBufferedBytes,
                snap.Policy.State.ToString(),
                primaryWait,
                Waiters: null));
        }

        scopeEntries.Sort(static (a, b) =>
        {
            int cmp = a.ScopeKind.CompareTo(b.ScopeKind);
            return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });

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

        return ValueTask.FromResult(new ResourceGovernorSnapshot(
            DateTimeOffset.UtcNow,
            Coverage: "complete",
            WorkerId: null,
            WorkerIncarnation: null,
            MaxBufferedBytesPerWorker: null,
            CurrentWorkerBufferedBytes: totalBuffered,
            CachedUnusedCredits: 0,
            Math.Max(0, Volatile.Read(ref _activeHttpPermits)),
            httpWaiters.CurrentWaiting,
            scopeEntries,
            stages,
            _browserSessionTracker?.GetSnapshot(),
            httpWaiters,
            byteWaiters));
    }

    private StageResourceSnapshot BuildStageSnapshot(ResourceStageKind stage)
    {
        ResourceScopeKey stageKey = new(ResourceScopeKind.Worker, $"stage:{stage}");
        int? limit = _stageScopes.TryGetValue((stage, stageKey), out ScopeState? state)
            ? state.Policy.MaxConcurrency
            : null;
        int inUse = Math.Max(0, Volatile.Read(ref _stageInUse[(int)stage]));
        int? available = limit.HasValue ? Math.Max(0, limit.Value - inUse) : null;
        return new StageResourceSnapshot(
            stage,
            limit,
            inUse,
            available,
            _stageWaiters[(int)stage].Snapshot());
    }

    private void OnPermitConcurrencyReleased(ResourceStageKind stage, bool isStageAcquisition)
    {
        if (stage == ResourceStageKind.Http && !isStageAcquisition)
        {
            DecrementNonNegative(ref _activeHttpPermits);
        }
        else if (isStageAcquisition && stage != ResourceStageKind.Http)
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
    }

    private static void DecrementNonNegative(ref long value)
    {
        while (true)
        {
            long cur = Volatile.Read(ref value);
            if (cur <= 0)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref value, cur - 1, cur) == cur)
            {
                return;
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        NotifyWaiters();
        foreach ((_, ScopeState state) in _scopes)
        {
            state.Dispose();
        }

        foreach ((_, ScopeState state) in _stageScopes)
        {
            state.Dispose();
        }

        _scopes.Clear();
        _stageScopes.Clear();
    }

    private ResourcePolicySnapshot ApplyPolicySync(ResourceQuotaPolicy policy)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(policy.MaxConcurrency);
        if (policy.MaxRequestsPerSecond is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), "MaxRequestsPerSecond must be positive when specified.");
        }

        if (policy.MaxBufferedBytes is < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), "MaxBufferedBytes cannot be negative.");
        }

        using (_admissionGate.EnterScope())
        {
            if (TryResolveExplicitStageScope(policy.Scope, out ResourceStageKind stage))
            {
                ScopeState stageState = _stageScopes.GetOrAdd((stage, policy.Scope), static k => new ScopeState(k.Scope));
                return stageState.UpdatePolicy(policy);
            }

            ScopeState state = _scopes.GetOrAdd(policy.Scope, static key => new ScopeState(key));
            return state.UpdatePolicy(policy);
        }
    }

    private static bool TryResolveExplicitStageScope(ResourceScopeKey scope, out ResourceStageKind stage)
    {
        if (scope.Kind == ResourceScopeKind.Worker &&
            scope.ScopeId.StartsWith("stage:", StringComparison.Ordinal) &&
            Enum.TryParse(scope.ScopeId.AsSpan("stage:".Length), ignoreCase: true, out stage) &&
            stage != ResourceStageKind.Http)
        {
            return true;
        }

        stage = ResourceStageKind.Http;
        return false;
    }

    private bool TryAcquireStageScopes(
        ResourceStageKind stage,
        ResourceScopeKey byteScope,
        ReadOnlySpan<(ResourceStageKind Stage, ResourceScopeKey Scope)> candidateStageKeys,
        long estimatedBytes,
        out LocalResourcePermit? permit,
        out ResourceWaitReason waitReason)
    {
        permit = null;
        waitReason = ResourceWaitReason.None;

        using (_admissionGate.EnterScope())
        {
            List<ScopeState> activeStageStates = [];
            foreach ((ResourceStageKind Stage, ResourceScopeKey Scope) key in candidateStageKeys)
            {
                if (_stageScopes.TryGetValue(key, out ScopeState? state))
                {
                    activeStageStates.Add(state);
                }
            }

            ScopeState? byteState = estimatedBytes > 0 && _scopes.TryGetValue(byteScope, out ScopeState? s)
                ? s
                : null;

            if (activeStageStates.Count == 0 && byteState is null)
            {
                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    PolicyRevision.Zero,
                    stage,
                    estimatedBytes,
                    Array.Empty<AcquiredScopeReservation>(),
                    ResourceWaitReason.None,
                    NotifyWaiters,
                    () => OnPermitConcurrencyReleased(stage, isStageAcquisition: true));
                return true;
            }

            activeStageStates.Sort(static (a, b) =>
            {
                int kindCmp = a.Scope.Kind.CompareTo(b.Scope.Kind);
                return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.Scope.ScopeId, b.Scope.ScopeId);
            });

            List<AcquiredScopeReservation> acquired = new(activeStageStates.Count + 1);
            PolicyRevision maxRevision = PolicyRevision.Zero;
            try
            {
                if (byteState is not null)
                {
                    if (!byteState.TryReserveBytes(estimatedBytes))
                    {
                        waitReason = ResourceWaitReason.ByteBudget;
                        return false;
                    }

                    acquired.Add(new AcquiredScopeReservation(byteState, HasConcurrency: false, ReservedBytes: estimatedBytes, Lease: null));
                }

                foreach (ScopeState state in activeStageStates)
                {
                    if (state.Policy.Revision.Value > maxRevision.Value)
                    {
                        maxRevision = state.Policy.Revision;
                    }

                    if (!state.TryAcquireConcurrencyAndBytes(bytes: 0, out RateLimitLease? lease, out ResourceWaitReason scopeWait))
                    {
                        waitReason = scopeWait;
                        RollbackAcquired(acquired);
                        return false;
                    }

                    acquired.Add(new AcquiredScopeReservation(state, HasConcurrency: true, ReservedBytes: 0, Lease: lease));
                }

                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    maxRevision,
                    stage,
                    estimatedBytes,
                    acquired.ToArray(),
                    ResourceWaitReason.None,
                    NotifyWaiters,
                    () => OnPermitConcurrencyReleased(stage, isStageAcquisition: true));
                return true;
            }
            catch
            {
                RollbackAcquired(acquired);
                throw;
            }
        }
    }

    private async ValueTask<IResourcePermit> AcquireScopesAsync(
        ResourceStageKind stage,
        IReadOnlyList<ResourceScopeKey> candidateScopes,
        long estimatedBytes,
        bool consumeRateToken,
        CancellationToken ct)
    {
        ResourceWaitReason firstObservedWaitReason = ResourceWaitReason.None;
        LocalWaiterCounter? enteredCounter = null;
        long waitStart = 0;
        KnownWaitCondition lastCondition = KnownWaitCondition.None;
        try
        {
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                if (TryAcquireAllScopes(
                    stage,
                    candidateScopes,
                    estimatedBytes,
                    consumeRateToken,
                    out LocalResourcePermit? permit,
                    out ResourceWaitReason waitReason,
                    out TimeSpan retryDelay))
                {
                    if (firstObservedWaitReason != ResourceWaitReason.None && permit is not null)
                    {
                        permit = permit.WithObservedWaitReason(firstObservedWaitReason);
                    }

                    Interlocked.Increment(ref _activeHttpPermits);
                    return permit!;
                }

                if (firstObservedWaitReason == ResourceWaitReason.None)
                {
                    firstObservedWaitReason = waitReason;
                }

                lastCondition = waitReason switch
                {
                    ResourceWaitReason.RateLimit => KnownWaitCondition.QuotaRate,
                    ResourceWaitReason.ByteBudget => KnownWaitCondition.BufferedBytes,
                    _ => KnownWaitCondition.QuotaConcurrency,
                };
                LocalWaiterCounter targetCounter = lastCondition == KnownWaitCondition.BufferedBytes ? _byteWaiters : _httpWaiters;
                if (enteredCounter is null)
                {
                    enteredCounter = targetCounter;
                    waitStart = enteredCounter.BeginWait(lastCondition);
                }
                else if (!ReferenceEquals(enteredCounter, targetCounter))
                {
                    enteredCounter.EndWait(waitStart, lastCondition);
                    enteredCounter = targetCounter;
                    waitStart = enteredCounter.BeginWait(lastCondition);
                }

                await WaitForCapacitySignalAsync(retryDelay, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            enteredCounter?.EndWait(waitStart, lastCondition);
        }
    }

    private bool TryAcquireAllScopes(
        ResourceStageKind stage,
        IReadOnlyList<ResourceScopeKey> candidateScopes,
        long estimatedBytes,
        bool consumeRateToken,
        out LocalResourcePermit? permit,
        out ResourceWaitReason waitReason,
        out TimeSpan retryDelay)
    {
        permit = null;
        waitReason = ResourceWaitReason.None;
        retryDelay = TimeSpan.FromMilliseconds(20);

        using (_admissionGate.EnterScope())
        {
            List<ScopeState> activeStates = [];
            foreach (ResourceScopeKey key in candidateScopes)
            {
                if (_scopes.TryGetValue(key, out ScopeState? state))
                {
                    activeStates.Add(state);
                }
            }

            if (activeStates.Count == 0)
            {
                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    PolicyRevision.Zero,
                    stage,
                    estimatedBytes,
                    Array.Empty<AcquiredScopeReservation>(),
                    ResourceWaitReason.None,
                    NotifyWaiters,
                    () => OnPermitConcurrencyReleased(stage, isStageAcquisition: false));
                return true;
            }

            // Canonical ordering avoids any lock-order inversion across scopes.
            activeStates.Sort(static (a, b) =>
            {
                int kindCmp = a.Scope.Kind.CompareTo(b.Scope.Kind);
                return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.Scope.ScopeId, b.Scope.ScopeId);
            });

            List<AcquiredScopeReservation> acquired = new(activeStates.Count);
            PolicyRevision maxRevision = PolicyRevision.Zero;

            try
            {
                foreach (ScopeState state in activeStates)
                {
                    if (state.Policy.Revision.Value > maxRevision.Value)
                    {
                        maxRevision = state.Policy.Revision;
                    }

                    if (!state.TryAcquireConcurrencyAndBytes(estimatedBytes, out RateLimitLease? lease, out ResourceWaitReason scopeWait))
                    {
                        waitReason = scopeWait;
                        RollbackAcquired(acquired);
                        return false;
                    }

                    acquired.Add(new AcquiredScopeReservation(state, HasConcurrency: true, ReservedBytes: estimatedBytes, Lease: lease));
                }

                if (consumeRateToken)
                {
                    foreach (ScopeState state in activeStates)
                    {
                        if (!state.TryAcquireRateToken(out TimeSpan suggestedDelay))
                        {
                            waitReason = ResourceWaitReason.RateLimit;
                            retryDelay = suggestedDelay > TimeSpan.Zero ? suggestedDelay : TimeSpan.FromMilliseconds(15);
                            RollbackAcquired(acquired);
                            return false;
                        }
                    }
                }

                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    maxRevision,
                    stage,
                    estimatedBytes,
                    acquired.ToArray(),
                    ResourceWaitReason.None,
                    NotifyWaiters,
                    () => OnPermitConcurrencyReleased(stage, isStageAcquisition: false));
                return true;
            }
            catch
            {
                RollbackAcquired(acquired);
                throw;
            }
        }
    }

    private static void RollbackAcquired(List<AcquiredScopeReservation> acquired)
    {
        for (int i = acquired.Count - 1; i >= 0; i--)
        {
            acquired[i].ReleaseAll();
        }
    }

    private async Task WaitForCapacitySignalAsync(TimeSpan timeout, CancellationToken ct)
    {
        TaskCompletionSource<bool> tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_waiterLock)
        {
            _waiters.Add(tcs);
        }

        try
        {
            Task delayTask = Task.Delay(timeout, ct);
            await Task.WhenAny(tcs.Task, delayTask).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
        }
        finally
        {
            lock (_waiterLock)
            {
                _waiters.Remove(tcs);
            }
        }
    }

    private void NotifyWaiters()
    {
        TaskCompletionSource<bool>[] snapshot;
        lock (_waiterLock)
        {
            if (_waiters.Count == 0)
            {
                return;
            }

            snapshot = _waiters.ToArray();
            _waiters.Clear();
        }

        foreach (TaskCompletionSource<bool> waiter in snapshot)
        {
            waiter.TrySetResult(true);
        }
    }

    private bool TryAcquireJsScopes(
        IReadOnlyList<ResourceScopeKey> candidateScopes,
        ResourceScopeKey stageScope,
        out LocalResourcePermit? permit,
        out ResourceWaitReason waitReason)
    {
        permit = null;
        waitReason = ResourceWaitReason.None;

        using (_admissionGate.EnterScope())
        {
            List<ScopeState> activeStates = [];
            foreach (ResourceScopeKey key in candidateScopes)
            {
                if (_scopes.TryGetValue(key, out ScopeState? state))
                {
                    activeStates.Add(state);
                }
            }

            if (_stageScopes.TryGetValue((ResourceStageKind.JsSandbox, stageScope), out ScopeState? stageState))
            {
                activeStates.Add(stageState);
            }

            if (activeStates.Count == 0)
            {
                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    PolicyRevision.Zero,
                    ResourceStageKind.JsSandbox,
                    0,
                    Array.Empty<AcquiredScopeReservation>(),
                    ResourceWaitReason.None,
                    NotifyWaiters,
                    () => OnPermitConcurrencyReleased(ResourceStageKind.JsSandbox, isStageAcquisition: true));
                return true;
            }

            activeStates.Sort(static (a, b) =>
            {
                int kindCmp = a.Scope.Kind.CompareTo(b.Scope.Kind);
                return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.Scope.ScopeId, b.Scope.ScopeId);
            });

            List<AcquiredScopeReservation> acquired = new(activeStates.Count);
            PolicyRevision maxRevision = PolicyRevision.Zero;
            try
            {
                foreach (ScopeState state in activeStates)
                {
                    if (state.Policy.Revision.Value > maxRevision.Value)
                    {
                        maxRevision = state.Policy.Revision;
                    }

                    if (!state.TryAcquireConcurrencyAndBytes(bytes: 0, out RateLimitLease? lease, out ResourceWaitReason scopeWait))
                    {
                        waitReason = scopeWait;
                        RollbackAcquired(acquired);
                        return false;
                    }

                    acquired.Add(new AcquiredScopeReservation(state, HasConcurrency: true, ReservedBytes: 0, Lease: lease));
                }

                permit = new LocalResourcePermit(
                    Interlocked.Increment(ref _nextPermitId),
                    maxRevision,
                    ResourceStageKind.JsSandbox,
                    0,
                    acquired.ToArray(),
                    ResourceWaitReason.None,
                    NotifyWaiters,
                    () => OnPermitConcurrencyReleased(ResourceStageKind.JsSandbox, isStageAcquisition: true));
                return true;
            }
            catch
            {
                RollbackAcquired(acquired);
                throw;
            }
        }
    }

    private static List<ResourceScopeKey> BuildJsScopes(JsSandboxAdmissionRequest request)
    {
        string tenantId = request.TenantId.Value;
        string solutionId = request.SolutionId.Value;
        string spiderId = request.SpiderId.Value;
        string runIdStr = request.RunId.Value.ToString(CultureInfo.InvariantCulture);

        return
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
    }

    private static List<ResourceScopeKey> BuildHttpScopes(HttpAdmissionRequest request)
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
            new ResourceScopeKey(ResourceScopeKind.Worker, $"stage:{ResourceStageKind.Http}"),
        };

        if (request.Target.AllowedOrigin is not null)
        {
            scopes.Add(new ResourceScopeKey(ResourceScopeKind.Domain, request.Target.AllowedOrigin.Host));
        }

        return scopes;
    }

    private static ResourceWaitReason MapLimitWaitReason(ResourceScopeKind kind) => kind switch
    {
        ResourceScopeKind.Global => ResourceWaitReason.GlobalLimit,
        ResourceScopeKind.Tenant => ResourceWaitReason.TenantLimit,
        ResourceScopeKind.Solution => ResourceWaitReason.SolutionLimit,
        ResourceScopeKind.Spider => ResourceWaitReason.SpiderLimit,
        ResourceScopeKind.Run => ResourceWaitReason.RunLimit,
        ResourceScopeKind.Source => ResourceWaitReason.SourceLimit,
        ResourceScopeKind.Domain => ResourceWaitReason.DomainLimit,
        ResourceScopeKind.Ip => ResourceWaitReason.IpLimit,
        ResourceScopeKind.Worker => ResourceWaitReason.WorkerCapacity,
        _ => ResourceWaitReason.WorkerCapacity,
    };

    private sealed class ScopeState : IDisposable
    {
        private readonly Lock _policyGate = new();
        private ResourceQuotaPolicy _policy;
        private ConcurrencyLimiter? _concurrencyLimiter;
        private TokenBucketRateLimiter? _rateLimiter;
        private int _inFlight;
        private long _bufferedBytes;

        public ScopeState(ResourceScopeKey scope)
        {
            Scope = scope;
            _policy = new ResourceQuotaPolicy(scope, PolicyRevision.Zero, int.MaxValue, null, null, PolicyEnforcementState.Applied);
        }

        public ResourceScopeKey Scope { get; }

        public ResourceQuotaPolicy Policy
        {
            get
            {
                using (_policyGate.EnterScope())
                {
                    return _policy;
                }
            }
        }

        public ResourcePolicySnapshot UpdatePolicy(ResourceQuotaPolicy incoming)
        {
            ConcurrencyLimiter? oldConcurrency;
            TokenBucketRateLimiter? oldRate;
            ResourcePolicySnapshot snapshot;

            using (_policyGate.EnterScope())
            {
                if (incoming.Revision.Value < _policy.Revision.Value)
                {
                    throw new InvalidOperationException(
                        $"Cannot apply stale policy revision {incoming.Revision} < {_policy.Revision} for scope {Scope}.");
                }

                int currentInFlight = Volatile.Read(ref _inFlight);
                PolicyEnforcementState effectiveState = currentInFlight > incoming.MaxConcurrency
                    ? PolicyEnforcementState.Draining
                    : (incoming.State == PolicyEnforcementState.Draining
                        ? PolicyEnforcementState.Satisfied
                        : incoming.State);

                ResourceQuotaPolicy updated = incoming with { State = effectiveState };
                _policy = updated;

                oldConcurrency = _concurrencyLimiter;
                _concurrencyLimiter = updated.MaxConcurrency > 0
                    ? new ConcurrencyLimiter(new ConcurrencyLimiterOptions
                    {
                        PermitLimit = updated.MaxConcurrency,
                        QueueLimit = 0,
                        QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                    })
                    : null;

                oldRate = _rateLimiter;
                _rateLimiter = updated.MaxRequestsPerSecond is double rps
                    ? CreateTokenBucketLimiter(rps)
                    : null;

                snapshot = BuildSnapshotLocked(updated);
            }

            oldConcurrency?.Dispose();
            oldRate?.Dispose();
            return snapshot;
        }

        public bool TryAcquireConcurrencyAndBytes(
            long bytes,
            out RateLimitLease? concurrencyLease,
            out ResourceWaitReason waitReason)
        {
            concurrencyLease = null;
            waitReason = ResourceWaitReason.None;

            using (_policyGate.EnterScope())
            {
                ResourceQuotaPolicy policy = _policy;
                if (policy.MaxConcurrency == 0)
                {
                    waitReason = MapLimitWaitReason(Scope.Kind);
                    return false;
                }

                if (Volatile.Read(ref _inFlight) >= policy.MaxConcurrency)
                {
                    waitReason = MapLimitWaitReason(Scope.Kind);
                    return false;
                }

                if (policy.MaxBufferedBytes is long maxBytes &&
                    Volatile.Read(ref _bufferedBytes) + bytes > maxBytes)
                {
                    waitReason = ResourceWaitReason.ByteBudget;
                    return false;
                }

                if (_concurrencyLimiter is not null)
                {
                    RateLimitLease lease = _concurrencyLimiter.AttemptAcquire(1);
                    if (!lease.IsAcquired)
                    {
                        lease.Dispose();
                        waitReason = MapLimitWaitReason(Scope.Kind);
                        return false;
                    }

                    concurrencyLease = lease;
                }

                Interlocked.Increment(ref _inFlight);
                if (bytes > 0)
                {
                    Interlocked.Add(ref _bufferedBytes, bytes);
                }

                return true;
            }
        }

        public bool TryReserveBytes(long bytes)
        {
            using (_policyGate.EnterScope())
            {
                ResourceQuotaPolicy policy = _policy;
                if (policy.MaxBufferedBytes is long maxBytes &&
                    Volatile.Read(ref _bufferedBytes) + bytes > maxBytes)
                {
                    return false;
                }

                if (bytes > 0)
                {
                    Interlocked.Add(ref _bufferedBytes, bytes);
                }

                return true;
            }
        }

        public bool TryAcquireRateToken(out TimeSpan retryAfter)
        {
            retryAfter = TimeSpan.Zero;
            using (_policyGate.EnterScope())
            {
                TokenBucketRateLimiter? limiter = _rateLimiter;
                if (limiter is null)
                {
                    return true;
                }

                using RateLimitLease lease = limiter.AttemptAcquire(1);
                if (lease.IsAcquired)
                {
                    return true;
                }

                if (lease.TryGetMetadata(MetadataName.RetryAfter, out TimeSpan suggested))
                {
                    retryAfter = suggested;
                }

                return false;
            }
        }

        public void ReleaseConcurrency(RateLimitLease? lease)
        {
            lease?.Dispose();
            using (_policyGate.EnterScope())
            {
                int remaining = Interlocked.Decrement(ref _inFlight);
                if (remaining <= _policy.MaxConcurrency && _policy.State == PolicyEnforcementState.Draining)
                {
                    _policy = _policy with { State = PolicyEnforcementState.Satisfied };
                }
            }
        }

        public void ReleaseBytes(long bytes)
        {
            if (bytes > 0)
            {
                Interlocked.Add(ref _bufferedBytes, -bytes);
            }
        }

        public ResourcePolicySnapshot GetSnapshot()
        {
            using (_policyGate.EnterScope())
            {
                return BuildSnapshotLocked(_policy);
            }
        }

        private ResourcePolicySnapshot BuildSnapshotLocked(ResourceQuotaPolicy policy)
        {
            int inFlight = Volatile.Read(ref _inFlight);
            long buffered = Volatile.Read(ref _bufferedBytes);
            int available = Math.Max(0, policy.MaxConcurrency - inFlight);

            ResourceWaitReason primaryWait = available == 0
                ? MapLimitWaitReason(Scope.Kind)
                : (policy.MaxBufferedBytes is long max && buffered >= max
                    ? ResourceWaitReason.ByteBudget
                    : ResourceWaitReason.None);

            return new ResourcePolicySnapshot(policy, inFlight, available, buffered, primaryWait);
        }

        public void Dispose()
        {
            ConcurrencyLimiter? concurrency;
            TokenBucketRateLimiter? rate;
            using (_policyGate.EnterScope())
            {
                concurrency = _concurrencyLimiter;
                _concurrencyLimiter = null;
                rate = _rateLimiter;
                _rateLimiter = null;
            }

            concurrency?.Dispose();
            rate?.Dispose();
        }

        private static TokenBucketRateLimiter CreateTokenBucketLimiter(double rps)
        {
            int tokenLimit = Math.Max(1, (int)Math.Ceiling(rps));
            int tokensPerPeriod = rps >= 10.0 ? Math.Max(1, (int)Math.Round(rps / 10.0)) : 1;
            double periodSeconds = tokensPerPeriod / rps;
            TimeSpan period = TimeSpan.FromTicks(Math.Max(TimeSpan.TicksPerMillisecond, (long)(periodSeconds * TimeSpan.TicksPerSecond)));

            return new TokenBucketRateLimiter(new TokenBucketRateLimiterOptions
            {
                TokenLimit = tokenLimit,
                TokensPerPeriod = tokensPerPeriod,
                ReplenishmentPeriod = period,
                AutoReplenishment = true,
                QueueLimit = 0,
                QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
            });
        }
    }

    private sealed class AcquiredScopeReservation
    {
        private readonly ScopeState _state;
        private RateLimitLease? _lease;
        private int _concurrencyReleased;
        private int _bytesReleased;

        public AcquiredScopeReservation(ScopeState state, bool HasConcurrency, long ReservedBytes, RateLimitLease? Lease)
        {
            _state = state;
            this.HasConcurrency = HasConcurrency;
            this.ReservedBytes = ReservedBytes;
            _lease = Lease;
            if (!HasConcurrency)
            {
                _concurrencyReleased = 1;
            }
        }

        public bool HasConcurrency { get; }
        public long ReservedBytes { get; }

        public void ReleaseConcurrency()
        {
            if (Interlocked.Exchange(ref _concurrencyReleased, 1) == 0)
            {
                RateLimitLease? lease = Interlocked.Exchange(ref _lease, null);
                _state.ReleaseConcurrency(lease);
            }
        }

        public void ReleaseBytes()
        {
            if (Interlocked.Exchange(ref _bytesReleased, 1) == 0)
            {
                _state.ReleaseBytes(ReservedBytes);
            }
        }

        public void ReleaseAll()
        {
            ReleaseConcurrency();
            ReleaseBytes();
        }
    }

    private sealed class LocalWaiterCounter
    {
        private long _currentWaiting;
        private long _totalWaitCount;
        private long _cumulativeWaitTicks;
        private int _lastCondition;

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
            DecrementNonNegative(ref _currentWaiting);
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

    private sealed class LocalResourcePermit : IAdmissionMetadataPermit
    {
        private readonly AcquiredScopeReservation[] _reservations;
        private readonly Action _notifyWaiters;
        private readonly Action? _onConcurrencyReleased;
        private int _concurrencyCallbackFired;
        private int _disposed;

        public LocalResourcePermit(
            long permitId,
            PolicyRevision policyRevision,
            ResourceStageKind stage,
            long reservedBytes,
            AcquiredScopeReservation[] reservations,
            ResourceWaitReason waitReason,
            Action notifyWaiters,
            Action? onConcurrencyReleased = null)
        {
            PermitId = permitId;
            PolicyRevision = policyRevision;
            Stage = stage;
            ReservedBytes = reservedBytes;
            _reservations = reservations;
            WaitReason = waitReason;
            _notifyWaiters = notifyWaiters;
            _onConcurrencyReleased = onConcurrencyReleased;
        }

        public long PermitId { get; }
        public PolicyRevision PolicyRevision { get; }
        public ResourceStageKind Stage { get; }
        public long ReservedBytes { get; }
        public ResourceWaitReason WaitReason { get; }

        public LocalResourcePermit WithObservedWaitReason(ResourceWaitReason reason) =>
            new(PermitId, PolicyRevision, Stage, ReservedBytes, _reservations, reason, _notifyWaiters, _onConcurrencyReleased);

        public void ReleaseConcurrencyEarly()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            foreach (AcquiredScopeReservation reservation in _reservations)
            {
                reservation.ReleaseConcurrency();
            }

            if (Interlocked.Exchange(ref _concurrencyCallbackFired, 1) == 0)
            {
                _onConcurrencyReleased?.Invoke();
            }

            _notifyWaiters();
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                for (int i = _reservations.Length - 1; i >= 0; i--)
                {
                    _reservations[i].ReleaseAll();
                }

                if (Interlocked.Exchange(ref _concurrencyCallbackFired, 1) == 0)
                {
                    _onConcurrencyReleased?.Invoke();
                }

                _notifyWaiters();
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
