using System.Globalization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;

namespace Maguire.Coordination.Redis;

/// <summary>
/// Configuration options for <see cref="RedisQuotaAndCacheAdapter"/>.
/// </summary>
public sealed class RedisQuotaOptions
{
    /// <summary>
    /// Gets the Redis Cluster hash-slot tag prefix (defaults to <c>maguire:quota:default</c>).
    /// Every key generated for a domain uses <c>{HashSlotTag}</c> so multi-scope Lua scripts stay in one cluster slot.
    /// </summary>
    public string HashSlotTag { get; init; } = "maguire:quota:default";

    /// <summary>
    /// Gets the Redis Pub/Sub channel name for policy revision wakeups.
    /// </summary>
    public string PolicyNotifyChannel { get; init; } = "maguire:quota:policy-updated";

    /// <summary>
    /// Gets the conservative freeze duration enforced after a detected Redis restart before issuing new grants.
    /// </summary>
    public TimeSpan ConservativeRestartFreezeDuration { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for grant TTLs and conservative recovery windows.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Production Redis/Garnet coordination adapter implementing <see cref="IQuotaGrantAuthority"/> and <see cref="IQuotaPolicyChangeNotifier"/>
/// using single-hash-slot atomic Lua scripts, <see cref="QuotaGrantState.FrozenInFlight"/> on TTL expiry,
/// conservative restart freeze, and Pub/Sub policy change wakeup (<c>TECHNICAL-SPEC.md</c> §11.3, §12.3.4, <c>A01</c>, <c>A05</c>, <c>A08</c>).
/// </summary>
public sealed class RedisQuotaAndCacheAdapter : IQuotaGrantAuthority, IQuotaPolicyChangeNotifier, IQuotaScopeInspector, IAsyncDisposable
{
    private readonly IRedisQuotaDatabase _db;
    private readonly RedisQuotaOptions _options;
    private readonly SemaphoreSlim _subscribeGate = new(1, 1);
    private readonly Lock _nonceGate = new();
    private string? _clusterBootNonce;
    private long _recoveryFreezeUntilUtcTicks = DateTimeOffset.MinValue.UtcTicks;
    private Action<ResourceScopeKey, PolicyRevision>? _policyUpdated;
    private volatile bool _subscribed;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="RedisQuotaAndCacheAdapter"/>.
    /// </summary>
    public RedisQuotaAndCacheAdapter(IRedisQuotaDatabase database, RedisQuotaOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(database);
        _db = database;
        _options = options ?? new RedisQuotaOptions();
        ArgumentException.ThrowIfNullOrWhiteSpace(_options.HashSlotTag);
    }

    /// <inheritdoc />
    public event Action<ResourceScopeKey, PolicyRevision>? PolicyUpdated
    {
        add
        {
            _policyUpdated += value;
            EnsureSubscribed();
        }
        remove
        {
            _policyUpdated -= value;
        }
    }

    /// <summary>
    /// Builds the exact Redis keys passed to the atomic multi-scope Lua script and validates that all keys
    /// share the exact same Redis Cluster hash slot.
    /// </summary>
    public IReadOnlyList<string> BuildAndValidateSingleSlotKeys(
        WorkerId workerId,
        string grantId,
        IReadOnlyList<ResourceScopeKey> scopes)
    {
        ArgumentNullException.ThrowIfNull(scopes);
        string tag = _options.HashSlotTag;
        List<string> keys =
        [
            $"{{{tag}}}:sentinel",
            $"{{{tag}}}:recovery_freeze_until",
            $"{{{tag}}}:fenced:{workerId.Value}",
            $"{{{tag}}}:grant:{grantId}",
            $"{{{tag}}}:grants_active",
            $"{{{tag}}}:worker_grants:{workerId.Value}",
        ];

        foreach (ResourceScopeKey scope in scopes)
        {
            keys.Add($"{{{tag}}}:policy:{(int)scope.Kind}:{scope.ScopeId}");
            keys.Add($"{{{tag}}}:rate:{(int)scope.Kind}:{scope.ScopeId}");
        }

        RedisClusterHashSlotValidator.EnsureSingleHashSlot(keys);
        return keys;
    }

    /// <summary>
    /// Gets the currently observed cluster-wide Redis boot nonce (or <see langword="null"/> before first Redis interaction).
    /// </summary>
    public string? ActiveClusterBootNonce
    {
        get
        {
            using (_nonceGate.EnterScope())
            {
                return _clusterBootNonce;
            }
        }
    }

    /// <summary>
    /// Forces the adapter into conservative recovery freeze mode (e.g., when Redis restart/failover is observed).
    /// </summary>
    public void EnterConservativeRecoveryFreeze(TimeSpan? duration = null)
    {
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        TimeSpan freeze = duration ?? _options.ConservativeRestartFreezeDuration;
        AdvanceLocalFreezeDeadline((now + freeze).UtcTicks);
    }

    /// <summary>
    /// Forces a cluster-wide conservative recovery freeze by writing <c>KEYS[2]</c> (<c>recovery_freeze_until</c>)
    /// directly into Redis and advancing the local freeze deadline.
    /// </summary>
    public async ValueTask EnterConservativeRecoveryFreezeClusterWideAsync(
        TimeSpan? duration = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        TimeSpan freeze = duration ?? _options.ConservativeRestartFreezeDuration;
        AdvanceLocalFreezeDeadline((now + freeze).UtcTicks);
        await _db.SetRecoveryFreezeAsync(
            _options.HashSlotTag,
            $"{{{_options.HashSlotTag}}}:recovery_freeze_until",
            freeze,
            now,
            ct).ConfigureAwait(false);
    }

    private void AdvanceLocalFreezeDeadline(long targetTicks)
    {
        while (true)
        {
            long currentTicks = Interlocked.Read(ref _recoveryFreezeUntilUtcTicks);
            if (targetTicks <= currentTicks)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _recoveryFreezeUntilUtcTicks, targetTicks, currentTicks) == currentTicks)
            {
                return;
            }
        }
    }

    private void UpdateClusterBootNonce(string nonce)
    {
        if (string.IsNullOrEmpty(nonce))
        {
            return;
        }

        using (_nonceGate.EnterScope())
        {
            _clusterBootNonce = nonce;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        string? expectedNonce = ActiveClusterBootNonce;
        (bool healthy, string clusterNonce, DateTimeOffset? freezeUntil) = await _db.EnsureBootNonceAndCheckRestartAsync(
            _options.HashSlotTag,
            $"{{{_options.HashSlotTag}}}:sentinel",
            $"{{{_options.HashSlotTag}}}:recovery_freeze_until",
            expectedNonce,
            _options.ConservativeRestartFreezeDuration,
            isInitializing: string.IsNullOrEmpty(expectedNonce),
            now,
            ct).ConfigureAwait(false);
        UpdateClusterBootNonce(clusterNonce);
        if (!healthy)
        {
            if (freezeUntil.HasValue)
            {
                AdvanceLocalFreezeDeadline(freezeUntil.Value.UtcTicks);
            }
            else
            {
                EnterConservativeRecoveryFreeze();
            }
        }

        ResourcePolicySnapshot snap = await _db.UpsertPolicyAsync(_options.HashSlotTag, policy, now, ct).ConfigureAwait(false);
        await _db.PublishPolicyUpdatedAsync(_options.PolicyNotifyChannel, policy.Scope, policy.Revision, ct)
            .ConfigureAwait(false);
        _policyUpdated?.Invoke(policy.Scope, policy.Revision);
        return snap;
    }

    /// <inheritdoc />
    public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
        _db.GetPolicySnapshotAsync(_options.HashSlotTag, scope, ct);

    /// <inheritdoc />
    public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
        _db.GetScopeOccupancyAsync(_options.HashSlotTag, scope, _options.TimeProvider.GetUtcNow().ToUniversalTime(), ct);

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(ResourceScopeKind? kind = null, CancellationToken ct = default) =>
        _db.ListScopeOccupanciesAsync(_options.HashSlotTag, kind, _options.TimeProvider.GetUtcNow().ToUniversalTime(), ct);

    /// <inheritdoc />
    public async ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (request.RequestedCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "RequestedCount must be positive.");
        }

        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        TimeSpan ttl = request.GrantTtl ?? TimeSpan.FromSeconds(30);
        DateTimeOffset expiresAt = now + ttl;
        string grantId = string.IsNullOrWhiteSpace(request.GrantId)
            ? $"rg-{Guid.NewGuid():N}"
            : request.GrantId.Trim();

        string? expectedNonce = ActiveClusterBootNonce;
        (bool sentinelHealthy, string clusterNonce, DateTimeOffset? clusterFreezeUntil) = await _db.EnsureBootNonceAndCheckRestartAsync(
            _options.HashSlotTag,
            $"{{{_options.HashSlotTag}}}:sentinel",
            $"{{{_options.HashSlotTag}}}:recovery_freeze_until",
            expectedNonce,
            _options.ConservativeRestartFreezeDuration,
            isInitializing: false,
            now,
            ct).ConfigureAwait(false);

        UpdateClusterBootNonce(clusterNonce);
        if (!sentinelHealthy)
        {
            if (clusterFreezeUntil.HasValue)
            {
                AdvanceLocalFreezeDeadline(clusterFreezeUntil.Value.UtcTicks);
            }
            else
            {
                EnterConservativeRecoveryFreeze();
            }
        }

        long freezeTicks = Interlocked.Read(ref _recoveryFreezeUntilUtcTicks);
        if (!sentinelHealthy || now.UtcTicks < freezeTicks)
        {
            TimeSpan retryAfter = freezeTicks > now.UtcTicks
                ? TimeSpan.FromTicks(freezeTicks - now.UtcTicks)
                : _options.ConservativeRestartFreezeDuration;
            return new QuotaGrantReceipt(
                grantId,
                GrantedCount: 0,
                PolicyRevision.Zero,
                ResourceWaitReason.GrantUnavailable,
                expiresAt,
                QuotaGrantState.FrozenInFlight,
                retryAfter);
        }

        // U3-12: Validate scope identifiers and deduplicate ResourceScopeKey entries so no scope is double-charged.
        List<ResourceScopeKey> deduplicatedScopes = new(request.Scopes.Count);
        HashSet<ResourceScopeKey> seenScopes = new(request.Scopes.Count);
        for (int i = 0; i < request.Scopes.Count; i++)
        {
            ResourceScopeKey scope = request.Scopes[i];
            if (scope.ScopeId.Contains('\u001F') || scope.ScopeId.Contains('\0'))
            {
                throw new ArgumentException($"ScopeId '{scope.ScopeId}' contains forbidden control characters.", nameof(request));
            }

            if (seenScopes.Add(scope))
            {
                deduplicatedScopes.Add(scope);
            }
        }

        QuotaGrantRequest effectiveRequest = deduplicatedScopes.Count == request.Scopes.Count
            ? request
            : request with { Scopes = deduplicatedScopes };

        IReadOnlyList<string> keys = BuildAndValidateSingleSlotKeys(effectiveRequest.Worker.WorkerId, grantId, effectiveRequest.Scopes);
        RedisLuaAcquireResult res = await _db.ExecuteAcquireLuaAsync(
            _options.HashSlotTag,
            keys,
            effectiveRequest,
            grantId,
            now,
            expiresAt,
            ct).ConfigureAwait(false);

        if (!res.Acquired &&
            res.WaitReason == ResourceWaitReason.GrantUnavailable &&
            !string.Equals(res.DiagnosticCode, "WORKER_FENCED", StringComparison.Ordinal) &&
            !string.Equals(res.DiagnosticCode, "POLICY_MISSING", StringComparison.Ordinal))
        {
            await EnterConservativeRecoveryFreezeClusterWideAsync(ct: ct).ConfigureAwait(false);
        }

        return new QuotaGrantReceipt(
            grantId,
            res.GrantedCount,
            res.EffectiveMinRevision,
            res.WaitReason,
            expiresAt,
            res.State,
            res.SuggestedRetryDelay,
            res.ScopeRevisions);
    }

    /// <inheritdoc />
    public ValueTask ReturnCreditsAsync(
        string grantId,
        WorkerIdentity worker,
        int completedCount,
        int unusedReturnedCount,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(grantId);
        ArgumentOutOfRangeException.ThrowIfNegative(completedCount);
        ArgumentOutOfRangeException.ThrowIfNegative(unusedReturnedCount);
        return _db.ReturnCreditsAsync(_options.HashSlotTag, grantId.Trim(), worker, completedCount, unusedReturnedCount, ct);
    }

    /// <inheritdoc />
    public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) =>
        _db.SweepExpiredToFrozenAsync(_options.HashSlotTag, utcNow.ToUniversalTime(), ct);

    /// <summary>
    /// Sweeps up to <paramref name="maxBatch"/> expired active grants to <see cref="QuotaGrantState.FrozenInFlight"/>.
    /// </summary>
    public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, int maxBatch, CancellationToken ct = default) =>
        _db.SweepExpiredToFrozenAsync(_options.HashSlotTag, utcNow.ToUniversalTime(), maxBatch, ct);

    /// <inheritdoc />
    public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) =>
        _db.ConfirmWorkerStoppedAsync(_options.HashSlotTag, stoppedWorker, _options.TimeProvider.GetUtcNow().ToUniversalTime(), ct);

    private void EnsureSubscribed()
    {
        if (_subscribed)
        {
            return;
        }

        _ = EnsureSubscribedAsync();
    }

    /// <summary>
    /// Ensures the policy-update Pub/Sub subscription is established once under a serialized gate.
    /// </summary>
    public async ValueTask EnsureSubscribedAsync(CancellationToken ct = default)
    {
        if (_subscribed || Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        await _subscribeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_subscribed || Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            await _db.SubscribePolicyUpdatedAsync(
                _options.PolicyNotifyChannel,
                (scope, rev) => _policyUpdated?.Invoke(scope, rev),
                ct).ConfigureAwait(false);
            _subscribed = true;
        }
        finally
        {
            _subscribeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _db.DisposeAsync().ConfigureAwait(false);
        _subscribeGate.Dispose();
    }
}
