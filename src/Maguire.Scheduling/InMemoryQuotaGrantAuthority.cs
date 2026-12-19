using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Thread-safe in-memory authoritative implementation of <see cref="IQuotaGrantAuthority"/>
/// matching PostgreSQL grant/freeze/fence/rate-bucket semantics for unit tests and single-node embedded runs.
/// </summary>
public sealed class InMemoryQuotaGrantAuthority : IQuotaGrantAuthority, IQuotaPolicyChangeNotifier, IQuotaScopeInspector
{
    private readonly Lock _gate = new();
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<ResourceScopeKey, PolicyEntry> _policies = new();
    private readonly Dictionary<ResourceScopeKey, RateBucketEntry> _rateBuckets = new();
    private readonly Dictionary<string, long> _fencedWorkers = new(StringComparer.Ordinal);
    private readonly Dictionary<string, GrantEntry> _grants = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new <see cref="InMemoryQuotaGrantAuthority"/>.
    /// </summary>
    public InMemoryQuotaGrantAuthority(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public event Action<ResourceScopeKey, PolicyRevision>? PolicyUpdated;

    /// <inheritdoc />
    public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(
        ResourceQuotaPolicy policy,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(policy);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(policy.MaxConcurrency);
        if (policy.MaxRequestsPerSecond is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), "MaxRequestsPerSecond must be positive when specified.");
        }

        if (policy.MaxBufferedBytes is < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(policy), "MaxBufferedBytes cannot be negative.");
        }

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        ResourcePolicySnapshot snapshot;

        using (_gate.EnterScope())
        {
            int active = 0;
            int frozen = 0;
            if (_policies.TryGetValue(policy.Scope, out PolicyEntry? existing))
            {
                if (policy.Revision.Value < existing.Policy.Revision.Value)
                {
                    throw new InvalidOperationException(
                        $"Cannot apply stale policy revision {policy.Revision} < {existing.Policy.Revision} for scope {policy.Scope}.");
                }

                active = existing.ActiveConcurrency;
                frozen = existing.FrozenConcurrency;
            }

            int occupied = active + frozen;
            PolicyEnforcementState effectiveState = occupied > policy.MaxConcurrency
                ? PolicyEnforcementState.Draining
                : (policy.State == PolicyEnforcementState.Draining
                    ? PolicyEnforcementState.Satisfied
                    : policy.State);

            ResourceQuotaPolicy updatedPolicy = policy with { State = effectiveState };
            _policies[policy.Scope] = new PolicyEntry(updatedPolicy, active, frozen);

            if (policy.MaxRequestsPerSecond is double newRps)
            {
                double newCapacity = Math.Max(1.0, newRps);
                if (_rateBuckets.TryGetValue(policy.Scope, out RateBucketEntry? bucket))
                {
                    double elapsed = Math.Max(0.0, (now - bucket.LastRefillUtc).TotalSeconds);
                    double refilled = Math.Min(bucket.Capacity, bucket.AvailableTokens + (elapsed * bucket.RefillPerSec));
                    bucket.AvailableTokens = Math.Min(newCapacity, refilled);
                    bucket.Capacity = newCapacity;
                    bucket.RefillPerSec = newRps;
                    bucket.LastRefillUtc = now;
                }
                else
                {
                    _rateBuckets[policy.Scope] = new RateBucketEntry(newCapacity, now, newCapacity, newRps);
                }
            }
            else
            {
                _rateBuckets.Remove(policy.Scope);
            }

            int available = Math.Max(0, updatedPolicy.MaxConcurrency - occupied);
            ResourceWaitReason waitReason = available == 0 ? MapLimitWaitReason(policy.Scope.Kind) : ResourceWaitReason.None;
            snapshot = new ResourcePolicySnapshot(updatedPolicy, occupied, available, 0, waitReason);
        }

        PolicyUpdated?.Invoke(policy.Scope, policy.Revision);
        return ValueTask.FromResult(snapshot);
    }

    /// <inheritdoc />
    public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using (_gate.EnterScope())
        {
            if (!_policies.TryGetValue(scope, out PolicyEntry? entry))
            {
                return ValueTask.FromResult<ResourcePolicySnapshot?>(null);
            }

            int occupied = entry.ActiveConcurrency + entry.FrozenConcurrency;
            int available = Math.Max(0, entry.Policy.MaxConcurrency - occupied);
            ResourceWaitReason waitReason = available == 0 ? MapLimitWaitReason(scope.Kind) : ResourceWaitReason.None;
            return ValueTask.FromResult<ResourcePolicySnapshot?>(
                new ResourcePolicySnapshot(entry.Policy, occupied, available, 0, waitReason));
        }
    }

    /// <inheritdoc />
    public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(
        ResourceScopeKey scope,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();

        using (_gate.EnterScope())
        {
            if (!_policies.TryGetValue(scope, out PolicyEntry? entry))
            {
                return ValueTask.FromResult<QuotaScopeOccupancy?>(null);
            }

            double? tokens = null;
            if (_rateBuckets.TryGetValue(scope, out RateBucketEntry? bucket))
            {
                double elapsed = Math.Max(0.0, (now - bucket.LastRefillUtc).TotalSeconds);
                tokens = Math.Min(bucket.Capacity, bucket.AvailableTokens + (elapsed * bucket.RefillPerSec));
            }

            int available = Math.Max(0, entry.Policy.MaxConcurrency - (entry.ActiveConcurrency + entry.FrozenConcurrency));
            return ValueTask.FromResult<QuotaScopeOccupancy?>(new QuotaScopeOccupancy(
                scope,
                entry.Policy.Revision,
                entry.Policy.MaxConcurrency,
                entry.Policy.MaxRequestsPerSecond,
                entry.Policy.MaxBufferedBytes,
                entry.Policy.State,
                entry.ActiveConcurrency,
                entry.FrozenConcurrency,
                available,
                tokens));
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<QuotaScopeOccupancy>> ListScopeOccupanciesAsync(
        ResourceScopeKind? kind = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();

        using (_gate.EnterScope())
        {
            List<QuotaScopeOccupancy> results = new(_policies.Count);
            foreach ((ResourceScopeKey scope, PolicyEntry entry) in _policies)
            {
                if (kind.HasValue && scope.Kind != kind.Value)
                {
                    continue;
                }

                double? tokens = null;
                if (_rateBuckets.TryGetValue(scope, out RateBucketEntry? bucket))
                {
                    double elapsed = Math.Max(0.0, (now - bucket.LastRefillUtc).TotalSeconds);
                    tokens = Math.Min(bucket.Capacity, bucket.AvailableTokens + (elapsed * bucket.RefillPerSec));
                }

                int available = Math.Max(0, entry.Policy.MaxConcurrency - (entry.ActiveConcurrency + entry.FrozenConcurrency));
                results.Add(new QuotaScopeOccupancy(
                    scope,
                    entry.Policy.Revision,
                    entry.Policy.MaxConcurrency,
                    entry.Policy.MaxRequestsPerSecond,
                    entry.Policy.MaxBufferedBytes,
                    entry.Policy.State,
                    entry.ActiveConcurrency,
                    entry.FrozenConcurrency,
                    available,
                    tokens));
            }

            results.Sort(static (a, b) =>
            {
                int cmp = a.Scope.Kind.CompareTo(b.Scope.Kind);
                return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(a.Scope.ScopeId, b.Scope.ScopeId);
            });

            return ValueTask.FromResult<IReadOnlyList<QuotaScopeOccupancy>>(results);
        }
    }

    /// <inheritdoc />
    public ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(
        QuotaGrantRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.RequestedCount);

        List<ResourceScopeKey> canonicalScopes = CanonicalizeScopes(request.Scopes);
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        TimeSpan ttl = request.GrantTtl ?? TimeSpan.FromSeconds(30);
        if (ttl <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "GrantTtl must be positive.");
        }

        DateTimeOffset expiresAt = now.Add(ttl);
        string grantId = string.IsNullOrWhiteSpace(request.GrantId)
            ? $"grant-{Guid.NewGuid():N}"
            : request.GrantId.Trim();

        using (_gate.EnterScope())
        {
            if (_fencedWorkers.TryGetValue(request.Worker.WorkerId.Value, out long maxFenced) &&
                request.Worker.Incarnation <= maxFenced)
            {
                return ValueTask.FromResult(new QuotaGrantReceipt(
                    grantId,
                    0,
                    PolicyRevision.Zero,
                    ResourceWaitReason.GrantUnavailable,
                    expiresAt,
                    QuotaGrantState.ReclaimedAfterFence));
            }

            int grantedCount = request.RequestedCount;
            long minRev = long.MaxValue;
            Dictionary<ResourceScopeKey, PolicyRevision> scopeRevisions = new();
            List<PolicyEntry> matchedPolicies = [];

            foreach (ResourceScopeKey scope in canonicalScopes)
            {
                if (!_policies.TryGetValue(scope, out PolicyEntry? entry))
                {
                    continue;
                }

                matchedPolicies.Add(entry);
                scopeRevisions[scope] = entry.Policy.Revision;
                if (entry.Policy.Revision.Value < minRev)
                {
                    minRev = entry.Policy.Revision.Value;
                }

                int occupied = entry.ActiveConcurrency + entry.FrozenConcurrency;
                int available = entry.Policy.MaxConcurrency - occupied;
                if (entry.Policy.MaxConcurrency == 0 || available <= 0)
                {
                    PolicyRevision rev = minRev == long.MaxValue ? PolicyRevision.Zero : new PolicyRevision(minRev);
                    return ValueTask.FromResult(new QuotaGrantReceipt(
                        grantId,
                        0,
                        rev,
                        MapLimitWaitReason(scope.Kind),
                        expiresAt,
                        QuotaGrantState.Active,
                        TimeSpan.FromMilliseconds(20),
                        scopeRevisions));
                }

                grantedCount = Math.Min(grantedCount, available);
            }

            PolicyRevision effectiveMinRev = minRev == long.MaxValue ? PolicyRevision.Zero : new PolicyRevision(minRev);

            List<(RateBucketEntry Bucket, double Refilled)> matchedBuckets = [];
            if (request.ConsumeRateTokens)
            {
                foreach (ResourceScopeKey scope in canonicalScopes)
                {
                    if (!_rateBuckets.TryGetValue(scope, out RateBucketEntry? bucket))
                    {
                        continue;
                    }

                    double elapsed = Math.Max(0.0, (now - bucket.LastRefillUtc).TotalSeconds);
                    double refilled = Math.Min(bucket.Capacity, bucket.AvailableTokens + (elapsed * bucket.RefillPerSec));
                    int whole = (int)Math.Floor(refilled + 1e-9);

                    if (whole <= 0)
                    {
                        TimeSpan delay = bucket.RefillPerSec > 0
                            ? TimeSpan.FromSeconds(Math.Max(0.005, (1.0 - refilled) / bucket.RefillPerSec))
                            : TimeSpan.FromMilliseconds(50);

                        return ValueTask.FromResult(new QuotaGrantReceipt(
                            grantId,
                            0,
                            effectiveMinRev,
                            ResourceWaitReason.RateLimit,
                            expiresAt,
                            QuotaGrantState.Active,
                            delay,
                            scopeRevisions));
                    }

                    grantedCount = Math.Min(grantedCount, whole);
                    matchedBuckets.Add((bucket, refilled));
                }
            }

            foreach (PolicyEntry entry in matchedPolicies)
            {
                entry.ActiveConcurrency += grantedCount;
            }

            foreach ((RateBucketEntry bucket, double refilled) in matchedBuckets)
            {
                bucket.AvailableTokens = Math.Max(0.0, refilled - grantedCount);
                bucket.LastRefillUtc = now;
            }

            List<ResourceScopeKey> policyScopes = matchedPolicies.Select(static p => p.Policy.Scope).ToList();
            _grants[grantId] = new GrantEntry(
                grantId,
                request.Worker,
                grantedCount,
                expiresAt,
                policyScopes);

            return ValueTask.FromResult(new QuotaGrantReceipt(
                grantId,
                grantedCount,
                effectiveMinRev,
                ResourceWaitReason.None,
                expiresAt,
                QuotaGrantState.Active,
                null,
                scopeRevisions));
        }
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
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegative(completedCount);
        ArgumentOutOfRangeException.ThrowIfNegative(unusedReturnedCount);

        using (_gate.EnterScope())
        {
            if (_fencedWorkers.TryGetValue(worker.WorkerId.Value, out long maxFenced) &&
                worker.Incarnation <= maxFenced)
            {
                return ValueTask.CompletedTask;
            }

            if (!_grants.TryGetValue(grantId.Trim(), out GrantEntry? grant) ||
                grant.Worker != worker ||
                grant.State is QuotaGrantState.ReclaimedAfterFence or QuotaGrantState.Completed)
            {
                return ValueTask.CompletedTask;
            }

            int oldSettled = grant.Completed + grant.ReturnedUnused;
            int newCompleted = Math.Max(grant.Completed, completedCount);
            int newUnused = Math.Max(grant.ReturnedUnused, unusedReturnedCount);

            if (newCompleted + newUnused > grant.Granted)
            {
                newUnused = Math.Max(grant.ReturnedUnused, Math.Min(newUnused, grant.Granted - newCompleted));
                newCompleted = Math.Min(newCompleted, grant.Granted - newUnused);
            }

            int newSettled = newCompleted + newUnused;
            int delta = newSettled - oldSettled;
            QuotaGrantState newState = newSettled >= grant.Granted ? QuotaGrantState.Completed : grant.State;

            if (delta == 0 && newState == grant.State)
            {
                return ValueTask.CompletedTask;
            }

            if (delta > 0)
            {
                bool wasFrozen = grant.State == QuotaGrantState.FrozenInFlight;
                foreach (ResourceScopeKey scope in grant.Scopes)
                {
                    if (_policies.TryGetValue(scope, out PolicyEntry? entry))
                    {
                        if (wasFrozen)
                        {
                            entry.FrozenConcurrency = Math.Max(0, entry.FrozenConcurrency - delta);
                        }
                        else
                        {
                            entry.ActiveConcurrency = Math.Max(0, entry.ActiveConcurrency - delta);
                        }

                        if (entry.Policy.State == PolicyEnforcementState.Draining &&
                            entry.ActiveConcurrency + entry.FrozenConcurrency <= entry.Policy.MaxConcurrency)
                        {
                            entry.Policy = entry.Policy with { State = PolicyEnforcementState.Satisfied };
                        }
                    }
                }
            }

            grant.Completed = newCompleted;
            grant.ReturnedUnused = newUnused;
            grant.State = newState;
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset utc = utcNow.ToUniversalTime();
        int frozenCount = 0;

        using (_gate.EnterScope())
        {
            foreach (GrantEntry grant in _grants.Values)
            {
                if (grant.State != QuotaGrantState.Active || grant.ExpiresAtUtc > utc)
                {
                    continue;
                }

                int unreturned = grant.Granted - (grant.Completed + grant.ReturnedUnused);
                if (unreturned <= 0)
                {
                    grant.State = QuotaGrantState.Completed;
                    continue;
                }

                grant.State = QuotaGrantState.FrozenInFlight;
                frozenCount++;

                foreach (ResourceScopeKey scope in grant.Scopes)
                {
                    if (_policies.TryGetValue(scope, out PolicyEntry? entry))
                    {
                        entry.ActiveConcurrency = Math.Max(0, entry.ActiveConcurrency - unreturned);
                        entry.FrozenConcurrency += unreturned;
                    }
                }
            }
        }

        return ValueTask.FromResult(frozenCount);
    }

    /// <inheritdoc />
    public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        int reclaimed = 0;

        using (_gate.EnterScope())
        {
            string workerKey = stoppedWorker.WorkerId.Value;
            long maxFenced = _fencedWorkers.TryGetValue(workerKey, out long existingFence)
                ? Math.Max(existingFence, stoppedWorker.Incarnation)
                : stoppedWorker.Incarnation;
            _fencedWorkers[workerKey] = maxFenced;

            foreach (GrantEntry grant in _grants.Values)
            {
                if (!string.Equals(grant.Worker.WorkerId.Value, workerKey, StringComparison.Ordinal) ||
                    grant.Worker.Incarnation > maxFenced ||
                    grant.State is not (QuotaGrantState.Active or QuotaGrantState.FrozenInFlight))
                {
                    continue;
                }

                int unreturned = grant.Granted - (grant.Completed + grant.ReturnedUnused);
                if (unreturned > 0)
                {
                    bool wasFrozen = grant.State == QuotaGrantState.FrozenInFlight;
                    foreach (ResourceScopeKey scope in grant.Scopes)
                    {
                        if (_policies.TryGetValue(scope, out PolicyEntry? entry))
                        {
                            if (wasFrozen)
                            {
                                entry.FrozenConcurrency = Math.Max(0, entry.FrozenConcurrency - unreturned);
                            }
                            else
                            {
                                entry.ActiveConcurrency = Math.Max(0, entry.ActiveConcurrency - unreturned);
                            }

                            if (entry.Policy.State == PolicyEnforcementState.Draining &&
                                entry.ActiveConcurrency + entry.FrozenConcurrency <= entry.Policy.MaxConcurrency)
                            {
                                entry.Policy = entry.Policy with { State = PolicyEnforcementState.Satisfied };
                            }
                        }
                    }
                }

                grant.State = QuotaGrantState.ReclaimedAfterFence;
                reclaimed++;
            }
        }

        return ValueTask.FromResult(reclaimed);
    }

    private static List<ResourceScopeKey> CanonicalizeScopes(IReadOnlyList<ResourceScopeKey> scopes)
    {
        List<ResourceScopeKey> list = [.. scopes];
        list.Sort(static (a, b) =>
        {
            int kindCmp = a.Kind.CompareTo(b.Kind);
            return kindCmp != 0 ? kindCmp : StringComparer.Ordinal.Compare(a.ScopeId, b.ScopeId);
        });

        for (int i = list.Count - 1; i > 0; i--)
        {
            if (list[i] == list[i - 1])
            {
                list.RemoveAt(i);
            }
        }

        return list;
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

    private sealed class PolicyEntry(ResourceQuotaPolicy policy, int activeConcurrency, int frozenConcurrency)
    {
        public ResourceQuotaPolicy Policy { get; set; } = policy;
        public int ActiveConcurrency { get; set; } = activeConcurrency;
        public int FrozenConcurrency { get; set; } = frozenConcurrency;
    }

    private sealed class RateBucketEntry(double availableTokens, DateTimeOffset lastRefillUtc, double capacity, double refillPerSec)
    {
        public double AvailableTokens { get; set; } = availableTokens;
        public DateTimeOffset LastRefillUtc { get; set; } = lastRefillUtc;
        public double Capacity { get; set; } = capacity;
        public double RefillPerSec { get; set; } = refillPerSec;
    }

    private sealed class GrantEntry(
        string grantId,
        WorkerIdentity worker,
        int granted,
        DateTimeOffset expiresAtUtc,
        List<ResourceScopeKey> scopes)
    {
        public string GrantId { get; } = grantId;
        public WorkerIdentity Worker { get; } = worker;
        public int Granted { get; } = granted;
        public int Completed { get; set; }
        public int ReturnedUnused { get; set; }
        public QuotaGrantState State { get; set; } = QuotaGrantState.Active;
        public DateTimeOffset ExpiresAtUtc { get; } = expiresAtUtc;
        public List<ResourceScopeKey> Scopes { get; } = scopes;
    }
}
