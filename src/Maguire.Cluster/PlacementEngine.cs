using System.IO.Hashing;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Cluster;

/// <summary>
/// Workload placement requirement evaluated by <see cref="PlacementEngine"/> (<c>TECHNICAL-SPEC.md</c> §12.3.3).
/// </summary>
public sealed record PlacementRequirement(
    SpiderVersionId RequiredSpiderVersion,
    IReadOnlySet<string> RequiredCapabilities,
    int RequestedSlots,
    long RequiredMemoryBytes,
    long RequiredDiskBytes,
    string RoutingKey,
    string? PreferredZone = null,
    long MinTelemetrySequence = 0);

/// <summary>
/// Scored worker candidate produced by <see cref="PlacementEngine"/>.
/// </summary>
public sealed record ScoredWorkerCandidate(
    WorkerCapabilityProfile Worker,
    double Score,
    int EffectiveAvailableSlots);

/// <summary>
/// Thread-safe in-memory <see cref="IPlacementReservationStore"/> fallback used in unit tests and single-process hosts.
/// </summary>
public sealed class InMemoryPlacementReservationStore : IPlacementReservationStore
{
    private readonly TimeProvider _timeProvider;
    private readonly Lock _gate = new();
    private readonly Dictionary<string, PlacementReservation> _reservationsById = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PlacementReservation> _reservationsByOperationId = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _operationIdByReservationId = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new <see cref="InMemoryPlacementReservationStore"/>.
    /// </summary>
    public InMemoryPlacementReservationStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public ValueTask<PlacementReservation?> TryReserveCapacityAsync(
        WorkerIdentity worker,
        int workerAvailableSlots,
        int requestedSlots,
        TimeSpan reservationTtl,
        string operationId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(requestedSlots);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(reservationTtl, TimeSpan.Zero);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        string opKey = operationId.Trim();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();

        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);

            if (_reservationsByOperationId.TryGetValue(opKey, out PlacementReservation? existing))
            {
                return ValueTask.FromResult<PlacementReservation?>(existing);
            }

            int reserved = CountReservedSlotsUnsafe(worker);
            if (workerAvailableSlots - reserved < requestedSlots)
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            PlacementReservation reservation = new(
                $"res-{Guid.NewGuid():N}",
                worker,
                requestedSlots,
                now + reservationTtl,
                IsBound: false);

            _reservationsById[reservation.ReservationId] = reservation;
            _reservationsByOperationId[opKey] = reservation;
            _operationIdByReservationId[reservation.ReservationId] = opKey;
            return ValueTask.FromResult<PlacementReservation?>(reservation);
        }
    }

    /// <inheritdoc />
    public ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        string operationId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        string resKey = reservationId.Trim();
        string opKey = operationId.Trim();

        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);

            if (!_reservationsById.TryGetValue(resKey, out PlacementReservation? existing) ||
                !_operationIdByReservationId.TryGetValue(resKey, out string? ownerOpKey) ||
                !string.Equals(ownerOpKey, opKey, StringComparison.Ordinal))
            {
                return ValueTask.FromResult<PlacementReservation?>(null);
            }

            if (existing.IsBound)
            {
                return ValueTask.FromResult<PlacementReservation?>(existing);
            }

            PlacementReservation bound = existing with { IsBound = true };
            _reservationsById[bound.ReservationId] = bound;
            _reservationsByOperationId[ownerOpKey] = bound;
            return ValueTask.FromResult<PlacementReservation?>(bound);
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> ReleaseReservationAsync(string reservationId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);

        string resKey = reservationId.Trim();
        using (_gate.EnterScope())
        {
            if (_reservationsById.Remove(resKey, out _))
            {
                if (_operationIdByReservationId.Remove(resKey, out string? ownerOpKey))
                {
                    _reservationsByOperationId.Remove(ownerOpKey);
                }

                return ValueTask.FromResult(true);
            }

            return ValueTask.FromResult(false);
        }
    }

    /// <inheritdoc />
    public ValueTask<int> SweepExpiredReservationsAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using (_gate.EnterScope())
        {
            return ValueTask.FromResult(SweepExpiredUnsafe(_timeProvider.GetUtcNow().ToUniversalTime()));
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyDictionary<WorkerIdentity, int>> GetActiveReservedSlotsAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);
            Dictionary<WorkerIdentity, int> counts = new();
            foreach (PlacementReservation r in _reservationsById.Values)
            {
                counts[r.Worker] = counts.GetValueOrDefault(r.Worker, 0) + r.ReservedSlots;
            }

            return ValueTask.FromResult<IReadOnlyDictionary<WorkerIdentity, int>>(counts);
        }
    }

    /// <inheritdoc />
    public ValueTask<PlacementReservation?> GetReservationByOperationIdAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);
            return ValueTask.FromResult(
                _reservationsByOperationId.TryGetValue(operationId.Trim(), out PlacementReservation? existing)
                    ? existing
                    : null);
        }
    }

    private int CountReservedSlotsUnsafe(WorkerIdentity worker)
    {
        int total = 0;
        foreach (PlacementReservation r in _reservationsById.Values)
        {
            if (r.Worker == worker)
            {
                total += r.ReservedSlots;
            }
        }

        return total;
    }

    private int SweepExpiredUnsafe(DateTimeOffset now)
    {
        int removed = 0;
        foreach (KeyValuePair<string, PlacementReservation> kv in _reservationsById.ToArray())
        {
            if (!kv.Value.IsBound && kv.Value.ExpiresAtUtc <= now)
            {
                _reservationsById.Remove(kv.Key);
                if (_operationIdByReservationId.Remove(kv.Key, out string? ownerOpKey))
                {
                    _reservationsByOperationId.Remove(ownerOpKey);
                }

                removed++;
            }
        }

        return removed;
    }
}

/// <summary>
/// Distributed worker placement engine implementing <c>Filter → Score → Reserve → Bind</c>
/// with Weighted Rendezvous Hashing top-K selection and TTL-bounded anti-oversubscription reservations
/// backed by an injectable <see cref="IPlacementReservationStore"/> (<c>TECHNICAL-SPEC.md</c> §12.3.3).
/// </summary>
public sealed class PlacementEngine
{
    private readonly IPlacementReservationStore _reservationStore;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _heartbeatTtl;
    private readonly int _topK;

    /// <summary>
    /// Initializes a new <see cref="PlacementEngine"/> using an in-memory reservation store fallback.
    /// </summary>
    public PlacementEngine(
        TimeSpan? heartbeatTtl = null,
        int topK = 3,
        TimeProvider? timeProvider = null)
        : this(
            new InMemoryPlacementReservationStore(timeProvider),
            heartbeatTtl,
            topK,
            timeProvider)
    {
    }

    /// <summary>
    /// Initializes a new <see cref="PlacementEngine"/> backed by an authoritative shared
    /// <see cref="IPlacementReservationStore"/> (e.g., PostgreSQL or SQLite) for multi-coordinator safety.
    /// </summary>
    public PlacementEngine(
        IPlacementReservationStore reservationStore,
        TimeSpan? heartbeatTtl = null,
        int topK = 3,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(reservationStore);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(topK);
        _reservationStore = reservationStore;
        _heartbeatTtl = heartbeatTtl ?? TimeSpan.FromSeconds(15);
        _topK = topK;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Filters eligible healthy workers according to state, heartbeat TTL, plugin version, capabilities,
    /// non-stale telemetry, and effective capacity after subtracting active reservations.
    /// </summary>
    public IReadOnlyList<ScoredWorkerCandidate> FilterAndScore(
        IReadOnlyList<WorkerCapabilityProfile> workers,
        PlacementRequirement requirement)
    {
        EnsureInMemorySyncAllowed();
        return FilterAndScoreAsync(workers, requirement).AsTask().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Asynchronously filters and scores eligible healthy workers against authoritative shared reservations.
    /// </summary>
    public async ValueTask<IReadOnlyList<ScoredWorkerCandidate>> FilterAndScoreAsync(
        IReadOnlyList<WorkerCapabilityProfile> workers,
        PlacementRequirement requirement,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(requirement);

        IReadOnlyDictionary<WorkerIdentity, int> reservedByWorker = await _reservationStore
            .GetActiveReservedSlotsAsync(ct)
            .ConfigureAwait(false);
        return ScoreCandidates(workers, requirement, reservedByWorker, _timeProvider.GetUtcNow().ToUniversalTime(), _topK);
    }

    /// <summary>
    /// Atomically evaluates <c>Filter → Score → Reserve</c> with idempotent <paramref name="operationId"/>
    /// so concurrent coordinators cannot oversubscribe the same worker capacity snapshot.
    /// </summary>
    public PlacementReservation? TryReserve(
        IReadOnlyList<WorkerCapabilityProfile> workers,
        PlacementRequirement requirement,
        TimeSpan reservationTtl,
        string operationId)
    {
        EnsureInMemorySyncAllowed();
        return TryReserveAsync(workers, requirement, reservationTtl, operationId).AsTask().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Asynchronously evaluates <c>Filter → Score → Reserve</c> against the authoritative
    /// <see cref="IPlacementReservationStore"/>, cleanly falling through to the next ranked candidate
    /// when a concurrent Coordinator consumes the top candidate's capacity.
    /// </summary>
    public async ValueTask<PlacementReservation?> TryReserveAsync(
        IReadOnlyList<WorkerCapabilityProfile> workers,
        PlacementRequirement requirement,
        TimeSpan reservationTtl,
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(requirement);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(reservationTtl, TimeSpan.Zero);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        PlacementReservation? existing = await _reservationStore
            .GetReservationByOperationIdAsync(operationId, ct)
            .ConfigureAwait(false);
        if (existing is not null)
        {
            return existing;
        }

        IReadOnlyDictionary<WorkerIdentity, int> reservedByWorker = await _reservationStore
            .GetActiveReservedSlotsAsync(ct)
            .ConfigureAwait(false);
        IReadOnlyList<ScoredWorkerCandidate> ranked = ScoreCandidates(
            workers,
            requirement,
            reservedByWorker,
            _timeProvider.GetUtcNow().ToUniversalTime(),
            limit: int.MaxValue);

        foreach (ScoredWorkerCandidate candidate in ranked)
        {
            PlacementReservation? reservation = await _reservationStore.TryReserveCapacityAsync(
                candidate.Worker.Worker,
                candidate.Worker.AvailableSlots,
                requirement.RequestedSlots,
                reservationTtl,
                operationId,
                ct).ConfigureAwait(false);
            if (reservation is not null)
            {
                return reservation;
            }
        }

        return null;
    }

    /// <summary>
    /// Idempotently binds an unexpired <paramref name="reservationId"/> for <paramref name="operationId"/>.
    /// </summary>
    public PlacementReservation? BindReservation(string reservationId, string operationId)
    {
        EnsureInMemorySyncAllowed();
        return BindReservationAsync(reservationId, operationId).AsTask().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Asynchronously and idempotently binds an unexpired <paramref name="reservationId"/> for <paramref name="operationId"/>.
    /// </summary>
    public ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        string operationId,
        CancellationToken ct = default) =>
        _reservationStore.BindReservationAsync(reservationId, operationId, ct);

    /// <summary>
    /// Releases a reservation when placement is cancelled or execution finishes.
    /// </summary>
    public bool ReleaseReservation(string reservationId)
    {
        EnsureInMemorySyncAllowed();
        return ReleaseReservationAsync(reservationId).AsTask().GetAwaiter().GetResult();
    }

    /// <summary>
    /// Asynchronously releases a reservation when placement is cancelled or execution finishes.
    /// </summary>
    public ValueTask<bool> ReleaseReservationAsync(string reservationId, CancellationToken ct = default) =>
        _reservationStore.ReleaseReservationAsync(reservationId, ct);

    /// <summary>
    /// Removes expired unbound reservations and returns the count swept.
    /// </summary>
    public int SweepExpiredReservations()
    {
        EnsureInMemorySyncAllowed();
        return SweepExpiredReservationsAsync().AsTask().GetAwaiter().GetResult();
    }

    private void EnsureInMemorySyncAllowed()
    {
        if (_reservationStore is not InMemoryPlacementReservationStore)
        {
            throw new InvalidOperationException(
                $"Synchronous PlacementEngine methods are only supported with {nameof(InMemoryPlacementReservationStore)}; " +
                $"use the *Async overloads when backed by '{_reservationStore.GetType().Name}'.");
        }
    }

    /// <summary>
    /// Asynchronously removes expired unbound reservations and returns the count swept.
    /// </summary>
    public ValueTask<int> SweepExpiredReservationsAsync(CancellationToken ct = default) =>
        _reservationStore.SweepExpiredReservationsAsync(ct);

    /// <summary>
    /// Computes Weighted Rendezvous Hashing score combined with real-time slot headroom, locality, and failure penalty.
    /// </summary>
    public static double ComputeRendezvousAndFitnessScore(
        WorkerCapabilityProfile worker,
        int effectiveAvailableSlots,
        PlacementRequirement requirement)
    {
        ArgumentNullException.ThrowIfNull(worker);
        ArgumentNullException.ThrowIfNull(requirement);

        string key = $"{worker.Worker.WorkerId.Value}|{requirement.RoutingKey}";
        ulong hash = XxHash3.HashToUInt64(Encoding.UTF8.GetBytes(key));
        double u = ShardRouter.MapUInt64ToOpenUnitInterval(hash);
        double weight = Math.Max(1.0, effectiveAvailableSlots);
        double rendezvousScore = weight / -Math.Log(u);

        double headroomRatio = Math.Min(1.0, effectiveAvailableSlots / 32.0);
        double zoneBonus = !string.IsNullOrWhiteSpace(requirement.PreferredZone) &&
                           string.Equals(worker.Zone, requirement.PreferredZone, StringComparison.OrdinalIgnoreCase)
            ? 0.25
            : 0.0;
        double failurePenalty = Math.Clamp(worker.FailureRate, 0.0, 1.0) * 0.5;

        return rendezvousScore * (1.0 + headroomRatio * 0.25 + worker.LocalityScore * 0.25 + zoneBonus - failurePenalty);
    }

    private IReadOnlyList<ScoredWorkerCandidate> ScoreCandidates(
        IReadOnlyList<WorkerCapabilityProfile> workers,
        PlacementRequirement requirement,
        IReadOnlyDictionary<WorkerIdentity, int> reservedByWorker,
        DateTimeOffset now,
        int limit)
    {
        List<ScoredWorkerCandidate> eligible = [];
        foreach (WorkerCapabilityProfile w in workers)
        {
            if (w.State != WorkerState.Active)
            {
                continue;
            }

            if ((now - w.LastSeenUtc) > _heartbeatTtl)
            {
                continue;
            }

            if (w.TelemetrySequence < requirement.MinTelemetrySequence)
            {
                continue;
            }

            if (!w.PluginVersions.Contains(requirement.RequiredSpiderVersion))
            {
                continue;
            }

            if (!w.Capabilities.IsSupersetOf(requirement.RequiredCapabilities))
            {
                continue;
            }

            int reserved = reservedByWorker.GetValueOrDefault(w.Worker, 0);
            int effectiveSlots = w.AvailableSlots - reserved;
            if (effectiveSlots < requirement.RequestedSlots)
            {
                continue;
            }

            if (w.AvailableMemoryBytes < requirement.RequiredMemoryBytes ||
                w.AvailableDiskBytes < requirement.RequiredDiskBytes)
            {
                continue;
            }

            double score = ComputeRendezvousAndFitnessScore(w, effectiveSlots, requirement);
            eligible.Add(new ScoredWorkerCandidate(w, score, effectiveSlots));
        }

        eligible.Sort(static (a, b) =>
        {
            int cmp = b.Score.CompareTo(a.Score);
            return cmp != 0
                ? cmp
                : string.CompareOrdinal(a.Worker.Worker.WorkerId.Value, b.Worker.Worker.WorkerId.Value);
        });

        return eligible.Count <= limit ? eligible : eligible.GetRange(0, limit);
    }
}
