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
/// Distributed worker placement engine implementing <c>Filter → Score → Reserve → Bind</c>
/// with Weighted Rendezvous Hashing top-K selection and TTL-bounded anti-oversubscription reservations
/// (<c>TECHNICAL-SPEC.md</c> §12.3.3).
/// </summary>
public sealed class PlacementEngine
{
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _heartbeatTtl;
    private readonly int _topK;
    private readonly Lock _gate = new();
    private readonly Dictionary<string, PlacementReservation> _reservationsById = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PlacementReservation> _reservationsByOperationId = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new <see cref="PlacementEngine"/>.
    /// </summary>
    public PlacementEngine(
        TimeSpan? heartbeatTtl = null,
        int topK = 3,
        TimeProvider? timeProvider = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(topK);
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
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(requirement);

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        List<ScoredWorkerCandidate> eligible = [];

        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);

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

                int reserved = CountReservedSlotsUnsafe(w.Worker);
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
        }

        eligible.Sort(static (a, b) => b.Score.CompareTo(a.Score));
        return eligible.Count <= _topK ? eligible : eligible.GetRange(0, _topK);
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
        ArgumentNullException.ThrowIfNull(workers);
        ArgumentNullException.ThrowIfNull(requirement);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(reservationTtl, TimeSpan.Zero);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        string opKey = operationId.Trim();
        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();

        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);

            if (_reservationsByOperationId.TryGetValue(opKey, out PlacementReservation? existing))
            {
                return existing;
            }

            List<ScoredWorkerCandidate> candidates = [];
            foreach (WorkerCapabilityProfile w in workers)
            {
                if (w.State != WorkerState.Active ||
                    (now - w.LastSeenUtc) > _heartbeatTtl ||
                    w.TelemetrySequence < requirement.MinTelemetrySequence ||
                    !w.PluginVersions.Contains(requirement.RequiredSpiderVersion) ||
                    !w.Capabilities.IsSupersetOf(requirement.RequiredCapabilities) ||
                    w.AvailableMemoryBytes < requirement.RequiredMemoryBytes ||
                    w.AvailableDiskBytes < requirement.RequiredDiskBytes)
                {
                    continue;
                }

                int effectiveSlots = w.AvailableSlots - CountReservedSlotsUnsafe(w.Worker);
                if (effectiveSlots < requirement.RequestedSlots)
                {
                    continue;
                }

                double score = ComputeRendezvousAndFitnessScore(w, effectiveSlots, requirement);
                candidates.Add(new ScoredWorkerCandidate(w, score, effectiveSlots));
            }

            if (candidates.Count == 0)
            {
                return null;
            }

            candidates.Sort(static (a, b) => b.Score.CompareTo(a.Score));
            ScoredWorkerCandidate best = candidates[0];

            PlacementReservation reservation = new(
                $"res-{Guid.NewGuid():N}",
                best.Worker.Worker,
                requirement.RequestedSlots,
                now + reservationTtl,
                IsBound: false);

            _reservationsById[reservation.ReservationId] = reservation;
            _reservationsByOperationId[opKey] = reservation;
            return reservation;
        }
    }

    /// <summary>
    /// Idempotently binds an unexpired <paramref name="reservationId"/> for <paramref name="operationId"/>.
    /// </summary>
    public PlacementReservation? BindReservation(string reservationId, string operationId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        string opKey = operationId.Trim();

        using (_gate.EnterScope())
        {
            SweepExpiredUnsafe(now);

            if (!_reservationsById.TryGetValue(reservationId.Trim(), out PlacementReservation? existing))
            {
                return null;
            }

            if (existing.IsBound)
            {
                return existing;
            }

            PlacementReservation bound = existing with { IsBound = true };
            _reservationsById[bound.ReservationId] = bound;
            _reservationsByOperationId[opKey] = bound;
            return bound;
        }
    }

    /// <summary>
    /// Releases a reservation when placement is cancelled or execution finishes.
    /// </summary>
    public bool ReleaseReservation(string reservationId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        using (_gate.EnterScope())
        {
            if (_reservationsById.Remove(reservationId.Trim(), out PlacementReservation? removed))
            {
                foreach (KeyValuePair<string, PlacementReservation> kv in _reservationsByOperationId.ToArray())
                {
                    if (string.Equals(kv.Value.ReservationId, removed.ReservationId, StringComparison.Ordinal))
                    {
                        _reservationsByOperationId.Remove(kv.Key);
                    }
                }

                return true;
            }

            return false;
        }
    }

    /// <summary>
    /// Removes expired unbound reservations and returns the count swept.
    /// </summary>
    public int SweepExpiredReservations()
    {
        using (_gate.EnterScope())
        {
            return SweepExpiredUnsafe(_timeProvider.GetUtcNow().ToUniversalTime());
        }
    }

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
        ulong hash = XxHash64.HashToUInt64(Encoding.UTF8.GetBytes(key));
        double u = Math.Clamp((hash + 1.0) / (double.CreateChecked(ulong.MaxValue) + 2.0), 1e-12, 1.0 - 1e-12);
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
                removed++;
            }
        }

        if (removed > 0)
        {
            foreach (KeyValuePair<string, PlacementReservation> kv in _reservationsByOperationId.ToArray())
            {
                if (!_reservationsById.ContainsKey(kv.Value.ReservationId))
                {
                    _reservationsByOperationId.Remove(kv.Key);
                }
            }
        }

        return removed;
    }
}
