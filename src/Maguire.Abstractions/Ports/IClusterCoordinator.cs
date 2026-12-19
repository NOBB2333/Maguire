using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Observability;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Authoritative partition lease and rebalance ownership record.
/// </summary>
/// <param name="PartitionId">Virtual partition identifier.</param>
/// <param name="OwnerWorkerId">Current owning worker or coordinator identifier.</param>
/// <param name="OwnerEpoch">Monotonic partition ownership fencing epoch.</param>
/// <param name="LeaseExpiresAtUtc">Lease expiry timestamp in UTC.</param>
/// <param name="Phase">Current rebalance lifecycle phase.</param>
public sealed record PartitionOwnership(
    PartitionId PartitionId,
    WorkerId OwnerWorkerId,
    OwnerEpoch OwnerEpoch,
    DateTimeOffset LeaseExpiresAtUtc,
    RebalancePhase Phase);

/// <summary>
/// Cluster membership, partition lease ownership, and worker heartbeat port (<c>TECHNICAL-SPEC.md</c> §12.3–12.4).
/// </summary>
public interface IClusterCoordinator
{
    /// <summary>
    /// Registers a worker incarnation and its capabilities.
    /// </summary>
    ValueTask<WorkerState> RegisterWorkerAsync(
        WorkerIdentity worker,
        IReadOnlyList<SpiderVersionId> pluginVersions,
        CancellationToken ct = default);

    /// <summary>
    /// Records a worker heartbeat, rejecting stale incarnations.
    /// </summary>
    ValueTask<bool> HeartbeatAsync(
        WorkerIdentity worker,
        long telemetrySequence,
        CancellationToken ct = default);

    /// <summary>
    /// Attempts to acquire partition ownership with monotonic <see cref="OwnerEpoch"/> increment.
    /// </summary>
    ValueTask<PartitionOwnership?> AcquirePartitionAsync(
        PartitionId partitionId,
        WorkerIdentity candidateOwner,
        TimeSpan leaseDuration,
        CancellationToken ct = default);

    /// <summary>
    /// Renews partition ownership if owner and <see cref="OwnerEpoch"/> still match.
    /// </summary>
    ValueTask<PartitionOwnership?> RenewPartitionAsync(
        PartitionId partitionId,
        WorkerIdentity currentOwner,
        OwnerEpoch expectedEpoch,
        TimeSpan leaseExtension,
        CancellationToken ct = default);

    /// <summary>
    /// Lists current partition ownership records.
    /// </summary>
    ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Persists a fenced asynchronous worker activity, plugin status, and resource-sample telemetry report (<c>F04</c>, <c>M01</c>, <c>M02</c>).
    /// Implementations must reject stale incarnations and out-of-order sequences (<c>telemetry_seq &lt; report.TelemetrySequence</c>).
    /// </summary>
    ValueTask<bool> ReportWorkerTelemetryAsync(
        WorkerTelemetryReport report,
        CancellationToken ct = default) => ValueTask.FromResult(false);
}
