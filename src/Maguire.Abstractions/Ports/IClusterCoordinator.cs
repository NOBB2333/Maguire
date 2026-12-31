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
    /// Registers a worker incarnation, its capabilities, and optional zone label.
    /// </summary>
    ValueTask<WorkerState> RegisterWorkerAsync(
        WorkerIdentity worker,
        IReadOnlyList<SpiderVersionId> pluginVersions,
        CancellationToken ct = default,
        string? zone = null);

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

/// <summary>
/// Result returned by <see cref="IClusterPartitionRebalancer.RebalancePartitionsAsync"/>.
/// </summary>
/// <param name="RebalancedCount">Number of partitions reassigned or renewed onto a new owner/lease.</param>
/// <param name="ActiveWorkerCount">Number of healthy active workers considered during rebalance.</param>
/// <param name="PartitionCount">Total virtual partitions evaluated.</param>
/// <param name="Partitions">Authoritative post-rebalance partition ownership list.</param>
public sealed record ClusterRebalanceResult(
    int RebalancedCount,
    int ActiveWorkerCount,
    int PartitionCount,
    IReadOnlyList<PartitionOwnership> Partitions);

/// <summary>
/// Optional cluster coordinator capability performing deterministic Bounded-Load HRW partition rebalancing.
/// </summary>
public interface IClusterPartitionRebalancer
{
    /// <summary>
    /// Atomically computes and applies deterministic Bounded-Load HRW partition ownership across healthy active workers.
    /// </summary>
    ValueTask<ClusterRebalanceResult> RebalancePartitionsAsync(
        int partitionCount,
        TimeSpan leaseDuration,
        TimeSpan workerStaleThreshold,
        CancellationToken ct = default);
}
