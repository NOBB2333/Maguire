using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Virtual bucket migration state within a versioned <see cref="ShardRouteManifest"/> (<c>TECHNICAL-SPEC.md</c> §12.6).
/// </summary>
public enum BucketMigrationState
{
    /// <summary>
    /// Bucket is stably routed to <c>ShardId</c>.
    /// </summary>
    Stable = 0,

    /// <summary>
    /// Bucket is temporarily frozen during ownership drain or migration handoff.
    /// </summary>
    Frozen = 1,

    /// <summary>
    /// Bucket is migrating with dual-check deduplication across old and target shards.
    /// </summary>
    DualCheckMigrating = 2,

    /// <summary>
    /// Migration cutover has been atomically committed.
    /// </summary>
    CutoverCommitted = 3,
}

/// <summary>
/// Virtual bucket mapping entry in a <see cref="ShardRouteManifest"/>.
/// </summary>
/// <param name="BucketId">Virtual bucket identifier (<c>0 .. VirtualBucketCount - 1</c>).</param>
/// <param name="ShardId">Authoritative physical shard identifier.</param>
/// <param name="MigrationState">Current bucket migration state.</param>
/// <param name="TargetShardId">Optional target shard identifier during active migration.</param>
public sealed record ShardRouteEntry(
    int BucketId,
    string ShardId,
    BucketMigrationState MigrationState = BucketMigrationState.Stable,
    string? TargetShardId = null);

/// <summary>
/// Versioned virtual-bucket-to-physical-shard routing manifest (<c>TECHNICAL-SPEC.md</c> §12.3.1, §12.6).
/// </summary>
/// <param name="RouteRevision">Monotonic route manifest revision.</param>
/// <param name="VirtualBucketCount">Configured virtual bucket count (e.g., 1024 or 4096).</param>
/// <param name="Buckets">Mapping from virtual bucket identifier to <see cref="ShardRouteEntry"/>.</param>
/// <param name="UpdatedAtUtc">UTC timestamp when this manifest revision was persisted.</param>
public sealed record ShardRouteManifest(
    long RouteRevision,
    int VirtualBucketCount,
    IReadOnlyDictionary<int, ShardRouteEntry> Buckets,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Durable partition rebalance journal record stored in <c>cluster.rebalance</c> (<c>TECHNICAL-SPEC.md</c> §12.3.2, §12.4, <c>R15</c>).
/// </summary>
/// <param name="OperationId">Unique idempotent rebalance operation identifier.</param>
/// <param name="PartitionId">Target virtual partition identifier.</param>
/// <param name="OldOwner">Previous owning coordinator/worker, if any.</param>
/// <param name="NewOwner">Target new owning coordinator/worker.</param>
/// <param name="OldEpoch">Previous partition <see cref="OwnerEpoch"/>.</param>
/// <param name="NewEpoch">Target monotonic <see cref="OwnerEpoch"/> (<c>OldEpoch + 1</c>).</param>
/// <param name="Phase">Current durable <see cref="RebalancePhase"/>.</param>
/// <param name="CheckpointJson">Optional serialized cursor/ready-ref checkpoint JSON.</param>
/// <param name="UpdatedAtUtc">UTC timestamp of the last persisted transition.</param>
/// <param name="SourceIncarnation">Captured authoritative source worker incarnation (<c>Schema V9</c>).</param>
/// <param name="SourceEpoch">Captured authoritative source partition epoch (<c>Schema V9</c>).</param>
/// <param name="TargetIncarnation">Captured authoritative target worker incarnation (<c>Schema V9</c>).</param>
public sealed record RebalanceOperationRecord(
    string OperationId,
    PartitionId PartitionId,
    WorkerId? OldOwner,
    WorkerId NewOwner,
    OwnerEpoch OldEpoch,
    OwnerEpoch NewEpoch,
    RebalancePhase Phase,
    string? CheckpointJson,
    DateTimeOffset UpdatedAtUtc,
    long SourceIncarnation = 0,
    long SourceEpoch = 0,
    long TargetIncarnation = 0);

/// <summary>
/// Lifecycle status of a durable cross-shard task transfer in <c>frontier.shard_transfer</c>.
/// </summary>
public enum ShardTransferStatus
{
    /// <summary>
    /// Child task transfer has been durably staged on the source shard and awaits target shard commit.
    /// </summary>
    Pending = 0,

    /// <summary>
    /// Target shard has durably accepted the child task and source shard acknowledged completion.
    /// </summary>
    Acknowledged = 1,
}

/// <summary>
/// Durable cross-shard child task transfer record (<c>TECHNICAL-SPEC.md</c> §5.2, §12.6).
/// </summary>
/// <param name="TransferId">Monotonic transfer identifier on the source shard.</param>
/// <param name="RunId">Owning Run identifier.</param>
/// <param name="SourceTaskId">Parent Task identifier on the source shard.</param>
/// <param name="SourceShardId">Source shard identifier.</param>
/// <param name="TargetShardId">Target shard identifier owning <see cref="DedupKey"/>.</param>
/// <param name="TargetPartitionId">Target virtual partition identifier.</param>
/// <param name="Task">Durable child task specification.</param>
/// <param name="DedupKey">Canonical exact deduplication key routed to <paramref name="TargetShardId"/>.</param>
/// <param name="Status">Current transfer lifecycle status.</param>
/// <param name="CreatedAtUtc">UTC creation timestamp.</param>
/// <param name="AcknowledgedAtUtc">UTC acknowledgement timestamp when completed.</param>
public sealed record ShardTransferRecord(
    long TransferId,
    RunId RunId,
    GlobalTaskId SourceTaskId,
    string SourceShardId,
    string TargetShardId,
    PartitionId TargetPartitionId,
    TaskSpec Task,
    DedupKey DedupKey,
    ShardTransferStatus Status,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? AcknowledgedAtUtc = null);

/// <summary>
/// Worker capability, live physical capacity, and health profile evaluated by <c>PlacementEngine</c> (<c>TECHNICAL-SPEC.md</c> §12.3.3).
/// </summary>
/// <param name="Worker">Worker identity (logical id + incarnation).</param>
/// <param name="Zone">Fault-domain or availability zone.</param>
/// <param name="Capabilities">Supported execution capabilities (e.g., <c>http</c>, <c>cpu</c>, <c>asset</c>, <c>browser</c>).</param>
/// <param name="PluginVersions">Loaded pinned spider package versions.</param>
/// <param name="AvailableSlots">Currently unreserved execution slots.</param>
/// <param name="AvailableMemoryBytes">Remaining physical memory headroom in bytes.</param>
/// <param name="AvailableDiskBytes">Remaining local staging disk headroom in bytes.</param>
/// <param name="FailureRate">Observed recent failure rate (<c>0.0 .. 1.0</c>).</param>
/// <param name="LocalityScore">Data/source locality preference score (<c>0.0 .. 1.0</c>).</param>
/// <param name="State">Authoritative <see cref="WorkerState"/>.</param>
/// <param name="LastSeenUtc">UTC timestamp of latest heartbeat.</param>
/// <param name="TelemetrySequence">Monotonic worker telemetry sequence number.</param>
public sealed record WorkerCapabilityProfile(
    WorkerIdentity Worker,
    string Zone,
    IReadOnlySet<string> Capabilities,
    IReadOnlyList<SpiderVersionId> PluginVersions,
    int AvailableSlots,
    long AvailableMemoryBytes,
    long AvailableDiskBytes,
    double FailureRate,
    double LocalityScore,
    WorkerState State,
    DateTimeOffset LastSeenUtc,
    long TelemetrySequence);

/// <summary>
/// TTL-bounded worker capacity reservation preventing multi-coordinator oversubscription (<c>TECHNICAL-SPEC.md</c> §12.3.3).
/// </summary>
/// <param name="ReservationId">Unique reservation identifier.</param>
/// <param name="Worker">Reserved worker identity.</param>
/// <param name="ReservedSlots">Number of slots reserved.</param>
/// <param name="ExpiresAtUtc">UTC expiration timestamp.</param>
/// <param name="IsBound">Whether <c>Bind</c> has committed the reservation.</param>
public sealed record PlacementReservation(
    string ReservationId,
    WorkerIdentity Worker,
    int ReservedSlots,
    DateTimeOffset ExpiresAtUtc,
    bool IsBound);

/// <summary>
/// Durable partition rebalance journal and route manifest persistence port (<c>TECHNICAL-SPEC.md</c> §12.3.2, §12.4, <c>R15</c>).
/// </summary>
public interface IClusterRebalanceStore
{
    /// <summary>
    /// Ensures a partition metadata row exists and returns its current authoritative <see cref="PartitionOwnership"/>.
    /// </summary>
    ValueTask<PartitionOwnership> GetOrInitializePartitionAsync(
        PartitionId partitionId,
        string shardId,
        long routeVersion,
        CancellationToken ct = default);

    /// <summary>
    /// Persists a new rebalance operation in <c>cluster.rebalance</c> idempotently by <c>OperationId</c>.
    /// </summary>
    ValueTask<RebalanceOperationRecord> BeginRebalanceAsync(
        RebalanceOperationRecord operation,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically validates <see cref="RebalanceStateMachine.Transition"/> and advances a rebalance operation,
    /// updating <c>cluster.partition</c> ownership/fencing epoch when transitioning through fence or ownership transfer steps.
    /// </summary>
    ValueTask<RebalanceOperationRecord> AdvanceRebalanceAsync(
        string operationId,
        RebalancePhase expectedFrom,
        RebalancePhase nextPhase,
        string? checkpointJson,
        WorkerId? committedOwner = null,
        OwnerEpoch? expectedEpoch = null,
        OwnerEpoch? newEpoch = null,
        TimeSpan? leaseDuration = null,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a rebalance operation record by identifier.
    /// </summary>
    ValueTask<RebalanceOperationRecord?> GetRebalanceAsync(
        string operationId,
        CancellationToken ct = default);

    /// <summary>
    /// Lists all non-active (in-progress or interrupted) rebalance operations for crash recovery replay.
    /// </summary>
    ValueTask<IReadOnlyList<RebalanceOperationRecord>> ListPendingRebalancesAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the latest persisted <see cref="ShardRouteManifest"/>, if any.
    /// </summary>
    ValueTask<ShardRouteManifest?> GetRouteManifestAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Atomically saves a new <see cref="ShardRouteManifest"/> if the persisted revision equals <paramref name="expectedPreviousRevision"/>.
    /// </summary>
    ValueTask<bool> SaveRouteManifestAsync(
        ShardRouteManifest manifest,
        long expectedPreviousRevision,
        CancellationToken ct = default);
}

/// <summary>
/// Cross-shard durable child task transfer outbox/inbox store port (<c>TECHNICAL-SPEC.md</c> §5.2, §12.6).
/// </summary>
public interface ICrossShardTransferStore
{
    /// <summary>
    /// Atomically stages outgoing cross-shard child task transfers into <c>frontier.shard_transfer</c>.
    /// </summary>
    ValueTask EnqueueOutboxTransfersAsync(
        IReadOnlyList<ShardTransferRecord> transfers,
        CancellationToken ct = default);

    /// <summary>
    /// Reads pending cross-shard transfers awaiting target shard commit.
    /// </summary>
    ValueTask<IReadOnlyList<ShardTransferRecord>> ClaimPendingTransfersAsync(
        int maxBatch,
        CancellationToken ct = default);

    /// <summary>
    /// Marks staged transfers as <see cref="ShardTransferStatus.Acknowledged"/> after target shard durable commit.
    /// </summary>
    ValueTask AcknowledgeTransfersAsync(
        IReadOnlyList<long> transferIds,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently accepts an incoming cross-shard transfer into the target shard's frontier store
    /// using <c>frontier.shard_transfer_inbox</c> and exact deduplication.
    /// </summary>
    ValueTask<TaskSubmissionReceipt> AcceptIncomingTransferAsync(
        ShardTransferRecord transfer,
        CancellationToken ct = default);
}

/// <summary>
/// Partition-epoch fenced frontier claim, commit, and cross-shard transfer commit port (<c>TECHNICAL-SPEC.md</c> §12.3.2, <c>R15</c>).
/// </summary>
public interface IPartitionFencedFrontierStore
{
    /// <summary>
    /// Claims ready tasks ONLY when <c>cluster.partition</c> is actively owned by <paramref name="expectedOwner"/>
    /// at <paramref name="expectedOwnerEpoch"/> with an unexpired partition lease.
    /// </summary>
    ValueTask<IReadOnlyList<LeasedTask>> ClaimFencedAsync(
        TaskClaimRequest request,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        TimeSpan leaseDuration,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically verifies partition ownership/epoch AND task/run fences before committing task outcomes and optional
    /// cross-shard child task transfers.
    /// </summary>
    ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchFencedAsync(
        PartitionId partitionId,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        IReadOnlyList<CommitBatchItem> items,
        IReadOnlyList<ShardTransferRecord>? outgoingTransfers = null,
        CancellationToken ct = default);
}

/// <summary>
/// Authoritative shared multi-coordinator worker capacity reservation store preventing double-booking across
/// concurrent Coordinator processes (<c>TECHNICAL-SPEC.md</c> §12.3.3).
/// </summary>
public interface IPlacementReservationStore
{
    /// <summary>
    /// Atomically verifies that reserving <paramref name="requestedSlots"/> on <paramref name="worker"/> does not exceed
    /// <paramref name="workerAvailableSlots"/> (after sweeping expired unbound reservations) and records an idempotent
    /// reservation keyed by <paramref name="operationId"/>. Returns <see langword="null"/> when capacity is exhausted.
    /// </summary>
    ValueTask<PlacementReservation?> TryReserveCapacityAsync(
        WorkerIdentity worker,
        int workerAvailableSlots,
        int requestedSlots,
        TimeSpan reservationTtl,
        string operationId,
        CancellationToken ct = default);

    /// <summary>
    /// Idempotently binds an unexpired <paramref name="reservationId"/> for <paramref name="operationId"/>.
    /// Returns <see langword="null"/> when the reservation no longer exists or has expired.
    /// </summary>
    ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        string operationId,
        CancellationToken ct = default);

    /// <summary>
    /// Releases a reservation when placement is cancelled or execution completes.
    /// </summary>
    ValueTask<bool> ReleaseReservationAsync(
        string reservationId,
        CancellationToken ct = default);

    /// <summary>
    /// Removes expired unbound reservations and returns the count swept.
    /// </summary>
    ValueTask<int> SweepExpiredReservationsAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Returns active (unexpired or bound) reserved slot counts grouped by <see cref="WorkerIdentity"/>.
    /// </summary>
    ValueTask<IReadOnlyDictionary<WorkerIdentity, int>> GetActiveReservedSlotsAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Looks up an active (unexpired or bound) reservation previously recorded for <paramref name="operationId"/>,
    /// enabling idempotent coordinator replay even when the worker's remaining slots are currently zero.
    /// </summary>
    ValueTask<PlacementReservation?> GetReservationByOperationIdAsync(
        string operationId,
        CancellationToken ct = default);
}
