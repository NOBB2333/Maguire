using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Task submission item pairing a durable <see cref="TaskSpec"/> with its exact <see cref="DedupKey"/>.
/// </summary>
/// <param name="Task">Durable task specification.</param>
/// <param name="DedupKey">Exact semantic deduplication key.</param>
public sealed record TaskSubmissionItem(TaskSpec Task, DedupKey DedupKey);

/// <summary>
/// Receipt confirming whether a submitted task was accepted as new or deduplicated against an existing task.
/// </summary>
/// <param name="TaskId">Authoritative task identifier (newly assigned or existing).</param>
/// <param name="DedupKey">Deduplication key.</param>
/// <param name="AcceptedAsNew"><see langword="true"/> if newly admitted; <see langword="false"/> if deduplicated.</param>
/// <param name="ExistingTaskId">Existing task identifier when deduplicated.</param>
public sealed record TaskSubmissionReceipt(
    GlobalTaskId TaskId,
    DedupKey DedupKey,
    bool AcceptedAsNew,
    GlobalTaskId? ExistingTaskId = null);

/// <summary>
/// Worker batch claim request against a specific partition.
/// </summary>
/// <param name="Partition">Target logical partition.</param>
/// <param name="Worker">Claiming worker identity.</param>
/// <param name="MaxBatch">Maximum tasks to claim.</param>
/// <param name="AllowedKinds">Optional filter of task kinds supported by the worker.</param>
/// <param name="RunId">Optional Run filter so single-Run worker loops only claim tasks belonging to the target Run.</param>
/// <param name="AvailablePluginVersions">Optional list of plugin versions loaded on the worker; when non-null, only tasks whose pinned version is loaded are eligible.</param>
public sealed record TaskClaimRequest(
    PartitionId Partition,
    WorkerIdentity Worker,
    int MaxBatch,
    IReadOnlyList<TaskKind>? AllowedKinds = null,
    RunId? RunId = null,
    IReadOnlyList<SpiderVersionId>? AvailablePluginVersions = null);

/// <summary>
/// Claimed task lease returned by <see cref="IFrontierStore.ClaimAsync"/>.
/// </summary>
/// <param name="TaskId">Authoritative task identifier.</param>
/// <param name="AttemptEpoch">Monotonic fencing epoch for this claim.</param>
/// <param name="Spec">Durable task specification.</param>
/// <param name="LeaseExpiresAtUtc">Authoritative lease expiration time in UTC.</param>
/// <param name="RunId">Optional owning Run identifier populated by authoritative stores.</param>
/// <param name="RunGeneration">Optional Run generation fence populated at claim time.</param>
public sealed record LeasedTask(
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    TaskSpec Spec,
    DateTimeOffset LeaseExpiresAtUtc,
    RunId? RunId = null,
    RunGeneration? RunGeneration = null);

/// <summary>
/// Individual lease renewal request entry.
/// </summary>
/// <param name="TaskId">Task identifier.</param>
/// <param name="AttemptEpoch">Active lease epoch held by the worker.</param>
public sealed record LeaseRenewItem(GlobalTaskId TaskId, AttemptEpoch AttemptEpoch);

/// <summary>
/// Per-item lease renewal confirmation.
/// </summary>
/// <param name="TaskId">Task identifier.</param>
/// <param name="AttemptEpoch">Attempt epoch evaluated.</param>
/// <param name="Renewed"><see langword="true"/> if the lease was extended; otherwise <see langword="false"/>.</param>
/// <param name="RejectionReason">Reason when fenced or expired.</param>
public sealed record LeaseRenewResult(
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    bool Renewed,
    string? RejectionReason = null);

/// <summary>
/// Atomic commit batch entry verifying attempt epoch and run generation fences.
/// </summary>
/// <param name="TaskId">Task identifier.</param>
/// <param name="AttemptEpoch">Worker attempt epoch fence.</param>
/// <param name="ExpectedRunGeneration">Expected run generation fence.</param>
/// <param name="Outcome">Attempt outcome and accumulated effects.</param>
/// <param name="IdempotencyKey">Optional caller-supplied idempotency key allowing safe retry replay after post-commit network drops.</param>
public sealed record CommitBatchItem(
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    RunGeneration ExpectedRunGeneration,
    AttemptOutcome Outcome,
    string? IdempotencyKey = null);

/// <summary>
/// Per-item commit confirmation returned by <see cref="IFrontierStore.CommitBatchAsync"/>.
/// </summary>
/// <param name="TaskId">Task identifier.</param>
/// <param name="AttemptEpoch">Attempt epoch evaluated.</param>
/// <param name="Committed"><see langword="true"/> if atomically committed; otherwise <see langword="false"/>.</param>
/// <param name="RejectionReason">Reason when fenced or rejected.</param>
public sealed record CommitItemResult(
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    bool Committed,
    string? RejectionReason = null);

/// <summary>
/// Authoritative Run progress snapshot reporting exact counts and seal status without fabricating percentages when unsealed.
/// </summary>
/// <param name="RunId">Run identifier.</param>
/// <param name="State">Current Run state.</param>
/// <param name="Discovered">Total discovered tasks.</param>
/// <param name="Admitted">Tasks admitted as unique.</param>
/// <param name="Duplicate">Deduplicated submissions.</param>
/// <param name="Ready">Tasks currently ready for claim.</param>
/// <param name="Leased">Tasks currently leased.</param>
/// <param name="Running">Tasks actively executing.</param>
/// <param name="RetryWait">Tasks awaiting retry delay.</param>
/// <param name="Succeeded">Tasks committed as succeeded.</param>
/// <param name="Dead">Tasks in terminal dead state.</param>
/// <param name="Cancelled">Tasks in terminal cancelled state.</param>
/// <param name="Unexpanded">Unexpanded L3 block tasks.</param>
/// <param name="TransferPending">Cross-shard transfers in flight.</param>
/// <param name="IsInputSealed">Whether all external producers and Seed streams have sealed.</param>
/// <param name="OldestWaitingAge">Age of the oldest ready task when present.</param>
/// <param name="ThroughputPerSecond">Observed task completion throughput.</param>
public sealed record RunProgressSnapshot(
    RunId RunId,
    RunState State,
    long Discovered,
    long Admitted,
    long Duplicate,
    long Ready,
    long Leased,
    long Running,
    long RetryWait,
    long Succeeded,
    long Dead,
    long Cancelled,
    long Unexpanded,
    long TransferPending,
    bool IsInputSealed,
    TimeSpan? OldestWaitingAge = null,
    double? ThroughputPerSecond = null);

/// <summary>
/// Point-in-time query projection of an authoritative durable Task.
/// </summary>
/// <param name="TaskId">Authoritative task identifier.</param>
/// <param name="RunId">Owning run identifier.</param>
/// <param name="State">Authoritative task state.</param>
/// <param name="AttemptEpoch">Current attempt fencing epoch.</param>
/// <param name="Spec">Durable task specification.</param>
/// <param name="CreatedAtUtc">UTC creation timestamp.</param>
/// <param name="UpdatedAtUtc">UTC last state update timestamp.</param>
public sealed record TaskQueryRecord(
    GlobalTaskId TaskId,
    RunId RunId,
    TaskState State,
    AttemptEpoch AttemptEpoch,
    TaskSpec Spec,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Authoritative durable task frontier store port (<c>TECHNICAL-SPEC.md</c> §4.2, §5, §8.1).
/// </summary>
public interface IFrontierStore
{
    /// <summary>
    /// Submits a batch of tasks with exact deduplication inside an authoritative transaction.
    /// </summary>
    ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically claims ready tasks from <paramref name="request"/> and advances their <see cref="AttemptEpoch"/>.
    /// </summary>
    ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(
        TaskClaimRequest request,
        TimeSpan leaseDuration,
        CancellationToken ct = default);

    /// <summary>
    /// Renews active leases in batch and returns per-item confirmation.
    /// </summary>
    ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(
        WorkerIdentity worker,
        IReadOnlyList<LeaseRenewItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically verifies attempt/run fences and commits task outcomes, results, child tasks, checkpoints, and outbox events.
    /// </summary>
    ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(
        IReadOnlyList<CommitBatchItem> items,
        CancellationToken ct = default);

    /// <summary>
    /// Releases or records failure for a leased task subject to attempt epoch fencing.
    /// </summary>
    ValueTask<bool> ReleaseOrFailAsync(
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        AttemptOutcome outcome,
        CancellationToken ct = default);

    /// <summary>
    /// Recovers expired leases back to <see cref="TaskState.Ready"/> without decrementing <see cref="AttemptEpoch"/>.
    /// </summary>
    ValueTask<int> RecoverExpiredLeasesAsync(
        DateTimeOffset utcNow,
        int maxBatch,
        CancellationToken ct = default);

    /// <summary>
    /// Queries a single task by its authoritative <see cref="GlobalTaskId"/>.
    /// </summary>
    ValueTask<TaskQueryRecord?> QueryTaskAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default);

    /// <summary>
    /// Computes an authoritative Run progress snapshot.
    /// </summary>
    ValueTask<RunProgressSnapshot?> GetRunProgressAsync(
        RunId runId,
        CancellationToken ct = default);
}
