using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Exception thrown when an idempotent operation is retried with the same <c>Idempotency-Key</c>
/// but a conflicting request payload digest (<c>TECHNICAL-SPEC.md</c> §13.1, <c>09-OPERATION-API.md</c>).
/// </summary>
public sealed class IdempotencyConflictException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="IdempotencyConflictException"/>.
    /// </summary>
    public IdempotencyConflictException(string idempotencyKey, string? existingResourceId = null, string? message = null)
        : base(message ?? $"Idempotency-Key '{idempotencyKey}' was previously used with a different request payload.")
    {
        IdempotencyKey = idempotencyKey;
        ExistingResourceId = existingResourceId;
    }

    /// <summary>
    /// Gets the conflicting idempotency key.
    /// </summary>
    public string IdempotencyKey { get; }

    /// <summary>
    /// Gets the existing resource identifier bound to the original request payload, when known.
    /// </summary>
    public string? ExistingResourceId { get; }
}

/// <summary>
/// Lifecycle status of a durable asynchronous control operation (<c>GET /v1/operations/{id}</c>).
/// </summary>
public enum ControlOperationStatus
{
    /// <summary>
    /// Operation has been accepted and is awaiting distributed barrier completion.
    /// </summary>
    Pending = 0,

    /// <summary>
    /// Operation barrier has completed.
    /// </summary>
    Completed = 1,

    /// <summary>
    /// Operation failed.
    /// </summary>
    Failed = 2,
}

/// <summary>
/// Authoritative persisted correlation record mapping an external <see cref="InvocationId"/>
/// to its underlying <see cref="RunId"/> and root <see cref="GlobalTaskId"/> (<c>09-OPERATION-API.md</c> §1).
/// </summary>
public sealed record InvocationRecord(
    InvocationId InvocationId,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    string OperationId,
    RunId RunId,
    GlobalTaskId RootTaskId,
    string? BusinessKey,
    string IdempotencyKey,
    string RequestBodySha256,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Authoritative persisted record for a control plane operation (<c>GET /v1/operations/{id}</c>).
/// </summary>
public sealed record ControlOperationRecord(
    string OperationId,
    TenantId TenantId,
    string OperationKind,
    string TargetId,
    string? IdempotencyKey,
    string RequestBodySha256,
    ControlOperationStatus Status,
    string TargetState,
    long? AppliedRevision,
    string DetailJson,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>
/// Durable monotonic Run/Task lifecycle event row backing <c>GET /v1/runs/{id}/events</c> SSE cursor resume (<c>R14</c>).
/// </summary>
public sealed record RunEventRecord(
    long EventSeq,
    RunId RunId,
    TenantId TenantId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    DateTimeOffset OccurredAtUtc);

/// <summary>
/// Authoritative worker node registration summary from <c>cluster.worker</c>.
/// </summary>
public sealed record WorkerNodeRecord(
    WorkerId WorkerId,
    long Incarnation,
    string? Zone,
    WorkerState State,
    DateTimeOffset LastSeenUtc,
    long TelemetrySequence,
    string PluginVersionsJson,
    string? ActivityJson = null,
    DateTimeOffset? TelemetryUpdatedAtUtc = null);

/// <summary>
/// Keyset-cursor paged result slice returned by <see cref="IOpenControlStore"/> queries.
/// </summary>
public sealed record PagedQueryResult<T>(
    IReadOnlyList<T> Items,
    string? NextCursor,
    bool HasMore);

/// <summary>
/// Result of replaying a failed or cancelled durable Task while preserving all historical <c>runtime.attempt</c> rows.
/// </summary>
public sealed record TaskReplayResult(
    GlobalTaskId TaskId,
    RunId RunId,
    TaskState PreviousState,
    TaskState CurrentState,
    AttemptEpoch CurrentEpoch,
    bool RunReopened);

/// <summary>
/// Request payload for atomically creating or replaying an external Spider Operation invocation
/// (<c>POST /v1/spiders/{id}/operations/{operation}/invoke</c>) inside a single ACID transaction (<c>Q02</c>).
/// </summary>
public sealed record AtomicInvocationRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    string OperationId,
    string SourceId,
    string AuthorizationScope,
    string? BusinessKey,
    ReadOnlyMemory<byte> CanonicalInputUtf8Json,
    string IdempotencyKey,
    string RequestBodySha256,
    int MaxAttempts,
    int PartitionCount = 1);

/// <summary>
/// Result of <see cref="IOpenControlStore.GetOrCreateAtomicInvocationAsync"/> indicating whether a new
/// <c>Run</c>/<c>Task</c>/<c>Invocation</c> triplet was created or an existing idempotent invocation was returned.
/// </summary>
public sealed record AtomicInvocationResult(
    InvocationRecord Invocation,
    bool CreatedNew);

/// <summary>
/// Request payload for atomically creating or replaying a Run (<c>POST /v1/runs</c>) inside a single ACID transaction.
/// </summary>
public sealed record AtomicRunRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunState InitialState,
    bool SealInput,
    string? IdempotencyKey,
    string RequestBodySha256,
    IReadOnlyList<TaskSubmissionItem>? InitialTasks = null,
    int PartitionCount = 1,
    string? SourceKind = null,
    string? PlanId = null,
    string? RoutingPolicyJson = null);

/// <summary>
/// Result returned by <see cref="IOpenControlStore.UpdateRunRoutingAsync"/> after updating a Run's routing policy
/// and remapping pending (<c>Ready</c>/<c>RetryWait</c>) tasks onto eligible worker partitions.
/// </summary>
public sealed record UpdateRunRoutingResult(
    RunRecord Run,
    int ReassignedTaskCount,
    IReadOnlyList<int> EligiblePartitions);

/// <summary>
/// Filter and keyset-pagination specification for <see cref="IOpenControlStore.QueryRunsCatalogAsync"/> (<c>F01</c>).
/// </summary>
public sealed record RunsCatalogQuery(
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    SpiderId? SpiderId = null,
    string? SpiderVersion = null,
    IReadOnlyList<RunState>? States = null,
    string? SourceKind = null,
    string? PlanId = null,
    DateTimeOffset? CreatedFromUtc = null,
    DateTimeOffset? CreatedToUtc = null,
    string? Cursor = null,
    int Limit = 50);

/// <summary>
/// Lightweight per-Run task counts retrieved via a single batched <c>GROUP BY</c> query per catalog page (<c>F01</c>).
/// </summary>
public sealed record RunCatalogTaskCounts(
    long SucceededCount,
    long DeadCount,
    long ActiveTaskCount,
    long TotalMaterializedTaskCount,
    DateTimeOffset CountsSampledAtUtc);

/// <summary>
/// Run row returned inside <see cref="RunsCatalogPage"/> (<c>F01</c>).
/// </summary>
public sealed record RunCatalogEntry(
    RunRecord Run,
    RunCatalogTaskCounts TaskCounts);

/// <summary>
/// Cursor-paginated global Run catalog page (<c>F01</c>).
/// </summary>
public sealed record RunsCatalogPage(
    IReadOnlyList<RunCatalogEntry> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc,
    string Coverage = "complete");

/// <summary>
/// Filter specification for <see cref="IOpenControlStore.QueryRunsSummaryAsync"/> (<c>F01</c>).
/// </summary>
public sealed record RunsSummaryQuery(
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    SpiderId? SpiderId = null,
    string? SpiderVersion = null,
    IReadOnlyList<RunState>? States = null,
    string? SourceKind = null,
    string? PlanId = null,
    DateTimeOffset? CreatedFromUtc = null,
    DateTimeOffset? CreatedToUtc = null,
    IReadOnlyList<string>? SpiderIds = null);

/// <summary>
/// Per-Spider rollup within <see cref="RunsSummaryResult"/> supporting P02 catalog pages (<c>F01</c>).
/// </summary>
public sealed record SpiderRunSummaryEntry(
    string SpiderId,
    long TotalRunCount,
    long ActiveRunCount,
    long PausedRunCount,
    DateTimeOffset? LastStartedAtUtc,
    DateTimeOffset? LastSucceededTerminalAtUtc,
    RunState? LatestState,
    RunId? LatestRunId);

/// <summary>
/// Range-wide Run summary returned by <see cref="IOpenControlStore.QueryRunsSummaryAsync"/> (<c>F01</c>).
/// </summary>
public sealed record RunsSummaryResult(
    IReadOnlyDictionary<RunState, long> StateCounts,
    long TotalRunCount,
    long ActiveRunCount,
    long ActiveSpiderCount,
    long PausedOnlySpiderCount,
    IReadOnlyList<SpiderRunSummaryEntry> Spiders,
    DateTimeOffset AsOfUtc,
    string Coverage = "complete");

/// <summary>
/// Query mode for <see cref="IOpenControlStore.QueryFailuresAsync"/> (<c>F01</c>).
/// </summary>
public enum FailureQueryMode
{
    /// <summary>
    /// Currently <see cref="TaskState.Dead"/> tasks deduplicated per task.
    /// </summary>
    Current = 0,

    /// <summary>
    /// Durable append-only failure facts from <c>runtime.task_failure_event</c>.
    /// </summary>
    History = 1,
}

/// <summary>
/// Filter and keyset-pagination specification for <see cref="IOpenControlStore.QueryFailuresAsync"/> (<c>F01</c>).
/// </summary>
public sealed record FailuresCatalogQuery(
    FailureQueryMode Mode = FailureQueryMode.Current,
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    RunId? RunId = null,
    SpiderId? SpiderId = null,
    string? BusinessKey = null,
    string? EventKind = null,
    DateTimeOffset? FromUtc = null,
    DateTimeOffset? ToUtc = null,
    string? Cursor = null,
    int Limit = 50,
    bool IncludeSummary = true);

/// <summary>
/// Single failure entry returned by <see cref="IOpenControlStore.QueryFailuresAsync"/> (<c>F01</c>).
/// </summary>
public sealed record FailureCatalogEntry(
    long? FailureEventId,
    string EventKind,
    TenantId TenantId,
    RunId RunId,
    SpiderId SpiderId,
    string SpiderVersion,
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    string? WorkerId,
    long? WorkerIncarnation,
    string? BusinessKey,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset OccurredAtUtc,
    TaskState? CurrentTaskState = null);

/// <summary>
/// Matching count summary over the same filter predicate as <see cref="FailuresCatalogPage"/> (<c>F01</c>).
/// </summary>
public sealed record FailuresCountSummary(
    long TotalCount,
    long AttemptFailedCount,
    long EnteredDeadCount);

/// <summary>
/// Cursor-paginated current or historical failure catalog result (<c>F01</c>).
/// </summary>
public sealed record FailuresCatalogPage(
    FailureQueryMode Mode,
    IReadOnlyList<FailureCatalogEntry> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc,
    DateTimeOffset? CoverageFromUtc,
    FailuresCountSummary? Summary = null,
    string Coverage = "complete");

/// <summary>
/// Result of <see cref="IOpenControlStore.GetOrCreateAtomicRunAsync"/>.
/// </summary>
public sealed record AtomicRunResult(
    RunRecord Run,
    bool CreatedNew);

/// <summary>
/// Filter specification for <see cref="IOpenControlStore.QueryWaitAgeHistogramAsync"/>.
/// </summary>
/// <param name="AllowedTenantIds">Authorized tenant identifiers (<see langword="null"/> for operator admins).</param>
/// <param name="TenantId">Optional explicit tenant filter.</param>
/// <param name="RunId">Optional Run identifier filter for run-scoped wait-age histograms.</param>
public sealed record WaitAgeHistogramQuery(
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    RunId? RunId = null);

/// <summary>
/// Single wait-age bucket row inside <see cref="WaitAgeHistogramSnapshot"/>.
/// </summary>
/// <param name="Label">Canonical bucket label (<c>&lt;1s</c>, <c>1-5s</c>, <c>5-30s</c>, <c>30s-2m</c>, <c>2-10m</c>, <c>&gt;10m</c>).</param>
/// <param name="LowerBoundMs">Inclusive lower wait-age bound in milliseconds.</param>
/// <param name="UpperBoundMs">Exclusive upper wait-age bound in milliseconds, or <see langword="null"/> for the open-ended top bucket.</param>
/// <param name="Count">Total <c>Ready</c> + <c>RetryWait</c> tasks in this wait-age bucket.</param>
/// <param name="ReadyCount"><c>Ready</c> tasks in this wait-age bucket.</param>
/// <param name="RetryWaitCount"><c>RetryWait</c> tasks in this wait-age bucket.</param>
public sealed record WaitAgeBucket(
    string Label,
    long LowerBoundMs,
    long? UpperBoundMs,
    long Count,
    long ReadyCount,
    long RetryWaitCount);

/// <summary>
/// Point-in-time wait-age distribution of <c>Ready</c> and <c>RetryWait</c> tasks.
/// </summary>
/// <param name="RunId">Optional owning Run identifier when queried per Run.</param>
/// <param name="AsOfUtc">Authoritative server evaluation timestamp in UTC.</param>
/// <param name="TotalWaiting">Total count of waiting (<c>Ready</c> + <c>RetryWait</c>) tasks.</param>
/// <param name="ReadyCount">Total count of <c>Ready</c> tasks.</param>
/// <param name="RetryWaitCount">Total count of <c>RetryWait</c> tasks.</param>
/// <param name="OldestWaitingMs">Age in milliseconds of the oldest waiting task, or <see langword="null"/> when none wait.</param>
/// <param name="Buckets">Ordered list of the 6 wait-age buckets.</param>
public sealed record WaitAgeHistogramSnapshot(
    RunId? RunId,
    DateTimeOffset AsOfUtc,
    long TotalWaiting,
    long ReadyCount,
    long RetryWaitCount,
    double? OldestWaitingMs,
    IReadOnlyList<WaitAgeBucket> Buckets);

/// <summary>
/// Filter specification for <see cref="IOpenControlStore.QueryOutputsSummaryAsync"/>.
/// </summary>
/// <param name="AllowedTenantIds">Authorized tenant identifiers (<see langword="null"/> for operator admins).</param>
/// <param name="TenantId">Optional explicit tenant filter.</param>
/// <param name="RunId">Optional Run identifier filter for run-scoped output summaries.</param>
/// <param name="SpiderId">Optional Spider identifier filter.</param>
/// <param name="FromUtc">Optional inclusive lower UTC timestamp filter.</param>
/// <param name="ToUtc">Optional inclusive upper UTC timestamp filter.</param>
public sealed record OutputsSummaryQuery(
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    RunId? RunId = null,
    SpiderId? SpiderId = null,
    DateTimeOffset? FromUtc = null,
    DateTimeOffset? ToUtc = null);

/// <summary>
/// Per-<c>schema_id</c> committed JSON result rollup inside <see cref="OutputsSummarySnapshot"/>.
/// </summary>
/// <param name="SchemaId">Versioned result schema identifier.</param>
/// <param name="RecordCount">Count of valid committed records matching this schema.</param>
/// <param name="TotalJsonBytes">Total UTF-8 JSON payload bytes committed for this schema.</param>
public sealed record OutputSchemaSummary(
    string SchemaId,
    long RecordCount,
    long TotalJsonBytes);

/// <summary>
/// Per-MIME content-type asset storage rollup inside <see cref="OutputsSummarySnapshot"/>.
/// </summary>
/// <param name="ContentType">Normalized MIME content type.</param>
/// <param name="FileReferenceCount">Total asset reference rows.</param>
/// <param name="DistinctObjectCount">Distinct deduplicated content-addressed objects.</param>
/// <param name="TotalLogicalBytes">Logical byte total summed across all references.</param>
/// <param name="DeduplicatedPhysicalBytes">Deduplicated physical byte total across distinct objects.</param>
public sealed record OutputContentTypeSummary(
    string ContentType,
    long FileReferenceCount,
    long DistinctObjectCount,
    long TotalLogicalBytes,
    long DeduplicatedPhysicalBytes);

/// <summary>
/// Unified crawl output and content-addressed asset storage statistics summary.
/// </summary>
/// <param name="RunId">Optional owning Run identifier when queried per Run.</param>
/// <param name="AsOfUtc">Authoritative server evaluation timestamp in UTC.</param>
/// <param name="ValidRecordCount">Total committed JSON result rows in <c>runtime.result</c>.</param>
/// <param name="TotalJsonBytes">Total UTF-8 JSON payload bytes in <c>runtime.result</c>.</param>
/// <param name="BySchemaId">Per-schema breakdown of committed results.</param>
/// <param name="FileReferenceCount">Total file reference rows in <c>assets.reference</c>.</param>
/// <param name="DistinctObjectCount">Distinct deduplicated physical objects referenced in <c>assets.object</c>.</param>
/// <param name="TotalLogicalBytes">Total logical bytes across all file references.</param>
/// <param name="DeduplicatedPhysicalBytes">Total physical bytes across distinct content-addressed objects.</param>
/// <param name="DedupSavingsBytes">Bytes saved via content-addressed deduplication (<c>TotalLogicalBytes - DeduplicatedPhysicalBytes</c>).</param>
/// <param name="ByContentType">Per-content-type breakdown of asset storage statistics.</param>
public sealed record OutputsSummarySnapshot(
    RunId? RunId,
    DateTimeOffset AsOfUtc,
    long ValidRecordCount,
    long TotalJsonBytes,
    IReadOnlyList<OutputSchemaSummary> BySchemaId,
    long FileReferenceCount,
    long DistinctObjectCount,
    long TotalLogicalBytes,
    long DeduplicatedPhysicalBytes,
    long DedupSavingsBytes,
    IReadOnlyList<OutputContentTypeSummary> ByContentType);

/// <summary>
/// Authoritative L2 persistence port supporting the <c>/v1</c> Open Control API, idempotency replay/conflict detection,
/// keyset-cursor Run task/result queries, SSE monotonic event log, task replay, and worker/plan/delivery inspection
/// (<c>TECHNICAL-SPEC.md</c> §13.1–13.2, <c>09-OPERATION-API.md</c>, <c>ADR-0006</c>).
/// </summary>
public interface IOpenControlStore
{
    /// <summary>
    /// Verifies authoritative database connectivity for readiness probes (<c>/health/ready</c>).
    /// </summary>
    ValueTask CheckConnectivityAsync(CancellationToken ct = default);

    /// <summary>
    /// Atomically checks or creates an invocation together with its sealed <c>runtime.run</c>,
    /// root <c>runtime.task</c>, <c>frontier.key_index</c>, and <c>runtime.run_event</c> rows
    /// inside a single serialized transaction on <c>(TenantId, IdempotencyKey)</c>.
    /// Throws <see cref="IdempotencyConflictException"/> if an existing invocation has a different
    /// <see cref="AtomicInvocationRequest.RequestBodySha256"/>.
    /// </summary>
    ValueTask<AtomicInvocationResult> GetOrCreateAtomicInvocationAsync(
        AtomicInvocationRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Performs a read-only idempotency lookup for <c>POST /v1/runs</c> prior to plugin admission checks,
    /// returning the existing <see cref="RunRecord"/> when <paramref name="requestBodySha256"/> matches,
    /// <see langword="null"/> when no receipt exists, or throwing <see cref="IdempotencyConflictException"/>
    /// when the key was previously bound to a different payload digest (<c>P1-3</c>, <c>ADR-0010</c>).
    /// </summary>
    ValueTask<RunRecord?> TryGetRunIdempotencyAsync(
        TenantId tenantId,
        string idempotencyKey,
        string requestBodySha256,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically checks or creates a Run (and any initial tasks) inside a single serialized transaction
    /// on <c>(TenantId, IdempotencyKey)</c> when an idempotency key is provided.
    /// Throws <see cref="IdempotencyConflictException"/> if an existing Run creation used a different payload digest.
    /// </summary>
    ValueTask<AtomicRunResult> GetOrCreateAtomicRunAsync(
        AtomicRunRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically records an invocation or returns the existing record if <c>(TenantId, IdempotencyKey)</c> matches
    /// with the same <c>RequestBodySha256</c>; throws <see cref="IdempotencyConflictException"/> if the body digest differs.
    /// </summary>
    ValueTask<InvocationRecord> RecordInvocationAsync(
        InvocationRecord record,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves an invocation record by <see cref="InvocationId"/>.
    /// </summary>
    ValueTask<InvocationRecord?> GetInvocationAsync(
        InvocationId invocationId,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves an invocation record by <c>(TenantId, IdempotencyKey)</c>.
    /// </summary>
    ValueTask<InvocationRecord?> GetInvocationByIdempotencyKeyAsync(
        TenantId tenantId,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically creates or updates a durable control operation, enforcing idempotency payload hash equivalence
    /// when <see cref="ControlOperationRecord.IdempotencyKey"/> is specified.
    /// </summary>
    ValueTask<ControlOperationRecord> UpsertControlOperationAsync(
        ControlOperationRecord record,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a durable control operation by <paramref name="operationId"/>.
    /// </summary>
    ValueTask<ControlOperationRecord?> GetControlOperationAsync(
        string operationId,
        CancellationToken ct = default);

    /// <summary>
    /// Appends a monotonic Run lifecycle/progress event and returns its assigned sequence number.
    /// </summary>
    ValueTask<long> AppendRunEventAsync(
        RunId runId,
        TenantId tenantId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        CancellationToken ct = default);

    /// <summary>
    /// Queries monotonic Run events strictly after <paramref name="afterEventSeq"/> ordered ascending by <c>event_seq</c>.
    /// </summary>
    ValueTask<IReadOnlyList<RunEventRecord>> QueryRunEventsAsync(
        RunId runId,
        long afterEventSeq,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Queries tasks belonging to <paramref name="runId"/> using keyset pagination and optional state/businessKey filters.
    /// </summary>
    ValueTask<PagedQueryResult<TaskQueryRecord>> QueryRunTasksPagedAsync(
        RunId runId,
        TaskState? state = null,
        string? businessKey = null,
        long? cursorTaskId = null,
        int limit = 50,
        CancellationToken ct = default);

    /// <summary>
    /// Queries root tasks (<c>parent_task_id IS NULL</c>) belonging to <paramref name="runId"/> ordered ascending
    /// by <c>task_id</c> up to <paramref name="limit"/> rows (used by <c>POST /v1/runs/{id}/rerun</c>).
    /// </summary>
    ValueTask<IReadOnlyList<TaskQueryRecord>> QueryRunRootTasksAsync(
        RunId runId,
        int limit = 5000,
        CancellationToken ct = default);

    /// <summary>
    /// Queries committed results belonging to <paramref name="runId"/> using keyset pagination and optional businessKey filter.
    /// </summary>
    ValueTask<PagedQueryResult<CommittedResultRecord>> QueryRunResultsPagedAsync(
        RunId runId,
        string? businessKey = null,
        long? cursorResultId = null,
        int limit = 50,
        CancellationToken ct = default);

    /// <summary>
    /// Replays a <see cref="TaskState.Dead"/> or <see cref="TaskState.Cancelled"/> task back to <see cref="TaskState.Ready"/>
    /// while preserving all historical <c>runtime.attempt</c> rows and appending an audited <c>task.replayed</c> event.
    /// </summary>
    ValueTask<TaskReplayResult> ReplayFailedTaskAsync(
        GlobalTaskId taskId,
        string actor,
        string? reason = null,
        CancellationToken ct = default);

    /// <summary>
    /// Lists registered workers from <c>cluster.worker</c>.
    /// </summary>
    ValueTask<IReadOnlyList<WorkerNodeRecord>> ListWorkersAsync(CancellationToken ct = default);

    /// <summary>
    /// Retrieves a single worker registration record by <paramref name="workerId"/>.
    /// </summary>
    ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default);

    /// <summary>
    /// Transitions a worker to <see cref="WorkerState.Draining"/>.
    /// </summary>
    ValueTask<WorkerNodeRecord?> DrainWorkerAsync(WorkerId workerId, CancellationToken ct = default);

    /// <summary>
    /// Completes graceful drain for <paramref name="workerId"/> at <paramref name="incarnation"/>,
    /// transitioning <see cref="WorkerState.Draining"/> to <see cref="WorkerState.Offline"/> and releasing
    /// any held partition leases.
    /// </summary>
    ValueTask<WorkerNodeRecord?> CompleteWorkerDrainAsync(
        WorkerId workerId,
        long incarnation,
        CancellationToken ct = default);

    /// <summary>
    /// Lists non-terminal Runs (<c>Created</c>, <c>Running</c>, <c>Pausing</c>, <c>Paused</c>, <c>Cancelling</c>)
    /// ordered by <c>run_id</c>.
    /// </summary>
    ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsAsync(
        int limit = 200,
        CancellationToken ct = default);

    /// <summary>
    /// Lists all Runs currently awaiting a pause or cancel barrier (<see cref="RunState.Pausing"/> or
    /// <see cref="RunState.Cancelling"/>) without a fixed row cap so barrier completion cannot starve.
    /// </summary>
    ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Lists non-terminal Runs with <c>run_id &gt; afterRunId</c> in ascending keyset order for zero-starvation sweeping.
    /// </summary>
    ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsKeysetAsync(
        long afterRunId,
        int limit = 200,
        CancellationToken ct = default);

    /// <summary>
    /// Lists scheduled trigger plans, optionally filtered by tenant.
    /// </summary>
    ValueTask<IReadOnlyList<TriggerPlanStateRecord>> ListPlansAsync(
        TenantId? tenantId = null,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a delivery subscription by identifier.
    /// </summary>
    ValueTask<DeliverySubscription?> GetSubscriptionAsync(
        string subscriptionId,
        CancellationToken ct = default);

    /// <summary>
    /// Returns the permanently registered owning tenant for <paramref name="subscriptionId"/>, or <see langword="null"/> if never owned.
    /// </summary>
    async ValueTask<TenantId?> GetSubscriptionOwnerTenantAsync(
        string subscriptionId,
        CancellationToken ct = default) =>
        (await GetSubscriptionAsync(subscriptionId, ct).ConfigureAwait(false))?.TenantId;

    /// <summary>
    /// Queries delivery audit records associated with <paramref name="subscriptionId"/>.
    /// </summary>
    ValueTask<IReadOnlyList<DeliveryAttemptRecord>> ListSubscriptionDeliveriesAsync(
        string subscriptionId,
        int limit = 100,
        CancellationToken ct = default);

    /// <summary>
    /// Queries the authorized Run catalog using scope-bound keyset pagination and a single batched
    /// page-level task-count query (never looping <see cref="IFrontierStore.GetRunProgressAsync"/>) (<c>F01</c>).
    /// </summary>
    ValueTask<RunsCatalogPage> QueryRunsCatalogAsync(
        RunsCatalogQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Computes range-wide status counts, active Run/Spider counts, and per-Spider latest execution rollups (<c>F01</c>).
    /// </summary>
    ValueTask<RunsSummaryResult> QueryRunsSummaryAsync(
        RunsSummaryQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Queries either currently <see cref="TaskState.Dead"/> tasks (<see cref="FailureQueryMode.Current"/>)
    /// or durable append-only failure facts (<see cref="FailureQueryMode.History"/>) (<c>F01</c>).
    /// </summary>
    ValueTask<FailuresCatalogPage> QueryFailuresAsync(
        FailuresCatalogQuery query,
        CancellationToken ct = default);

    /// <summary>
    /// Computes the wait-age histogram of <see cref="TaskState.Ready"/> and <see cref="TaskState.RetryWait"/> tasks
    /// across a Run or tenant-scoped cluster slice.
    /// </summary>
    ValueTask<WaitAgeHistogramSnapshot> QueryWaitAgeHistogramAsync(
        WaitAgeHistogramQuery query,
        CancellationToken ct = default) =>
        throw new NotSupportedException("QueryWaitAgeHistogramAsync is not implemented by this IOpenControlStore.");

    /// <summary>
    /// Computes unified committed JSON result and content-addressed asset storage statistics across a Run or tenant-scoped slice.
    /// </summary>
    ValueTask<OutputsSummarySnapshot> QueryOutputsSummaryAsync(
        OutputsSummaryQuery query,
        CancellationToken ct = default) =>
        throw new NotSupportedException("QueryOutputsSummaryAsync is not implemented by this IOpenControlStore.");

    /// <summary>
    /// Updates a Run's distributed worker routing policy and immediately remaps pending (<c>Ready</c>/<c>RetryWait</c>)
    /// tasks onto currently active partitions held by eligible workers.
    /// </summary>
    ValueTask<UpdateRunRoutingResult?> UpdateRunRoutingAsync(
        RunId runId,
        string? routingPolicyJson,
        int partitionCount,
        CancellationToken ct = default) =>
        throw new NotSupportedException("UpdateRunRoutingAsync is not implemented by this IOpenControlStore.");
}
