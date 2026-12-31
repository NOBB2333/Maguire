using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Request to create an authoritative durable Run record pinning Spider identity, version snapshot, and initial lifecycle state.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SolutionId">Owning solution identifier.</param>
/// <param name="SpiderId">Target spider identifier.</param>
/// <param name="SpiderVersion">Pinned immutable spider version identity.</param>
/// <param name="RunId">Optional explicit Run identifier; when <see langword="null"/>, allocated from <c>runtime.id_allocator</c>.</param>
/// <param name="IsInputSealed">Whether external producer/seed input is initially sealed.</param>
/// <param name="InitialState">Initial Run state (<see cref="RunState.Created"/> or <see cref="RunState.Running"/>).</param>
/// <param name="IdempotencyKey">Optional caller idempotency key for safe create retries.</param>
/// <param name="SourceKind">Optional origin classification (e.g., <c>"Cli"</c>, <c>"Platform"</c>, <c>"Invoke"</c>, <c>"Plan"</c>, <c>"ManualPlan"</c>, <c>"External"</c>).</param>
/// <param name="PlanId">Optional owning schedule plan identifier when triggered from a plan.</param>
/// <param name="RoutingPolicyJson">Optional serialized <see cref="RunRoutingPolicy"/> JSON constraining eligible workers.</param>
public sealed record CreateRunRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunId? RunId = null,
    bool IsInputSealed = false,
    RunState InitialState = RunState.Running,
    string? IdempotencyKey = null,
    string? SourceKind = null,
    string? PlanId = null,
    string? RoutingPolicyJson = null);

/// <summary>
/// Authoritative durable projection of a Run record.
/// </summary>
/// <param name="RunId">Run identifier.</param>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SolutionId">Owning solution identifier.</param>
/// <param name="SpiderId">Pinned spider identifier.</param>
/// <param name="SpiderVersion">Pinned immutable spider version identity.</param>
/// <param name="State">Authoritative Run lifecycle state.</param>
/// <param name="PauseMode">Active pause mode when <see cref="State"/> is <see cref="RunState.Pausing"/> or <see cref="RunState.Paused"/>.</param>
/// <param name="Generation">Monotonic Run generation incremented on resume.</param>
/// <param name="CommandRevision">Monotonic Run control command revision.</param>
/// <param name="IsInputSealed">Whether all seed and external producer inputs have sealed.</param>
/// <param name="IdempotencyKey">Optional creation idempotency key.</param>
/// <param name="DiscoveredCount">Cumulative discovered task submissions.</param>
/// <param name="DuplicateCount">Cumulative deduplicated submissions.</param>
/// <param name="CreatedAtUtc">UTC creation timestamp.</param>
/// <param name="UpdatedAtUtc">UTC last update timestamp.</param>
/// <param name="StartedAtUtc">UTC timestamp of first entry into <see cref="RunState.Running"/> (<see langword="null"/> if never started or legacy row).</param>
/// <param name="TerminalAtUtc">UTC timestamp when Run entered its current terminal state (<see langword="null"/> if active or reopened via replay).</param>
/// <param name="SourceKind">Optional origin classification (<see langword="null"/> on legacy rows).</param>
/// <param name="PlanId">Optional owning schedule plan identifier (<see langword="null"/> when not plan-triggered).</param>
/// <param name="RoutingPolicyJson">Optional serialized <see cref="RunRoutingPolicy"/> JSON constraining eligible workers.</param>
public sealed record RunRecord(
    RunId RunId,
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunState State,
    PauseMode? PauseMode,
    RunGeneration Generation,
    CommandRevision CommandRevision,
    bool IsInputSealed,
    string? IdempotencyKey,
    long DiscoveredCount,
    long DuplicateCount,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? StartedAtUtc = null,
    DateTimeOffset? TerminalAtUtc = null,
    string? SourceKind = null,
    string? PlanId = null,
    string? RoutingPolicyJson = null);

/// <summary>
/// Authoritative result of requesting or polling a Run pause barrier (<c>TECHNICAL-SPEC.md</c> §5.1).
/// </summary>
/// <param name="RunId">Target Run identifier.</param>
/// <param name="State">Resulting Run lifecycle state (<see cref="RunState.Pausing"/> or <see cref="RunState.Paused"/>).</param>
/// <param name="Mode">Active pause mode.</param>
/// <param name="CommandRevision">Applied monotonic command revision.</param>
/// <param name="IsBarrierCompleted"><see langword="true"/> when <see cref="State"/> is <see cref="RunState.Paused"/>.</param>
/// <param name="ActiveLeasesRemaining">Count of remaining <c>Leased</c> or <c>Running</c> tasks.</param>
public sealed record PauseBarrierResult(
    RunId RunId,
    RunState State,
    PauseMode Mode,
    CommandRevision CommandRevision,
    bool IsBarrierCompleted,
    long ActiveLeasesRemaining);

/// <summary>
/// Durably committed business result record stored transactionally in <c>runtime.result</c>.
/// </summary>
/// <param name="ResultId">Monotonic durable result row identifier.</param>
/// <param name="RunId">Owning Run identifier.</param>
/// <param name="TaskId">Producing Task identifier.</param>
/// <param name="IdempotencyKey">Unique per-Run result idempotency key.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
/// <param name="SchemaId">Versioned payload schema identifier.</param>
/// <param name="PayloadUtf8Json">Serialized UTF-8 JSON result payload.</param>
/// <param name="CreatedAtUtc">UTC commit timestamp.</param>
public sealed record CommittedResultRecord(
    long ResultId,
    RunId RunId,
    GlobalTaskId TaskId,
    string IdempotencyKey,
    string? BusinessKey,
    string SchemaId,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Durably persisted attempt execution record from <c>runtime.attempt</c>.
/// </summary>
/// <param name="TaskId">Task identifier.</param>
/// <param name="AttemptEpoch">Monotonic claim epoch for this attempt.</param>
/// <param name="RunId">Owning Run identifier.</param>
/// <param name="WorkerId">Claiming worker identifier.</param>
/// <param name="WorkerIncarnation">Claiming worker process incarnation.</param>
/// <param name="Outcome">Terminal attempt outcome when completed; <see langword="null"/> while in-flight.</param>
/// <param name="ErrorCategory">Optional sanitized error category.</param>
/// <param name="ErrorMessage">Optional sanitized error message.</param>
/// <param name="ClaimedAtUtc">UTC claim timestamp.</param>
/// <param name="CompletedAtUtc">UTC completion timestamp when completed.</param>
/// <param name="QueueWaitMs">Elapsed milliseconds between task availability and lease claim (Schema V12).</param>
/// <param name="QuotaWaitMs">Cumulative milliseconds waiting for resource admission/stage permits (Schema V12).</param>
/// <param name="HttpMs">Cumulative milliseconds executing HTTP transport requests (Schema V12).</param>
/// <param name="PlaywrightMs">Cumulative milliseconds executing Playwright browser requests (Schema V12).</param>
/// <param name="DownloadMs">Cumulative milliseconds executing file/asset downloads (Schema V12).</param>
/// <param name="ParseMs">Cumulative milliseconds executing spider parsing/handler logic (Schema V12).</param>
/// <param name="CommitMs">Elapsed milliseconds committing attempt outcomes to authoritative storage (Schema V12).</param>
/// <param name="HttpStatusCode">Last observed HTTP response status code for this attempt (Schema V12).</param>
/// <param name="ResponseBytes">Cumulative response payload bytes observed for this attempt (Schema V12).</param>
public sealed record TaskAttemptRecord(
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    RunId RunId,
    WorkerId WorkerId,
    long WorkerIncarnation,
    AttemptOutcomeKind? Outcome,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ClaimedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    double? QueueWaitMs = null,
    double? QuotaWaitMs = null,
    double? HttpMs = null,
    double? PlaywrightMs = null,
    double? DownloadMs = null,
    double? ParseMs = null,
    double? CommitMs = null,
    int? HttpStatusCode = null,
    long? ResponseBytes = null);

/// <summary>
/// Authoritative Run lifecycle control and durable result/attempt query port (<c>TECHNICAL-SPEC.md</c> §4.4, §5.1, §13.1).
/// </summary>
public interface IRunStore
{
    /// <summary>
    /// Creates an authoritative Run record (idempotently when <see cref="CreateRunRequest.IdempotencyKey"/> is supplied).
    /// </summary>
    ValueTask<RunRecord> CreateRunAsync(
        CreateRunRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions a Run from <see cref="RunState.Created"/> to <see cref="RunState.Running"/>.
    /// </summary>
    ValueTask<RunRecord> StartRunAsync(
        RunId runId,
        string? idempotencyKey = null,
        CancellationToken ct = default);

    /// <summary>
    /// Initiates a durable Run pause barrier (<see cref="RunState.Running"/> -&gt; <see cref="RunState.Pausing"/>).
    /// Immediately blocks new claims in <see cref="IFrontierStore.ClaimAsync"/>.
    /// </summary>
    ValueTask<PauseBarrierResult> RequestPauseAsync(
        RunId runId,
        PauseMode mode,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default);

    /// <summary>
    /// Checks whether all active leases have drained (or fences active leases under <see cref="PauseMode.HardPause"/>)
    /// and transitions <see cref="RunState.Pausing"/> -&gt; <see cref="RunState.Paused"/>.
    /// </summary>
    ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(
        RunId runId,
        CancellationToken ct = default);

    /// <summary>
    /// Resumes a <see cref="RunState.Paused"/> Run to <see cref="RunState.Running"/> and increments <see cref="RunGeneration"/>.
    /// </summary>
    ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default);

    /// <summary>
    /// Cancels a Run with hard fencing (<see cref="RunState.Cancelling"/> -&gt; <see cref="RunState.Cancelled"/>).
    /// </summary>
    ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default);

    /// <summary>
    /// Seals external producer and seed input streams for finite Run completion detection.
    /// </summary>
    ValueTask<RunRecord> SealInputAsync(
        RunId runId,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically transitions <see cref="RunState.Running"/> to <see cref="RunState.Succeeded"/> or
    /// <see cref="RunState.CompletedWithErrors"/> ONLY when <c>IsInputSealed == true</c> and
    /// <c>Ready == 0 &amp;&amp; Leased == 0 &amp;&amp; Running == 0 &amp;&amp; RetryWait == 0 &amp;&amp; Unexpanded == 0 &amp;&amp; TransferPending == 0</c>.
    /// </summary>
    ValueTask<RunRecord?> TryFinalizeRunAsync(
        RunId runId,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves the authoritative <see cref="RunRecord"/> if it exists.
    /// </summary>
    ValueTask<RunRecord?> GetRunAsync(
        RunId runId,
        CancellationToken ct = default);

    /// <summary>
    /// Queries durably committed results for <paramref name="runId"/>, optionally filtered by <paramref name="businessKey"/>.
    /// </summary>
    ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(
        RunId runId,
        string? businessKey = null,
        CancellationToken ct = default);

    /// <summary>
    /// Queries all recorded execution attempts for <paramref name="taskId"/> ordered by <see cref="AttemptEpoch"/>.
    /// </summary>
    ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default);
}
