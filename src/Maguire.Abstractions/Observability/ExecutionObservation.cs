using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Observability;

/// <summary>
/// Fixed execution boundary observed by the framework (<c>11-OBSERVABILITY.md</c> §2).
/// </summary>
public enum ExecutionStage
{
    /// <summary>
    /// Run-level authoritative lifecycle boundary.
    /// </summary>
    Run = 0,

    /// <summary>
    /// Worker task claim attempt boundary.
    /// </summary>
    TaskAttempt = 1,

    /// <summary>
    /// Single physical network request boundary.
    /// </summary>
    PhysicalRequest = 2,
}

/// <summary>
/// Sanitized outcome classification emitted at an observed execution boundary.
/// </summary>
public enum ExecutionOutcomeKind
{
    /// <summary>
    /// Execution stage completed successfully.
    /// </summary>
    Succeeded = 0,

    /// <summary>
    /// Execution stage failed.
    /// </summary>
    Failed = 1,

    /// <summary>
    /// Execution stage was cancelled.
    /// </summary>
    Cancelled = 2,

    /// <summary>
    /// Execution stage will be retried.
    /// </summary>
    Retrying = 3,

    /// <summary>
    /// Lease ownership was lost prior to commit.
    /// </summary>
    LeaseLost = 4,

    /// <summary>
    /// Execution or admission was rejected by policy or fence.
    /// </summary>
    Rejected = 5,
}

/// <summary>
/// Primary resource constraint responsible for admission waiting (<c>11-OBSERVABILITY.md</c> §3).
/// </summary>
public enum ResourceWaitReason
{
    /// <summary>
    /// No resource wait occurred.
    /// </summary>
    None = 0,

    /// <summary>
    /// Blocked by global concurrency limit.
    /// </summary>
    GlobalLimit = 1,

    /// <summary>
    /// Blocked by tenant concurrency limit.
    /// </summary>
    TenantLimit = 2,

    /// <summary>
    /// Blocked by solution concurrency limit.
    /// </summary>
    SolutionLimit = 3,

    /// <summary>
    /// Blocked by spider concurrency limit.
    /// </summary>
    SpiderLimit = 4,

    /// <summary>
    /// Blocked by run concurrency limit.
    /// </summary>
    RunLimit = 5,

    /// <summary>
    /// Blocked by source concurrency or authorization quota.
    /// </summary>
    SourceLimit = 6,

    /// <summary>
    /// Blocked by target domain concurrency limit.
    /// </summary>
    DomainLimit = 7,

    /// <summary>
    /// Blocked by target IP concurrency limit.
    /// </summary>
    IpLimit = 8,

    /// <summary>
    /// Blocked by local worker capacity.
    /// </summary>
    WorkerCapacity = 9,

    /// <summary>
    /// Blocked by rate-limit token bucket or window.
    /// </summary>
    RateLimit = 10,

    /// <summary>
    /// Blocked by worker buffered byte budget.
    /// </summary>
    ByteBudget = 11,

    /// <summary>
    /// Blocked by downstream storage backpressure.
    /// </summary>
    StorageBackpressure = 12,

    /// <summary>
    /// Blocked because the Run is pausing or paused.
    /// </summary>
    Paused = 13,

    /// <summary>
    /// Blocked because distributed quota grant could not be obtained.
    /// </summary>
    GrantUnavailable = 14,
}

/// <summary>
/// Sanitized immutable value-type start snapshot emitted at fixed execution boundaries (<c>11-OBSERVABILITY.md</c> §3).
/// Contains zero plugin, response, or delegate references.
/// </summary>
public readonly record struct ExecutionInfo
{
    /// <summary>
    /// Initializes a new <see cref="ExecutionInfo"/>.
    /// </summary>
    public ExecutionInfo(
        ExecutionStage stage,
        DateTimeOffset startedAtUtc,
        TenantId? tenantId = null,
        SolutionId? solutionId = null,
        SpiderId? spiderId = null,
        SpiderVersionId? spiderVersion = null,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        AttemptEpoch? attempt = null,
        long? requestId = null,
        WorkerId? workerId = null,
        long? workerIncarnation = null,
        string? traceId = null,
        string? spanId = null,
        PolicyRevision? policyRevision = null)
    {
        Stage = stage;
        StartedAtUtc = startedAtUtc;
        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        RunId = runId;
        TaskId = taskId;
        Attempt = attempt;
        RequestId = requestId;
        WorkerId = workerId;
        WorkerIncarnation = workerIncarnation;
        TraceId = traceId;
        SpanId = spanId;
        PolicyRevision = policyRevision;
    }

    /// <summary>
    /// Gets the observed execution stage.
    /// </summary>
    public ExecutionStage Stage { get; }

    /// <summary>
    /// Gets the UTC start timestamp.
    /// </summary>
    public DateTimeOffset StartedAtUtc { get; }

    /// <summary>
    /// Gets the tenant identifier when applicable.
    /// </summary>
    public TenantId? TenantId { get; }

    /// <summary>
    /// Gets the solution identifier when applicable.
    /// </summary>
    public SolutionId? SolutionId { get; }

    /// <summary>
    /// Gets the spider identifier when applicable.
    /// </summary>
    public SpiderId? SpiderId { get; }

    /// <summary>
    /// Gets the pinned spider version when applicable.
    /// </summary>
    public SpiderVersionId? SpiderVersion { get; }

    /// <summary>
    /// Gets the run identifier when applicable.
    /// </summary>
    public RunId? RunId { get; }

    /// <summary>
    /// Gets the logical task identifier when applicable.
    /// </summary>
    public GlobalTaskId? TaskId { get; }

    /// <summary>
    /// Gets the attempt fencing epoch when applicable.
    /// </summary>
    public AttemptEpoch? Attempt { get; }

    /// <summary>
    /// Gets the physical request correlation identifier when applicable.
    /// </summary>
    public long? RequestId { get; }

    /// <summary>
    /// Gets the worker identifier when applicable.
    /// </summary>
    public WorkerId? WorkerId { get; }

    /// <summary>
    /// Gets the worker incarnation when applicable.
    /// </summary>
    public long? WorkerIncarnation { get; }

    /// <summary>
    /// Gets the W3C trace identifier when active.
    /// </summary>
    public string? TraceId { get; }

    /// <summary>
    /// Gets the W3C span identifier when active.
    /// </summary>
    public string? SpanId { get; }

    /// <summary>
    /// Gets the effective policy revision when applicable.
    /// </summary>
    public PolicyRevision? PolicyRevision { get; }
}

/// <summary>
/// Sanitized immutable value-type completion snapshot emitted at fixed execution boundaries (<c>11-OBSERVABILITY.md</c> §3).
/// Contains zero plugin, response, or delegate references.
/// </summary>
public readonly record struct ExecutionOutcome
{
    /// <summary>
    /// Initializes a new <see cref="ExecutionOutcome"/>.
    /// </summary>
    public ExecutionOutcome(
        ExecutionStage stage,
        ExecutionOutcomeKind outcome,
        double durationMs,
        double waitDurationMs = 0,
        ResourceWaitReason waitReason = ResourceWaitReason.None,
        TenantId? tenantId = null,
        SolutionId? solutionId = null,
        SpiderId? spiderId = null,
        SpiderVersionId? spiderVersion = null,
        RunId? runId = null,
        GlobalTaskId? taskId = null,
        AttemptEpoch? attempt = null,
        long? requestId = null,
        WorkerId? workerId = null,
        long? workerIncarnation = null,
        string? traceId = null,
        string? spanId = null,
        PolicyRevision? policyRevision = null,
        string? errorCategory = null)
    {
        Stage = stage;
        Outcome = outcome;
        DurationMs = durationMs;
        WaitDurationMs = waitDurationMs;
        WaitReason = waitReason;
        TenantId = tenantId;
        SolutionId = solutionId;
        SpiderId = spiderId;
        SpiderVersion = spiderVersion;
        RunId = runId;
        TaskId = taskId;
        Attempt = attempt;
        RequestId = requestId;
        WorkerId = workerId;
        WorkerIncarnation = workerIncarnation;
        TraceId = traceId;
        SpanId = spanId;
        PolicyRevision = policyRevision;
        ErrorCategory = errorCategory;
    }

    /// <summary>
    /// Gets the observed execution stage.
    /// </summary>
    public ExecutionStage Stage { get; }

    /// <summary>
    /// Gets the sanitized execution outcome.
    /// </summary>
    public ExecutionOutcomeKind Outcome { get; }

    /// <summary>
    /// Gets total elapsed duration in milliseconds.
    /// </summary>
    public double DurationMs { get; }

    /// <summary>
    /// Gets resource wait duration in milliseconds.
    /// </summary>
    public double WaitDurationMs { get; }

    /// <summary>
    /// Gets the primary resource wait reason.
    /// </summary>
    public ResourceWaitReason WaitReason { get; }

    /// <summary>
    /// Gets the tenant identifier when applicable.
    /// </summary>
    public TenantId? TenantId { get; }

    /// <summary>
    /// Gets the solution identifier when applicable.
    /// </summary>
    public SolutionId? SolutionId { get; }

    /// <summary>
    /// Gets the spider identifier when applicable.
    /// </summary>
    public SpiderId? SpiderId { get; }

    /// <summary>
    /// Gets the pinned spider version when applicable.
    /// </summary>
    public SpiderVersionId? SpiderVersion { get; }

    /// <summary>
    /// Gets the run identifier when applicable.
    /// </summary>
    public RunId? RunId { get; }

    /// <summary>
    /// Gets the logical task identifier when applicable.
    /// </summary>
    public GlobalTaskId? TaskId { get; }

    /// <summary>
    /// Gets the attempt fencing epoch when applicable.
    /// </summary>
    public AttemptEpoch? Attempt { get; }

    /// <summary>
    /// Gets the physical request correlation identifier when applicable.
    /// </summary>
    public long? RequestId { get; }

    /// <summary>
    /// Gets the worker identifier when applicable.
    /// </summary>
    public WorkerId? WorkerId { get; }

    /// <summary>
    /// Gets the worker incarnation when applicable.
    /// </summary>
    public long? WorkerIncarnation { get; }

    /// <summary>
    /// Gets the W3C trace identifier when active.
    /// </summary>
    public string? TraceId { get; }

    /// <summary>
    /// Gets the W3C span identifier when active.
    /// </summary>
    public string? SpanId { get; }

    /// <summary>
    /// Gets the effective policy revision when applicable.
    /// </summary>
    public PolicyRevision? PolicyRevision { get; }

    /// <summary>
    /// Gets the sanitized error category when failed or rejected.
    /// </summary>
    public string? ErrorCategory { get; }
}

/// <summary>
/// Lightweight global execution observer notified at fixed Run, TaskAttempt, and PhysicalRequest boundaries (<c>04-MIDDLEWARE-DECISION.md</c> §2).
/// Observers are passive, cannot modify requests or outcomes, and do not provide <c>next</c> chaining.
/// </summary>
public interface IExecutionObserver
{
    /// <summary>
    /// Invoked when an observed execution stage starts.
    /// </summary>
    /// <param name="info">Sanitized immutable start snapshot.</param>
    void OnStarted(in ExecutionInfo info);

    /// <summary>
    /// Invoked when an observed execution stage completes.
    /// </summary>
    /// <param name="outcome">Sanitized immutable completion snapshot.</param>
    void OnCompleted(in ExecutionOutcome outcome);
}
