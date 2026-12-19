using System.Diagnostics;
using System.Diagnostics.Metrics;
using Maguire.Abstractions.Observability;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Framework-level OpenTelemetry <see cref="ActivitySource"/> and <see cref="Meter"/> emitting strictly
/// low-cardinality runtime metrics (<c>11-OBSERVABILITY.md</c> §1, §3).
/// </summary>
public sealed class RuntimeTelemetry : IDisposable
{
    /// <summary>
    /// Canonical telemetry source and meter name.
    /// </summary>
    public const string InstrumentationName = "Maguire.Runtime";

    private readonly ActivitySource _activitySource = new(InstrumentationName);
    private readonly Meter _meter = new(InstrumentationName);
    private readonly Counter<long> _executionsStarted;
    private readonly Counter<long> _executionsCompleted;
    private readonly Histogram<double> _executionDurationMs;
    private readonly Histogram<double> _admissionWaitMs;
    private readonly Counter<long> _observerErrors;
    private long _observerErrorCount;

    /// <summary>
    /// Initializes a new <see cref="RuntimeTelemetry"/>.
    /// </summary>
    public RuntimeTelemetry()
    {
        _executionsStarted = _meter.CreateCounter<long>(
            "maguire.executions.started",
            unit: "{execution}",
            description: "Total execution stages started.");

        _executionsCompleted = _meter.CreateCounter<long>(
            "maguire.executions.completed",
            unit: "{execution}",
            description: "Total execution stages completed.");

        _executionDurationMs = _meter.CreateHistogram<double>(
            "maguire.executions.duration_ms",
            unit: "ms",
            description: "Elapsed execution duration in milliseconds.");

        _admissionWaitMs = _meter.CreateHistogram<double>(
            "maguire.admission.wait_ms",
            unit: "ms",
            description: "Admission wait duration in milliseconds.");

        _observerErrors = _meter.CreateCounter<long>(
            "maguire.observer.errors",
            unit: "{error}",
            description: "Total isolated observer exceptions suppressed without affecting business execution.");
    }

    /// <summary>
    /// Gets the runtime <see cref="ActivitySource"/>.
    /// </summary>
    public ActivitySource ActivitySource => _activitySource;

    /// <summary>
    /// Gets the runtime <see cref="Meter"/>.
    /// </summary>
    public Meter Meter => _meter;

    /// <summary>
    /// Gets the total number of isolated observer errors recorded by this instance.
    /// </summary>
    public long ObserverErrorCount => Interlocked.Read(ref _observerErrorCount);

    /// <summary>
    /// Starts a W3C <see cref="Activity"/> span on <see cref="ActivitySource"/> for the observed execution stage
    /// using strictly low-cardinality tags (<c>maguire.stage</c>). Returns <see langword="null"/> when no listener is sampling.
    /// </summary>
    public Activity? StartActivity(in ExecutionInfo info)
    {
        ActivityKind kind = info.Stage == ExecutionStage.PhysicalRequest
            ? ActivityKind.Client
            : ActivityKind.Internal;
        Activity? activity = _activitySource.StartActivity(GetActivityName(info.Stage), kind);
        if (activity is not null)
        {
            activity.SetTag("maguire.stage", ToStageTag(info.Stage));
        }

        return activity;
    }

    /// <summary>
    /// Completes and disposes a previously started W3C <see cref="Activity"/> span using strictly low-cardinality
    /// completion tags (<c>maguire.outcome</c>, <c>maguire.wait_reason</c>).
    /// </summary>
    public void StopActivity(Activity? activity, in ExecutionOutcome outcome)
    {
        if (activity is null)
        {
            return;
        }

        try
        {
            activity.SetTag("maguire.outcome", ToOutcomeTag(outcome.Outcome));
            activity.SetTag("maguire.wait_reason", ToWaitReasonTag(outcome.WaitReason));

            if (outcome.Outcome is ExecutionOutcomeKind.Failed or ExecutionOutcomeKind.Rejected or ExecutionOutcomeKind.LeaseLost)
            {
                activity.SetStatus(ActivityStatusCode.Error, outcome.ErrorCategory);
            }
            else
            {
                activity.SetStatus(ActivityStatusCode.Ok);
            }
        }
        finally
        {
            activity.Dispose();
        }
    }

    /// <summary>
    /// Records the start of an observed execution stage using only the low-cardinality <c>stage</c> tag.
    /// </summary>
    public void RecordStarted(ExecutionStage stage)
    {
        _executionsStarted.Add(1, new KeyValuePair<string, object?>("stage", ToStageTag(stage)));
    }

    /// <summary>
    /// Records completion of an observed execution stage using strictly low-cardinality tags
    /// (<c>stage</c>, <c>outcome</c>, <c>wait_reason</c>).
    /// </summary>
    public void RecordCompleted(in ExecutionOutcome outcome)
    {
        string stageTag = ToStageTag(outcome.Stage);
        string outcomeTag = ToOutcomeTag(outcome.Outcome);
        string waitReasonTag = ToWaitReasonTag(outcome.WaitReason);

        TagList tags = new()
        {
            { "stage", stageTag },
            { "outcome", outcomeTag },
            { "wait_reason", waitReasonTag },
        };

        _executionsCompleted.Add(1, tags);
        _executionDurationMs.Record(outcome.DurationMs, tags);
        if (outcome.WaitDurationMs > 0)
        {
            _admissionWaitMs.Record(outcome.WaitDurationMs, new TagList
            {
                { "stage", stageTag },
                { "wait_reason", waitReasonTag },
            });
        }
    }

    /// <summary>
    /// Records an isolated observer error without propagating any exception.
    /// </summary>
    public void RecordObserverError(ExecutionStage stage)
    {
        Interlocked.Increment(ref _observerErrorCount);
        _observerErrors.Add(1, new KeyValuePair<string, object?>("stage", ToStageTag(stage)));
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _activitySource.Dispose();
        _meter.Dispose();
    }

    internal static string GetActivityName(ExecutionStage stage) => stage switch
    {
        ExecutionStage.Run => "maguire.run",
        ExecutionStage.TaskAttempt => "maguire.task_attempt",
        ExecutionStage.PhysicalRequest => "maguire.physical_request",
        _ => "maguire.unknown",
    };

    private static string ToStageTag(ExecutionStage stage) => stage switch
    {
        ExecutionStage.Run => "run",
        ExecutionStage.TaskAttempt => "task_attempt",
        ExecutionStage.PhysicalRequest => "physical_request",
        _ => "unknown",
    };

    private static string ToOutcomeTag(ExecutionOutcomeKind outcome) => outcome switch
    {
        ExecutionOutcomeKind.Succeeded => "succeeded",
        ExecutionOutcomeKind.Failed => "failed",
        ExecutionOutcomeKind.Cancelled => "cancelled",
        ExecutionOutcomeKind.Retrying => "retrying",
        ExecutionOutcomeKind.LeaseLost => "lease_lost",
        ExecutionOutcomeKind.Rejected => "rejected",
        _ => "unknown",
    };

    private static string ToWaitReasonTag(ResourceWaitReason waitReason) => waitReason switch
    {
        ResourceWaitReason.None => "none",
        ResourceWaitReason.GlobalLimit => "global_limit",
        ResourceWaitReason.TenantLimit => "tenant_limit",
        ResourceWaitReason.SolutionLimit => "solution_limit",
        ResourceWaitReason.SpiderLimit => "spider_limit",
        ResourceWaitReason.RunLimit => "run_limit",
        ResourceWaitReason.SourceLimit => "source_limit",
        ResourceWaitReason.DomainLimit => "domain_limit",
        ResourceWaitReason.IpLimit => "ip_limit",
        ResourceWaitReason.WorkerCapacity => "worker_capacity",
        ResourceWaitReason.RateLimit => "rate_limit",
        ResourceWaitReason.ByteBudget => "byte_budget",
        ResourceWaitReason.StorageBackpressure => "storage_backpressure",
        ResourceWaitReason.Paused => "paused",
        ResourceWaitReason.GrantUnavailable => "grant_unavailable",
        _ => "unknown",
    };
}
