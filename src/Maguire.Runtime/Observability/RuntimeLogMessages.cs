using Maguire.Abstractions.Observability;
using Microsoft.Extensions.Logging;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Compile-time generated structured log methods for hot-path runtime observability (<c>11-OBSERVABILITY.md</c> §1).
/// </summary>
public static partial class RuntimeLogMessages
{
    /// <summary>
    /// Logs the start of an observed execution boundary.
    /// </summary>
    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Debug,
        Message = "Execution started stage={Stage} tenant={TenantId} spider={SpiderId} run={RunId} task={TaskId} attempt={Attempt} request={RequestId}")]
    public static partial void ExecutionStarted(
        ILogger logger,
        ExecutionStage stage,
        string? tenantId,
        string? spiderId,
        long? runId,
        long? taskId,
        long? attempt,
        long? requestId);

    /// <summary>
    /// Logs completion of an observed execution boundary.
    /// </summary>
    [LoggerMessage(
        EventId = 1002,
        Level = LogLevel.Information,
        Message = "Execution completed stage={Stage} outcome={Outcome} duration_ms={DurationMs:F2} wait_ms={WaitDurationMs:F2} wait_reason={WaitReason} tenant={TenantId} spider={SpiderId} run={RunId} task={TaskId} attempt={Attempt} request={RequestId} error_category={ErrorCategory}")]
    public static partial void ExecutionCompleted(
        ILogger logger,
        ExecutionStage stage,
        ExecutionOutcomeKind outcome,
        double durationMs,
        double waitDurationMs,
        ResourceWaitReason waitReason,
        string? tenantId,
        string? spiderId,
        long? runId,
        long? taskId,
        long? attempt,
        long? requestId,
        string? errorCategory);

    /// <summary>
    /// Logs an isolated observer failure subject to rate limiting.
    /// </summary>
    [LoggerMessage(
        EventId = 1099,
        Level = LogLevel.Warning,
        Message = "Isolated observer error suppressed stage={Stage} total_errors={TotalErrors} detail={ErrorSummary}")]
    public static partial void ObserverFailure(
        ILogger logger,
        ExecutionStage stage,
        long totalErrors,
        string errorSummary);
}
