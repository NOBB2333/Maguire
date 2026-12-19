using System.Collections.Concurrent;
using System.Diagnostics;
using Maguire.Abstractions.Observability;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Passive <see cref="IExecutionObserver"/> that isolates inner observer faults, starts/stops W3C <see cref="Activity"/>
/// spans on <see cref="RuntimeTelemetry.ActivitySource"/>, records low-cardinality <see cref="RuntimeTelemetry"/> metrics,
/// and rate-limits warning logs without ever modifying business execution outcomes (<c>11-OBSERVABILITY.md</c> §2, <c>D11</c>).
/// </summary>
public sealed class FaultIsolatedExecutionObserver : IExecutionObserver
{
    private const int MaxTrackedActivities = 4096;

    private readonly IReadOnlyList<IExecutionObserver> _innerObservers;
    private readonly RuntimeTelemetry _telemetry;
    private readonly ILogger _logger;
    private readonly TimeSpan _warningCooldown;
    private readonly ConcurrentDictionary<ActivityCorrelationKey, Activity> _activeActivities = new();
    private long _lastWarningTimestamp;

    /// <summary>
    /// Initializes a new <see cref="FaultIsolatedExecutionObserver"/>.
    /// </summary>
    public FaultIsolatedExecutionObserver(
        IEnumerable<IExecutionObserver>? innerObservers = null,
        RuntimeTelemetry? telemetry = null,
        ILogger<FaultIsolatedExecutionObserver>? logger = null,
        TimeSpan? warningCooldown = null)
    {
        _innerObservers = innerObservers?.ToArray() ?? Array.Empty<IExecutionObserver>();
        _telemetry = telemetry ?? new RuntimeTelemetry();
        _logger = (ILogger?)logger ?? NullLogger.Instance;
        _warningCooldown = warningCooldown ?? TimeSpan.FromSeconds(1);
    }

    /// <summary>
    /// Gets the underlying <see cref="RuntimeTelemetry"/>.
    /// </summary>
    public RuntimeTelemetry Telemetry => _telemetry;

    /// <inheritdoc />
    public void OnStarted(in ExecutionInfo info)
    {
        try
        {
            Activity? activity = _telemetry.StartActivity(in info);
            if (activity is not null)
            {
                ActivityCorrelationKey key = CreateCorrelationKey(
                    info.Stage,
                    info.RunId?.Value,
                    info.TaskId?.Value,
                    info.Attempt?.Value,
                    info.RequestId);

                if (_activeActivities.Count >= MaxTrackedActivities)
                {
                    PruneOrphanedActivities();
                }

                if (_activeActivities.TryRemove(key, out Activity? stale))
                {
                    stale.Dispose();
                }

                _activeActivities[key] = activity;
            }

            _telemetry.RecordStarted(info.Stage);
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                RuntimeLogMessages.ExecutionStarted(
                    _logger,
                    info.Stage,
                    info.TenantId?.Value,
                    info.SpiderId?.Value,
                    info.RunId?.Value,
                    info.TaskId?.Value,
                    info.Attempt?.Value,
                    info.RequestId);
            }
        }
        catch (Exception ex)
        {
            HandleObserverException(info.Stage, ex);
        }

        foreach (IExecutionObserver observer in _innerObservers)
        {
            try
            {
                observer.OnStarted(in info);
            }
            catch (Exception ex)
            {
                HandleObserverException(info.Stage, ex);
            }
        }
    }

    /// <inheritdoc />
    public void OnCompleted(in ExecutionOutcome outcome)
    {
        try
        {
            ActivityCorrelationKey key = CreateCorrelationKey(
                outcome.Stage,
                outcome.RunId?.Value,
                outcome.TaskId?.Value,
                outcome.Attempt?.Value,
                outcome.RequestId);

            if (!_activeActivities.TryRemove(key, out Activity? activity))
            {
                Activity? current = Activity.Current;
                if (current is not null &&
                    string.Equals(current.Source.Name, RuntimeTelemetry.InstrumentationName, StringComparison.Ordinal) &&
                    string.Equals(current.OperationName, RuntimeTelemetry.GetActivityName(outcome.Stage), StringComparison.Ordinal))
                {
                    activity = current;
                }
            }

            _telemetry.StopActivity(activity, in outcome);
            _telemetry.RecordCompleted(in outcome);
            if (_logger.IsEnabled(LogLevel.Information))
            {
                RuntimeLogMessages.ExecutionCompleted(
                    _logger,
                    outcome.Stage,
                    outcome.Outcome,
                    outcome.DurationMs,
                    outcome.WaitDurationMs,
                    outcome.WaitReason,
                    outcome.TenantId?.Value,
                    outcome.SpiderId?.Value,
                    outcome.RunId?.Value,
                    outcome.TaskId?.Value,
                    outcome.Attempt?.Value,
                    outcome.RequestId,
                    outcome.ErrorCategory);
            }
        }
        catch (Exception ex)
        {
            HandleObserverException(outcome.Stage, ex);
        }

        foreach (IExecutionObserver observer in _innerObservers)
        {
            try
            {
                observer.OnCompleted(in outcome);
            }
            catch (Exception ex)
            {
                HandleObserverException(outcome.Stage, ex);
            }
        }
    }

    private void PruneOrphanedActivities()
    {
        int removed = 0;
        foreach (KeyValuePair<ActivityCorrelationKey, Activity> kvp in _activeActivities)
        {
            if (_activeActivities.TryRemove(kvp.Key, out Activity? orphaned))
            {
                orphaned.Dispose();
                if (++removed >= 256)
                {
                    break;
                }
            }
        }
    }

    private static ActivityCorrelationKey CreateCorrelationKey(
        ExecutionStage stage,
        long? runId,
        long? taskId,
        long? attempt,
        long? requestId) =>
        new(stage, runId ?? 0L, taskId ?? 0L, attempt ?? 0L, requestId ?? 0L);

    private void HandleObserverException(ExecutionStage stage, Exception ex)
    {
        try
        {
            _telemetry.RecordObserverError(stage);
            long now = Stopwatch.GetTimestamp();
            long previous = Volatile.Read(ref _lastWarningTimestamp);

            if (previous == 0 || Stopwatch.GetElapsedTime(previous, now) >= _warningCooldown)
            {
                if (Interlocked.CompareExchange(ref _lastWarningTimestamp, now, previous) == previous)
                {
                    if (_logger.IsEnabled(LogLevel.Warning))
                    {
                        RuntimeLogMessages.ObserverFailure(
                            _logger,
                            stage,
                            _telemetry.ObserverErrorCount,
                            LogRedactor.SanitizeException(ex, 256));
                    }
                }
            }
        }
        catch
        {
            // Never allow observer diagnostics to throw back into execution hot paths.
        }
    }

    private readonly record struct ActivityCorrelationKey(
        ExecutionStage Stage,
        long RunId,
        long TaskId,
        long Attempt,
        long RequestId);
}
