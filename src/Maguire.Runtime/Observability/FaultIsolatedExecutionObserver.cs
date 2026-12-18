using System.Diagnostics;
using Maguire.Abstractions.Observability;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Passive <see cref="IExecutionObserver"/> that isolates inner observer faults, records <see cref="RuntimeTelemetry"/>,
/// and rate-limits warning logs without ever modifying business execution outcomes (<c>11-OBSERVABILITY.md</c> §2, <c>D11</c>).
/// </summary>
public sealed class FaultIsolatedExecutionObserver : IExecutionObserver
{
    private readonly IReadOnlyList<IExecutionObserver> _innerObservers;
    private readonly RuntimeTelemetry _telemetry;
    private readonly ILogger _logger;
    private readonly TimeSpan _warningCooldown;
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
}
