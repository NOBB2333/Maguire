using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Bounded feedback concurrency controller that adjusts a target concurrency level based on observed latency
/// and transient error/throttle feedback while strictly respecting hard quota ceilings (<c>08-CONCURRENCY-OPTIONS.md</c> §2).
/// </summary>
public sealed class AutoThrottleController
{
    private readonly Lock _gate = new();
    private readonly AutoThrottleOptions _options;
    private double _ewmaLatencyMs;
    private double _ewmaErrorRate;
    private int _currentTarget;

    /// <summary>
    /// Initializes a new <see cref="AutoThrottleController"/>.
    /// </summary>
    public AutoThrottleController(AutoThrottleOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.MinConcurrency < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MinConcurrency cannot be negative.");
        }

        if (options.MaxConcurrency < options.MinConcurrency)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConcurrency must be >= MinConcurrency.");
        }

        _options = options;
        _currentTarget = Math.Clamp(options.MinConcurrency, 0, options.MaxConcurrency);
        _ewmaLatencyMs = Math.Max(1.0, options.TargetLatency.TotalMilliseconds);
    }

    /// <summary>
    /// Gets the current raw adaptive concurrency target (without external hard quota clamping).
    /// </summary>
    public int CurrentTarget
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _currentTarget;
            }
        }
    }

    /// <summary>
    /// Returns the effective concurrency ceiling strictly bounded by <paramref name="hardQuotaCeiling"/>.
    /// Never overrides or increases any hard quota limit.
    /// </summary>
    public int GetEffectiveLimit(int hardQuotaCeiling)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(hardQuotaCeiling);
        if (hardQuotaCeiling == 0)
        {
            return 0;
        }

        if (!_options.Enabled)
        {
            return hardQuotaCeiling;
        }

        int minFloor = Math.Min(_options.MinConcurrency, hardQuotaCeiling);
        int maxCap = Math.Min(_options.MaxConcurrency, hardQuotaCeiling);

        using (_gate.EnterScope())
        {
            return Math.Clamp(_currentTarget, minFloor, maxCap);
        }
    }

    /// <summary>
    /// Feeds a completed request latency and error/throttle signal to adjust adaptive concurrency.
    /// </summary>
    public void RecordSample(TimeSpan observedLatency, bool isTransientThrottleOrError, int hardQuotaCeiling)
    {
        if (!_options.Enabled)
        {
            return;
        }

        double latencyMs = Math.Max(0.1, observedLatency.TotalMilliseconds);
        double errorSample = isTransientThrottleOrError ? 1.0 : 0.0;

        using (_gate.EnterScope())
        {
            _ewmaLatencyMs = (_ewmaLatencyMs * 0.8) + (latencyMs * 0.2);
            _ewmaErrorRate = (_ewmaErrorRate * 0.85) + (errorSample * 0.15);

            int maxCap = Math.Min(_options.MaxConcurrency, Math.Max(0, hardQuotaCeiling));
            int minFloor = Math.Min(_options.MinConcurrency, maxCap);

            if (isTransientThrottleOrError ||
                _ewmaErrorRate > _options.ErrorRateThreshold ||
                _ewmaLatencyMs > (_options.TargetLatency.TotalMilliseconds * 1.5))
            {
                // Multiplicative backoff on congestion.
                int decreased = Math.Max(minFloor, (int)Math.Floor(_currentTarget * 0.75));
                if (decreased == _currentTarget && _currentTarget > minFloor)
                {
                    decreased--;
                }

                _currentTarget = Math.Clamp(decreased, minFloor, maxCap);
            }
            else if (_ewmaLatencyMs <= _options.TargetLatency.TotalMilliseconds &&
                     _ewmaErrorRate <= (_options.ErrorRateThreshold * 0.25))
            {
                // Additive increase within hard quota ceiling.
                _currentTarget = Math.Clamp(_currentTarget + 1, minFloor, maxCap);
            }
        }
    }
}
