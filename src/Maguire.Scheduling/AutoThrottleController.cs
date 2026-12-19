using System.Collections.Concurrent;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Bounded feedback concurrency controller that adjusts target concurrency per scope based on observed latency
/// and transient error/throttle feedback while strictly respecting hard quota ceilings and bounded memory limits
/// (<c>08-CONCURRENCY-OPTIONS.md</c> §2, <c>P18</c>).
/// </summary>
public sealed class AutoThrottleController
{
    private readonly Lock _gate = new();
    private readonly AutoThrottleOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, ScopeThrottleState> _scopes = new(StringComparer.Ordinal);
    private double _ewmaLatencyMs;
    private double _ewmaErrorRate;
    private int _currentTarget;
    private int _evictionInProgress;

    /// <summary>
    /// Initializes a new <see cref="AutoThrottleController"/>.
    /// </summary>
    public AutoThrottleController(AutoThrottleOptions options, TimeProvider? timeProvider = null)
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

        if (options.MaxTrackedScopes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxTrackedScopes must be positive.");
        }

        if (options.IdleScopeEvictionThreshold <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "IdleScopeEvictionThreshold must be positive.");
        }

        _options = options;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _currentTarget = Math.Clamp(options.MinConcurrency, 0, options.MaxConcurrency);
        _ewmaLatencyMs = Math.Max(1.0, options.TargetLatency.TotalMilliseconds);
    }

    /// <summary>
    /// Gets the active configuration options.
    /// </summary>
    public AutoThrottleOptions Options => _options;

    /// <summary>
    /// Gets the current raw global adaptive concurrency target (without external hard quota clamping).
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
    /// Gets the number of distinct scope states currently tracked in memory (strictly bounded by <see cref="AutoThrottleOptions.MaxTrackedScopes"/>).
    /// </summary>
    public int TrackedScopeCount => _scopes.Count;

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
    /// Returns the effective concurrency ceiling for <paramref name="scopeKey"/> strictly bounded by
    /// <paramref name="hardQuotaCeiling"/>. Never overrides or increases any hard quota limit.
    /// </summary>
    public int GetEffectiveLimit(string scopeKey, int hardQuotaCeiling)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        ArgumentOutOfRangeException.ThrowIfNegative(hardQuotaCeiling);
        if (hardQuotaCeiling == 0)
        {
            return 0;
        }

        if (!_options.Enabled)
        {
            return hardQuotaCeiling;
        }

        long nowTs = _timeProvider.GetTimestamp();
        ScopeThrottleState state = GetOrCreateScopeState(scopeKey.Trim(), nowTs);
        int minFloor = Math.Min(_options.MinConcurrency, hardQuotaCeiling);
        int maxCap = Math.Min(_options.MaxConcurrency, hardQuotaCeiling);
        return Math.Clamp(state.GetTarget(nowTs), minFloor, maxCap);
    }

    /// <summary>
    /// Feeds a completed request latency and error/throttle signal to adjust global adaptive concurrency.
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
            UpdateMetrics(
                ref _ewmaLatencyMs,
                ref _ewmaErrorRate,
                ref _currentTarget,
                latencyMs,
                errorSample,
                isTransientThrottleOrError,
                hardQuotaCeiling,
                _options);
        }
    }

    /// <summary>
    /// Feeds a completed request latency and error/throttle signal for a specific <paramref name="scopeKey"/>
    /// to adjust that scope's adaptive concurrency target within <paramref name="hardQuotaCeiling"/>.
    /// </summary>
    public void RecordSample(string scopeKey, TimeSpan observedLatency, bool isTransientThrottleOrError, int hardQuotaCeiling)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scopeKey);
        if (!_options.Enabled)
        {
            return;
        }

        double latencyMs = Math.Max(0.1, observedLatency.TotalMilliseconds);
        double errorSample = isTransientThrottleOrError ? 1.0 : 0.0;
        long nowTs = _timeProvider.GetTimestamp();
        ScopeThrottleState state = GetOrCreateScopeState(scopeKey.Trim(), nowTs);
        state.RecordSample(latencyMs, errorSample, isTransientThrottleOrError, hardQuotaCeiling, nowTs, _options);
    }

    /// <summary>
    /// Evicts tracked scope entries that have been idle for at least <see cref="AutoThrottleOptions.IdleScopeEvictionThreshold"/>.
    /// </summary>
    public int EvictIdleScopes()
    {
        long nowTs = _timeProvider.GetTimestamp();
        int removed = 0;
        foreach (KeyValuePair<string, ScopeThrottleState> kvp in _scopes)
        {
            if (_timeProvider.GetElapsedTime(kvp.Value.LastTouchedTimestamp, nowTs) >= _options.IdleScopeEvictionThreshold)
            {
                if (_scopes.TryRemove(kvp.Key, out _))
                {
                    removed++;
                }
            }
        }

        return removed;
    }

    private ScopeThrottleState GetOrCreateScopeState(string scopeKey, long nowTs)
    {
        if (_scopes.TryGetValue(scopeKey, out ScopeThrottleState? existing))
        {
            existing.Touch(nowTs);
            return existing;
        }

        int initial = Math.Clamp(_options.MinConcurrency, 0, _options.MaxConcurrency);
        ScopeThrottleState created = new(initial, Math.Max(1.0, _options.TargetLatency.TotalMilliseconds), nowTs);
        ScopeThrottleState actual = _scopes.GetOrAdd(scopeKey, created);
        if (ReferenceEquals(actual, created) && _scopes.Count > _options.MaxTrackedScopes)
        {
            TrySweepOverCapacity(nowTs, protectKey: scopeKey);
        }

        return actual;
    }

    private void TrySweepOverCapacity(long nowTs, string protectKey)
    {
        if (Interlocked.Exchange(ref _evictionInProgress, 1) != 0)
        {
            return;
        }

        try
        {
            foreach (KeyValuePair<string, ScopeThrottleState> kvp in _scopes)
            {
                if (string.Equals(kvp.Key, protectKey, StringComparison.Ordinal))
                {
                    continue;
                }

                if (_timeProvider.GetElapsedTime(kvp.Value.LastTouchedTimestamp, nowTs) >= _options.IdleScopeEvictionThreshold)
                {
                    _scopes.TryRemove(kvp.Key, out _);
                }
            }

            if (_scopes.Count > _options.MaxTrackedScopes)
            {
                int excess = _scopes.Count - _options.MaxTrackedScopes;
                List<(string Key, long LastTs)> candidates = new(_scopes.Count);
                foreach (KeyValuePair<string, ScopeThrottleState> kvp in _scopes)
                {
                    if (!string.Equals(kvp.Key, protectKey, StringComparison.Ordinal))
                    {
                        candidates.Add((kvp.Key, kvp.Value.LastTouchedTimestamp));
                    }
                }

                candidates.Sort(static (a, b) => a.LastTs.CompareTo(b.LastTs));
                int removeCount = Math.Min(excess, candidates.Count);
                for (int i = 0; i < removeCount; i++)
                {
                    _scopes.TryRemove(candidates[i].Key, out _);
                }
            }
        }
        finally
        {
            Volatile.Write(ref _evictionInProgress, 0);
        }
    }

    private static void UpdateMetrics(
        ref double ewmaLatencyMs,
        ref double ewmaErrorRate,
        ref int currentTarget,
        double latencyMs,
        double errorSample,
        bool isTransientThrottleOrError,
        int hardQuotaCeiling,
        AutoThrottleOptions options)
    {
        ewmaLatencyMs = (ewmaLatencyMs * 0.8) + (latencyMs * 0.2);
        ewmaErrorRate = (ewmaErrorRate * 0.85) + (errorSample * 0.15);

        int maxCap = Math.Min(options.MaxConcurrency, Math.Max(0, hardQuotaCeiling));
        int minFloor = Math.Min(options.MinConcurrency, maxCap);

        if (isTransientThrottleOrError ||
            ewmaErrorRate > options.ErrorRateThreshold ||
            ewmaLatencyMs > (options.TargetLatency.TotalMilliseconds * 1.5))
        {
            // Multiplicative backoff on congestion.
            int decreased = Math.Max(minFloor, (int)Math.Floor(currentTarget * 0.75));
            if (decreased == currentTarget && currentTarget > minFloor)
            {
                decreased--;
            }

            currentTarget = Math.Clamp(decreased, minFloor, maxCap);
        }
        else if (ewmaLatencyMs <= options.TargetLatency.TotalMilliseconds &&
                 ewmaErrorRate <= (options.ErrorRateThreshold * 0.25))
        {
            // Additive increase strictly within hard quota ceiling.
            currentTarget = Math.Clamp(currentTarget + 1, minFloor, maxCap);
        }
    }

    private sealed class ScopeThrottleState(int initialTarget, double initialLatencyMs, long createdTs)
    {
        private readonly Lock _lock = new();
        private double _ewmaLatencyMs = initialLatencyMs;
        private double _ewmaErrorRate;
        private int _currentTarget = initialTarget;
        private long _lastTouchedTs = createdTs;

        public long LastTouchedTimestamp => Volatile.Read(ref _lastTouchedTs);

        public void Touch(long nowTs) => Volatile.Write(ref _lastTouchedTs, nowTs);

        public int GetTarget(long nowTs)
        {
            Volatile.Write(ref _lastTouchedTs, nowTs);
            using (_lock.EnterScope())
            {
                return _currentTarget;
            }
        }

        public void RecordSample(
            double latencyMs,
            double errorSample,
            bool isTransientThrottleOrError,
            int hardQuotaCeiling,
            long nowTs,
            AutoThrottleOptions options)
        {
            Volatile.Write(ref _lastTouchedTs, nowTs);
            using (_lock.EnterScope())
            {
                UpdateMetrics(
                    ref _ewmaLatencyMs,
                    ref _ewmaErrorRate,
                    ref _currentTarget,
                    latencyMs,
                    errorSample,
                    isTransientThrottleOrError,
                    hardQuotaCeiling,
                    options);
            }
        }
    }
}
