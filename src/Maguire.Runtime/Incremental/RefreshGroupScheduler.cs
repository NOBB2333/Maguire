namespace Maguire.Runtime.Incremental;

/// <summary>
/// Refresh scheduling policy for a logical refresh group (e.g., price, inventory, catalog metadata)
/// enforcing a hard maximum SLA interval (<c>TECHNICAL-SPEC.md</c> §11.1, Layer 1).
/// </summary>
/// <param name="GroupId">Logical refresh group identifier.</param>
/// <param name="MinInterval">Minimum refresh interval applied immediately after a change is observed.</param>
/// <param name="MaxSlaInterval">Hard maximum refresh interval ceiling; unchanged items never back off beyond this bound.</param>
/// <param name="BackoffMultiplierOnUnchanged">Exponential backoff multiplier applied per consecutive unchanged check (<c>&gt;= 1.0</c>).</param>
public sealed record RefreshGroupPolicy(
    string GroupId,
    TimeSpan MinInterval,
    TimeSpan MaxSlaInterval,
    double BackoffMultiplierOnUnchanged = 2.0)
{
    /// <summary>
    /// Validates policy bounds.
    /// </summary>
    public void Validate()
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(GroupId);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(MinInterval, TimeSpan.Zero);
        if (MaxSlaInterval < MinInterval)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxSlaInterval),
                "MaxSlaInterval must be >= MinInterval.");
        }

        if (double.IsNaN(BackoffMultiplierOnUnchanged) ||
            double.IsInfinity(BackoffMultiplierOnUnchanged) ||
            BackoffMultiplierOnUnchanged < 1.0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(BackoffMultiplierOnUnchanged),
                "BackoffMultiplierOnUnchanged must be finite and >= 1.0.");
        }
    }
}

/// <summary>
/// Deterministic next-check schedule decision produced by <see cref="RefreshGroupScheduler"/>.
/// </summary>
/// <param name="NextCheckAtUtc">Next due check timestamp in UTC.</param>
/// <param name="AppliedInterval">Computed interval strictly within <c>[MinInterval, MaxSlaInterval]</c>.</param>
/// <param name="NextConsecutiveUnchangedCount">Updated consecutive unchanged check counter.</param>
public readonly record struct RefreshScheduleDecision(
    DateTimeOffset NextCheckAtUtc,
    TimeSpan AppliedInterval,
    int NextConsecutiveUnchangedCount);

/// <summary>
/// Layer 1 incremental refresh scheduler that dynamically adapts check cadence per refresh group
/// while strictly guaranteeing <c>AppliedInterval &lt;= MaxSlaInterval</c> (<c>TECHNICAL-SPEC.md</c> §11.1).
/// </summary>
public static class RefreshGroupScheduler
{
    /// <summary>
    /// Computes the next check timestamp from <paramref name="policy"/>, change observation, and consecutive unchanged count.
    /// </summary>
    public static RefreshScheduleDecision ComputeNextCheckAt(
        RefreshGroupPolicy policy,
        DateTimeOffset utcNow,
        bool changed,
        int consecutiveUnchangedCount)
    {
        ArgumentNullException.ThrowIfNull(policy);
        policy.Validate();
        ArgumentOutOfRangeException.ThrowIfNegative(consecutiveUnchangedCount);

        DateTimeOffset now = utcNow.ToUniversalTime();
        if (changed)
        {
            return new RefreshScheduleDecision(
                now + policy.MinInterval,
                policy.MinInterval,
                NextConsecutiveUnchangedCount: 0);
        }

        int nextUnchangedCount = checked(consecutiveUnchangedCount + 1);
        double maxTicks = policy.MaxSlaInterval.Ticks;
        double minTicks = policy.MinInterval.Ticks;

        double scaledTicks;
        if (policy.BackoffMultiplierOnUnchanged == 1.0)
        {
            scaledTicks = minTicks;
        }
        else
        {
            double factor = Math.Pow(policy.BackoffMultiplierOnUnchanged, Math.Min(nextUnchangedCount, 62));
            scaledTicks = double.IsInfinity(factor) || double.IsNaN(factor)
                ? maxTicks
                : minTicks * factor;
        }

        long boundedTicks = scaledTicks >= maxTicks
            ? policy.MaxSlaInterval.Ticks
            : Math.Clamp((long)Math.Ceiling(scaledTicks), policy.MinInterval.Ticks, policy.MaxSlaInterval.Ticks);

        TimeSpan interval = TimeSpan.FromTicks(boundedTicks);
        return new RefreshScheduleDecision(
            now + interval,
            interval,
            nextUnchangedCount);
    }
}
