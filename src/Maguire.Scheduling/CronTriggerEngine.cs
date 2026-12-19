using System.Globalization;
using Cronos;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Scheduling;

/// <summary>
/// Configuration options for <see cref="CronTriggerEngine"/>.
/// </summary>
public sealed class CronTriggerEngineOptions
{
    /// <summary>
    /// Gets or sets the <see cref="System.TimeProvider"/> used for computing initial schedules and evaluation timestamps.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;

    /// <summary>
    /// Gets or sets the grace window within which a slightly delayed trigger is not considered a misfire (defaults to 5 seconds).
    /// </summary>
    public TimeSpan MisfireGraceThreshold { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the maximum number of due plans evaluated per <see cref="CronTriggerEngine.TriggerDuePlansAsync"/> sweep.
    /// </summary>
    public int MaxPlansPerSweep { get; init; } = 256;
}

/// <summary>
/// Durable <see cref="ITriggerEngine"/> backed by <see cref="Cronos"/> for Cron parsing/DST evaluation
/// and <see cref="ITriggerStore"/> for atomic occurrence-plus-Run persistence (<c>TECHNICAL-SPEC.md</c> §8.3, <c>A09</c>, <c>P17</c>).
/// Never relies on Quartz or Hangfire.
/// </summary>
public sealed class CronTriggerEngine : ITriggerEngine
{
    private const int MaxExclusionSkipIterations = 1000;

    private readonly ITriggerStore _store;
    private readonly CronTriggerEngineOptions _options;

    /// <summary>
    /// Initializes a new <see cref="CronTriggerEngine"/>.
    /// </summary>
    public CronTriggerEngine(ITriggerStore store, CronTriggerEngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _store = store;
        _options = options ?? new CronTriggerEngineOptions();
        if (_options.MisfireGraceThreshold < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MisfireGraceThreshold cannot be negative.");
        }

        if (_options.MaxPlansPerSweep <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxPlansPerSweep must be positive.");
        }
    }

    /// <inheritdoc />
    public async ValueTask RegisterPlanAsync(TriggerPlanSpec plan, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ValidatePlanSpec(plan);

        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        DateTimeOffset? initialNextFire = ComputeInitialNextFire(plan, now);
        await _store.UpsertPlanAsync(plan, initialNextFire, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<int> TriggerDuePlansAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        IReadOnlyList<TriggerFiredRunInfo> firedRuns = await TriggerDuePlansDetailedAsync(utcNow, ct).ConfigureAwait(false);
        return firedRuns.Count;
    }

    /// <summary>
    /// Evaluates due plans at <paramref name="utcNow"/> and returns details of every newly created <see cref="RunId"/>
    /// so coordinators can emit authoritative <c>ExecutionStage.Run</c> start telemetry (<c>Q10</c>).
    /// </summary>
    public async ValueTask<IReadOnlyList<TriggerFiredRunInfo>> TriggerDuePlansDetailedAsync(
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        DateTimeOffset now = utcNow.ToUniversalTime();
        IReadOnlyList<TriggerPlanStateRecord> duePlans = await _store
            .GetDuePlansAsync(now, _options.MaxPlansPerSweep, ct)
            .ConfigureAwait(false);

        List<TriggerFiredRunInfo> firedRuns = [];
        foreach (TriggerPlanStateRecord state in duePlans)
        {
            ct.ThrowIfCancellationRequested();
            if (!state.Plan.Enabled || state.NextFireAtUtc is not DateTimeOffset nextDue)
            {
                continue;
            }

            if (nextDue > now)
            {
                continue;
            }

            await ProcessDuePlanAsync(state, nextDue, now, firedRuns, ct).ConfigureAwait(false);
        }

        return firedRuns;
    }

    /// <inheritdoc />
    public ValueTask<bool> PausePlanAsync(string planId, CancellationToken ct = default) =>
        _store.SetPlanEnabledAsync(planId, enabled: false, ct);

    /// <inheritdoc />
    public ValueTask<bool> ResumePlanAsync(string planId, CancellationToken ct = default) =>
        _store.SetPlanEnabledAsync(planId, enabled: true, ct);

    /// <summary>
    /// Computes all scheduled fire timestamps for <paramref name="plan"/> within [<paramref name="fromUtc"/>, <paramref name="toUtc"/>],
    /// honoring DST transitions in <see cref="TriggerPlanSpec.TimeZoneId"/> and <see cref="TriggerPlanSpec.ExcludedDates"/>.
    /// </summary>
    public static IReadOnlyList<DateTimeOffset> PreviewOccurrences(
        TriggerPlanSpec plan,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ValidatePlanSpec(plan);

        TimeZoneInfo tz = ResolveTimeZone(plan.TimeZoneId);
        HashSet<DateOnly>? excluded = plan.ExcludedDates is { Count: > 0 }
            ? [.. plan.ExcludedDates]
            : null;

        List<DateTimeOffset> results = [];

        if (plan.OneShotAtUtc is DateTimeOffset oneShot)
        {
            DateTimeOffset utcShot = oneShot.ToUniversalTime();
            if (utcShot >= fromUtc && utcShot <= toUtc && !IsExcluded(utcShot, tz, excluded))
            {
                results.Add(utcShot);
            }

            return results;
        }

        if (!string.IsNullOrWhiteSpace(plan.CronExpression))
        {
            CronExpression cron = ParseCron(plan.CronExpression);
            foreach (DateTimeOffset occ in cron.GetOccurrences(
                fromUtc.ToUniversalTime(),
                toUtc.ToUniversalTime(),
                tz,
                fromInclusive: true,
                toInclusive: true))
            {
                DateTimeOffset utcOcc = occ.ToUniversalTime();
                if (!IsExcluded(utcOcc, tz, excluded))
                {
                    results.Add(utcOcc);
                }
            }

            return results;
        }

        if (plan.Interval is TimeSpan interval)
        {
            DateTimeOffset cursor = fromUtc.ToUniversalTime();
            while (cursor <= toUtc.ToUniversalTime())
            {
                if (!IsExcluded(cursor, tz, excluded))
                {
                    results.Add(cursor);
                }

                cursor = cursor.Add(interval);
            }
        }

        return results;
    }

    private async ValueTask<int> ProcessDuePlanAsync(
        TriggerPlanStateRecord state,
        DateTimeOffset firstDueUtc,
        DateTimeOffset nowUtc,
        List<TriggerFiredRunInfo> firedRuns,
        CancellationToken ct)
    {
        TriggerPlanSpec plan = state.Plan;
        TimeZoneInfo tz = ResolveTimeZone(plan.TimeZoneId);
        HashSet<DateOnly>? excluded = plan.ExcludedDates is { Count: > 0 }
            ? [.. plan.ExcludedDates]
            : null;

        bool isOneShot = plan.OneShotAtUtc.HasValue &&
                         string.IsNullOrWhiteSpace(plan.CronExpression) &&
                         !plan.Interval.HasValue;

        List<DateTimeOffset> dueOccurrences = CollectDueOccurrences(plan, firstDueUtc, nowUtc, tz, excluded);
        if (dueOccurrences.Count == 0)
        {
            return 0;
        }

        DateTimeOffset lastDue = dueOccurrences[^1];
        DateTimeOffset? nextFuture = isOneShot
            ? null
            : ComputeNextNonExcludedOccurrence(plan, lastDue, tz, excluded);

        // Advance past any remaining missed occurrences if policy is Skip or FireOnceCoalesced.
        bool isMisfire = (nowUtc - firstDueUtc) > _options.MisfireGraceThreshold;

        if (isMisfire && plan.MisfirePolicy == MisfirePolicy.Skip)
        {
            DateTimeOffset? afterNow = isOneShot
                ? null
                : ComputeNextNonExcludedOccurrence(plan, nowUtc, tz, excluded);

            TriggeredOccurrenceRecord? committed = await _store.TryFireOccurrenceAsync(new TriggerFireRequest(
                plan.PlanId,
                plan.ScheduleRevision,
                firstDueUtc,
                afterNow,
                nowUtc,
                RunRequest: null,
                plan.OverlapPolicy,
                MarkPlanCompleted: isOneShot,
                SkipStatus: "Skipped",
                Reason: "MisfireSkipped",
                AdvancePlanCursor: true), ct).ConfigureAwait(false);

            if (committed is not null)
            {
                foreach (DateTimeOffset extra in dueOccurrences)
                {
                    if (extra == firstDueUtc)
                    {
                        continue;
                    }

                    await _store.TryFireOccurrenceAsync(new TriggerFireRequest(
                        plan.PlanId,
                        plan.ScheduleRevision,
                        extra,
                        NextFireAtUtc: null,
                        nowUtc,
                        RunRequest: null,
                        plan.OverlapPolicy,
                        MarkPlanCompleted: false,
                        SkipStatus: "Skipped",
                        Reason: "MisfireSkipped",
                        AdvancePlanCursor: false), ct).ConfigureAwait(false);
                }
            }

            return 0;
        }

        if (isMisfire && plan.MisfirePolicy == MisfirePolicy.FireOnceCoalesced)
        {
            DateTimeOffset coalescedSlot = dueOccurrences[^1];
            DateTimeOffset? afterNow = isOneShot
                ? null
                : ComputeNextNonExcludedOccurrence(plan, nowUtc, tz, excluded);

            TriggeredOccurrenceRecord? committed = await TryFireOrRecordFailureAsync(
                plan,
                new TriggerFireRequest(
                    plan.PlanId,
                    plan.ScheduleRevision,
                    coalescedSlot,
                    afterNow,
                    nowUtc,
                    BuildRunRequest(plan, coalescedSlot),
                    plan.OverlapPolicy,
                    MarkPlanCompleted: isOneShot,
                    AdvancePlanCursor: true),
                ct).ConfigureAwait(false);

            if (committed is not null)
            {
                for (int i = 0; i < dueOccurrences.Count - 1; i++)
                {
                    await _store.TryFireOccurrenceAsync(new TriggerFireRequest(
                        plan.PlanId,
                        plan.ScheduleRevision,
                        dueOccurrences[i],
                        NextFireAtUtc: null,
                        nowUtc,
                        RunRequest: null,
                        plan.OverlapPolicy,
                        MarkPlanCompleted: false,
                        SkipStatus: "Skipped",
                        Reason: "MisfireCoalesced",
                        AdvancePlanCursor: false), ct).ConfigureAwait(false);
                }
            }

            if (committed is not null && committed.CreatedRunId is RunId createdRunId)
            {
                firedRuns.Add(new TriggerFiredRunInfo(createdRunId, plan.TenantId, plan.SpiderId, plan.PlanId));
                return 1;
            }

            return 0;
        }

        // CatchUpBounded (or normal non-misfire fire):
        int maxToFire = plan.MisfirePolicy == MisfirePolicy.CatchUpBounded
            ? Math.Max(1, plan.MaxCatchUpCount)
            : 1;

        int limit = Math.Min(dueOccurrences.Count, maxToFire);
        int createdRuns = 0;
        bool abortedByConcurrentCoordinator = false;

        for (int i = 0; i < limit; i++)
        {
            DateTimeOffset occ = dueOccurrences[i];
            DateTimeOffset? nextAfterThis;
            if (isOneShot)
            {
                nextAfterThis = null;
            }
            else if (i == limit - 1)
            {
                // Advance past ALL skipped backlog up to nowUtc so subsequent ticks never re-catchup beyond MaxCatchUpCount.
                DateTimeOffset baseAfter;
                if (occ > nowUtc)
                {
                    baseAfter = occ;
                }
                else if (plan.Interval is TimeSpan interval && interval > TimeSpan.Zero)
                {
                    long missedSteps = (nowUtc - occ).Ticks / interval.Ticks;
                    baseAfter = occ.AddTicks(missedSteps * interval.Ticks);
                }
                else
                {
                    baseAfter = nowUtc;
                }

                nextAfterThis = ComputeNextNonExcludedOccurrence(plan, baseAfter, tz, excluded);
            }
            else
            {
                nextAfterThis = dueOccurrences[i + 1];
            }

            TriggeredOccurrenceRecord? committed = await TryFireOrRecordFailureAsync(
                plan,
                new TriggerFireRequest(
                    plan.PlanId,
                    plan.ScheduleRevision,
                    occ,
                    nextAfterThis,
                    nowUtc,
                    BuildRunRequest(plan, occ),
                    plan.OverlapPolicy,
                    MarkPlanCompleted: isOneShot,
                    AdvancePlanCursor: true),
                ct).ConfigureAwait(false);

            if (committed is null)
            {
                // Another coordinator already committed this occurrence; stop processing stale snapshot.
                abortedByConcurrentCoordinator = true;
                break;
            }

            if (committed.CreatedRunId is RunId createdRunId)
            {
                firedRuns.Add(new TriggerFiredRunInfo(createdRunId, plan.TenantId, plan.SpiderId, plan.PlanId));
                createdRuns++;
            }
        }

        if (!abortedByConcurrentCoordinator && dueOccurrences.Count > limit)
        {
            for (int i = limit; i < dueOccurrences.Count; i++)
            {
                await _store.TryFireOccurrenceAsync(new TriggerFireRequest(
                    plan.PlanId,
                    plan.ScheduleRevision,
                    dueOccurrences[i],
                    NextFireAtUtc: null,
                    nowUtc,
                    RunRequest: null,
                    plan.OverlapPolicy,
                    MarkPlanCompleted: false,
                    SkipStatus: "Skipped",
                    Reason: "MisfireCoalesced",
                    AdvancePlanCursor: false), ct).ConfigureAwait(false);
            }
        }

        return createdRuns;
    }

    private async ValueTask<TriggeredOccurrenceRecord?> TryFireOrRecordFailureAsync(
        TriggerPlanSpec plan,
        TriggerFireRequest fireRequest,
        CancellationToken ct)
    {
        try
        {
            return await _store.TryFireOccurrenceAsync(fireRequest, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is PluginVersionConflictException or ArgumentException or UnauthorizedAccessException)
        {
            string reason = SanitizeFailureReason($"{ex.GetType().Name}: {ex.Message}");
            return await _store.TryFireOccurrenceAsync(
                fireRequest with
                {
                    RunRequest = null,
                    SkipStatus = "Failed",
                    Reason = reason,
                },
                ct).ConfigureAwait(false);
        }
    }

    private static string SanitizeFailureReason(string raw)
    {
        Span<char> buffer = raw.Length <= 256 ? stackalloc char[raw.Length] : new char[256];
        int len = 0;
        for (int i = 0; i < raw.Length && len < 256; i++)
        {
            char c = raw[i];
            buffer[len++] = char.IsControl(c) ? ' ' : c;
        }

        string cleaned = new string(buffer[..len]).Trim();
        return cleaned.Length == 0 ? "TriggerFailed" : cleaned;
    }

    private static List<DateTimeOffset> CollectDueOccurrences(
        TriggerPlanSpec plan,
        DateTimeOffset firstDueUtc,
        DateTimeOffset nowUtc,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excluded)
    {
        List<DateTimeOffset> results = [];

        if (plan.OneShotAtUtc.HasValue &&
            string.IsNullOrWhiteSpace(plan.CronExpression) &&
            !plan.Interval.HasValue)
        {
            if (firstDueUtc <= nowUtc && !IsExcluded(firstDueUtc, tz, excluded))
            {
                results.Add(firstDueUtc);
            }

            return results;
        }

        if (!string.IsNullOrWhiteSpace(plan.CronExpression))
        {
            CronExpression cron = ParseCron(plan.CronExpression);
            int safetyCap = Math.Max(64, plan.MaxCatchUpCount * 4);
            foreach (DateTimeOffset occ in cron.GetOccurrences(
                firstDueUtc.ToUniversalTime(),
                nowUtc.ToUniversalTime(),
                tz,
                fromInclusive: true,
                toInclusive: true))
            {
                DateTimeOffset utcOcc = occ.ToUniversalTime();
                if (!IsExcluded(utcOcc, tz, excluded))
                {
                    results.Add(utcOcc);
                    if (results.Count >= safetyCap)
                    {
                        break;
                    }
                }
            }

            if (results.Count == 0 && firstDueUtc <= nowUtc && !IsExcluded(firstDueUtc, tz, excluded))
            {
                results.Add(firstDueUtc);
            }

            return results;
        }

        if (plan.Interval is TimeSpan interval)
        {
            int safetyCap = Math.Max(64, plan.MaxCatchUpCount * 4);
            DateTimeOffset cursor = firstDueUtc.ToUniversalTime();
            while (cursor <= nowUtc && results.Count < safetyCap)
            {
                if (!IsExcluded(cursor, tz, excluded))
                {
                    results.Add(cursor);
                }

                cursor = cursor.Add(interval);
            }
        }

        return results;
    }

    private static DateTimeOffset? ComputeInitialNextFire(TriggerPlanSpec plan, DateTimeOffset nowUtc)
    {
        TimeZoneInfo tz = ResolveTimeZone(plan.TimeZoneId);
        HashSet<DateOnly>? excluded = plan.ExcludedDates is { Count: > 0 }
            ? [.. plan.ExcludedDates]
            : null;

        if (plan.OneShotAtUtc is DateTimeOffset oneShot &&
            string.IsNullOrWhiteSpace(plan.CronExpression) &&
            !plan.Interval.HasValue)
        {
            DateTimeOffset shot = oneShot.ToUniversalTime();
            return IsExcluded(shot, tz, excluded) ? null : shot;
        }

        return ComputeNextNonExcludedOccurrence(plan, nowUtc, tz, excluded);
    }

    private static DateTimeOffset? ComputeNextNonExcludedOccurrence(
        TriggerPlanSpec plan,
        DateTimeOffset fromUtc,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excluded)
    {
        DateTimeOffset cursor = fromUtc.ToUniversalTime();

        if (!string.IsNullOrWhiteSpace(plan.CronExpression))
        {
            CronExpression cron = ParseCron(plan.CronExpression);
            for (int i = 0; i < MaxExclusionSkipIterations; i++)
            {
                DateTimeOffset? candidate = cron.GetNextOccurrence(cursor, tz, inclusive: false);
                if (!candidate.HasValue)
                {
                    return null;
                }

                DateTimeOffset utcCandidate = candidate.Value.ToUniversalTime();
                if (!IsExcluded(utcCandidate, tz, excluded))
                {
                    return utcCandidate;
                }

                // Jump directly to the end of the excluded local day so high-frequency crons skip whole days in O(1).
                cursor = GetEndOfExcludedLocalDayUtc(utcCandidate, tz);
            }

            return null;
        }

        if (plan.Interval is TimeSpan interval)
        {
            for (int i = 0; i < MaxExclusionSkipIterations; i++)
            {
                cursor = cursor.Add(interval);
                if (!IsExcluded(cursor, tz, excluded))
                {
                    return cursor;
                }
            }
        }

        return null;
    }

    private static DateTimeOffset GetEndOfExcludedLocalDayUtc(DateTimeOffset utcTimestamp, TimeZoneInfo tz)
    {
        DateTimeOffset local = TimeZoneInfo.ConvertTime(utcTimestamp, tz);
        DateTime nextLocalMidnight = local.Date.AddDays(1);
        TimeSpan offset = tz.GetUtcOffset(nextLocalMidnight);
        DateTimeOffset nextDayUtc = new DateTimeOffset(nextLocalMidnight, offset).ToUniversalTime();
        return nextDayUtc.AddTicks(-1);
    }

    private static CreateRunRequest BuildRunRequest(TriggerPlanSpec plan, DateTimeOffset scheduledUtc)
    {
        SolutionId solutionId = plan.SolutionId ?? new SolutionId("default");
        SpiderVersionId version = plan.SpiderVersion ?? new SpiderVersionId("Maguire.Triggered", "1.0.0", "sha256:trigger");
        string prefix = string.IsNullOrWhiteSpace(plan.IdempotencyPrefix) ? $"trigger:{plan.PlanId}" : plan.IdempotencyPrefix.Trim();
        string idemKey = $"{prefix}:{scheduledUtc.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture)}";

        return new CreateRunRequest(
            plan.TenantId,
            solutionId,
            plan.SpiderId,
            version,
            RunId: null,
            IsInputSealed: plan.SealInput && !string.IsNullOrWhiteSpace(plan.TargetOperation),
            InitialState: RunState.Running,
            IdempotencyKey: idemKey,
            SourceKind: "Plan",
            PlanId: plan.PlanId);
    }

    private static CronExpression ParseCron(string expression)
    {
        string trimmed = expression.Trim();
        string[] parts = trimmed.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
        CronFormat format = parts.Length == 6 ? CronFormat.IncludeSeconds : CronFormat.Standard;
        return CronExpression.Parse(trimmed, format);
    }

    private static TimeZoneInfo ResolveTimeZone(string timeZoneId)
    {
        if (string.IsNullOrWhiteSpace(timeZoneId) || string.Equals(timeZoneId, "UTC", StringComparison.OrdinalIgnoreCase))
        {
            return TimeZoneInfo.Utc;
        }

        return TimeZoneInfo.FindSystemTimeZoneById(timeZoneId.Trim());
    }

    private static bool IsExcluded(DateTimeOffset utcTimestamp, TimeZoneInfo tz, HashSet<DateOnly>? excluded)
    {
        if (excluded is null || excluded.Count == 0)
        {
            return false;
        }

        DateTimeOffset local = TimeZoneInfo.ConvertTime(utcTimestamp, tz);
        return excluded.Contains(DateOnly.FromDateTime(local.DateTime));
    }

    private static void ValidatePlanSpec(TriggerPlanSpec plan)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(plan.PlanId);
        if (plan.Interval is TimeSpan interval && interval <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(plan), "Interval must be positive.");
        }

        if (string.IsNullOrWhiteSpace(plan.CronExpression) && !plan.Interval.HasValue && !plan.OneShotAtUtc.HasValue)
        {
            throw new ArgumentException("TriggerPlanSpec must specify CronExpression, Interval, or OneShotAtUtc.", nameof(plan));
        }

        if (!string.IsNullOrWhiteSpace(plan.CronExpression))
        {
            _ = ParseCron(plan.CronExpression);
        }

        _ = ResolveTimeZone(plan.TimeZoneId);
    }
}

/// <summary>
/// Summary of a <see cref="RunId"/> materialized when a scheduled trigger plan fires.
/// </summary>
public sealed record TriggerFiredRunInfo(
    RunId RunId,
    TenantId TenantId,
    SpiderId SpiderId,
    string PlanId);
