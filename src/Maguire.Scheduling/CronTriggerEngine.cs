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
            // All due occurrences in [firstDueUtc, nowUtc] were excluded by ExcludedDates:
            // advance next_fire_at_utc past nowUtc (and complete excluded one-shots) so due polling never loops!
            DateTimeOffset? nextAfterExcluded = isOneShot
                ? null
                : ComputeNextNonExcludedOccurrence(plan, nowUtc, tz, excluded);

            await _store.TryFireOccurrenceAsync(new TriggerFireRequest(
                plan.PlanId,
                plan.ScheduleRevision,
                firstDueUtc,
                nextAfterExcluded,
                nowUtc,
                RunRequest: null,
                plan.OverlapPolicy,
                MarkPlanCompleted: isOneShot,
                SkipStatus: "Skipped",
                Reason: "ExcludedDate",
                AdvancePlanCursor: true), ct).ConfigureAwait(false);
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
        DateTimeOffset startUtc = firstDueUtc.ToUniversalTime();
        DateTimeOffset endUtc = nowUtc.ToUniversalTime();

        if (plan.OneShotAtUtc.HasValue &&
            string.IsNullOrWhiteSpace(plan.CronExpression) &&
            !plan.Interval.HasValue)
        {
            if (startUtc <= endUtc && !IsExcluded(startUtc, tz, excluded))
            {
                results.Add(startUtc);
            }

            return results;
        }

        int safetyCap = Math.Max(64, plan.MaxCatchUpCount * 4);
        bool needLatestCoalesced = plan.MisfirePolicy == MisfirePolicy.FireOnceCoalesced;

        if (!string.IsNullOrWhiteSpace(plan.CronExpression))
        {
            CronExpression cron = ParseCron(plan.CronExpression);
            if (needLatestCoalesced)
            {
                // Ensure long downtime fires the TRUE LATEST due occurrence <= nowUtc (never truncated by safetyCap!),
                // using exponentially expanding backward lookback windows and O(1) excluded-day jumping.
                DateTimeOffset? latest = FindLatestDueCronOccurrence(cron, startUtc, endUtc, tz, excluded);
                if (latest.HasValue)
                {
                    CollectBoundedCronWindow(cron, startUtc, latest.Value, tz, excluded, safetyCap - 1, results);
                    if (results.Count == 0 || results[^1] != latest.Value)
                    {
                        results.Add(latest.Value);
                    }
                }
            }
            else
            {
                CollectBoundedCronWindow(cron, startUtc, endUtc, tz, excluded, safetyCap, results);
            }

            if (results.Count == 0 && startUtc <= endUtc && !IsExcluded(startUtc, tz, excluded))
            {
                results.Add(startUtc);
            }

            return results;
        }

        if (plan.Interval is TimeSpan interval && interval > TimeSpan.Zero)
        {
            if (needLatestCoalesced && startUtc <= endUtc)
            {
                // Compute the EXACT latest due interval occurrence in O(1) arithmetic regardless of downtime duration.
                long totalSteps = (endUtc - startUtc).Ticks / interval.Ticks;
                DateTimeOffset latestCandidate = startUtc.AddTicks(totalSteps * interval.Ticks);
                DateTimeOffset? latestNonExcluded = FindLatestNonExcludedIntervalOccurrence(
                    startUtc,
                    latestCandidate,
                    interval,
                    tz,
                    excluded);

                if (latestNonExcluded.HasValue)
                {
                    long latestSteps = (latestNonExcluded.Value - startUtc).Ticks / interval.Ticks;
                    long tailStartStep = Math.Max(0, latestSteps - (safetyCap - 1));
                    DateTimeOffset cursor = startUtc.AddTicks(tailStartStep * interval.Ticks);
                    while (cursor < latestNonExcluded.Value && results.Count < safetyCap - 1)
                    {
                        if (!IsExcluded(cursor, tz, excluded))
                        {
                            results.Add(cursor);
                        }

                        cursor = cursor.Add(interval);
                    }

                    results.Add(latestNonExcluded.Value);
                }

                return results;
            }

            DateTimeOffset cur = startUtc;
            while (cur <= endUtc && results.Count < safetyCap)
            {
                if (!IsExcluded(cur, tz, excluded))
                {
                    results.Add(cur);
                }

                cur = cur.Add(interval);
            }
        }

        return results;
    }

    private static void CollectBoundedCronWindow(
        CronExpression cron,
        DateTimeOffset fromUtc,
        DateTimeOffset toUtc,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excluded,
        int maxCount,
        List<DateTimeOffset> destination)
    {
        if (maxCount <= 0 || fromUtc > toUtc)
        {
            return;
        }

        DateTimeOffset cursor = fromUtc;
        bool inclusive = true;
        int guard = 0;
        while (destination.Count < maxCount && guard++ < MaxExclusionSkipIterations + maxCount)
        {
            DateTimeOffset? next = cron.GetNextOccurrence(cursor, tz, inclusive);
            if (!next.HasValue)
            {
                break;
            }

            DateTimeOffset utcNext = next.Value.ToUniversalTime();
            if (utcNext > toUtc)
            {
                break;
            }

            if (IsExcluded(utcNext, tz, excluded))
            {
                cursor = GetEndOfExcludedLocalDayUtc(utcNext, tz);
                inclusive = false;
                continue;
            }

            destination.Add(utcNext);
            cursor = utcNext;
            inclusive = false;
        }
    }

    private static DateTimeOffset? FindLatestDueCronOccurrence(
        CronExpression cron,
        DateTimeOffset firstDueUtc,
        DateTimeOffset nowUtc,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excluded)
    {
        if (firstDueUtc > nowUtc)
        {
            return null;
        }

        // Walk BACKWARDS in bounded local-day slices from nowUtc down to firstDueUtc:
        // - Excluded local days are skipped in O(1) without calling Cronos.
        // - On a non-excluded day, probe backwards in sub-day windows (1h -> full day) so even 6-field
        //   second-granularity crons (* * * * * *) find the exact latest due occurrence in microseconds
        //   instead of scanning millions of forward ticks!
        const int maxBackwardDaySlices = 1500; // > 4 years (covers leap-year Feb 29)
        DateTimeOffset sliceEnd = nowUtc;

        for (int daySlice = 0; daySlice < maxBackwardDaySlices && sliceEnd >= firstDueUtc; daySlice++)
        {
            DateTimeOffset dayStartUtc = GetStartOfLocalDayUtc(sliceEnd, tz);
            if (IsExcluded(sliceEnd, tz, excluded))
            {
                sliceEnd = dayStartUtc.AddTicks(-1);
                continue;
            }

            DateTimeOffset boundedDayStart = dayStartUtc > firstDueUtc ? dayStartUtc : firstDueUtc;

            // Fast trailing 1-hour probe first (caps 6-field second crons to <= 3,600 iterations on hit).
            DateTimeOffset oneHourBack = sliceEnd.AddHours(-1);
            DateTimeOffset fastStart = oneHourBack > boundedDayStart ? oneHourBack : boundedDayStart;
            DateTimeOffset? latestInFast = ScanLastNonExcludedCronInRange(cron, fastStart, sliceEnd, tz, excluded);
            if (latestInFast.HasValue)
            {
                return latestInFast.Value;
            }

            if (fastStart > boundedDayStart)
            {
                DateTimeOffset? latestInRestOfDay = ScanLastNonExcludedCronInRange(
                    cron,
                    boundedDayStart,
                    fastStart.AddTicks(-1),
                    tz,
                    excluded);
                if (latestInRestOfDay.HasValue)
                {
                    return latestInRestOfDay.Value;
                }
            }

            if (boundedDayStart <= firstDueUtc)
            {
                return null;
            }

            sliceEnd = dayStartUtc.AddTicks(-1);
        }

        // Fallback only for ultra-sparse crons with > 4 years between occurrences: scan forward with O(1) excluded-day skips.
        if (sliceEnd >= firstDueUtc)
        {
            return ScanLastNonExcludedCronInRange(cron, firstDueUtc, sliceEnd, tz, excluded);
        }

        return null;
    }

    private static DateTimeOffset? ScanLastNonExcludedCronInRange(
        CronExpression cron,
        DateTimeOffset rangeStartUtc,
        DateTimeOffset rangeEndUtc,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excluded)
    {
        DateTimeOffset? latest = null;
        DateTimeOffset cursor = rangeStartUtc;
        bool inclusive = true;

        while (cursor <= rangeEndUtc)
        {
            DateTimeOffset? next = cron.GetNextOccurrence(cursor, tz, inclusive);
            if (!next.HasValue)
            {
                break;
            }

            DateTimeOffset utcNext = next.Value.ToUniversalTime();
            if (utcNext > rangeEndUtc)
            {
                break;
            }

            if (IsExcluded(utcNext, tz, excluded))
            {
                cursor = GetEndOfExcludedLocalDayUtc(utcNext, tz);
                inclusive = false;
                continue;
            }

            latest = utcNext;
            cursor = utcNext;
            inclusive = false;
        }

        return latest;
    }

    private static DateTimeOffset? FindLatestNonExcludedIntervalOccurrence(
        DateTimeOffset firstDueUtc,
        DateTimeOffset latestCandidateUtc,
        TimeSpan interval,
        TimeZoneInfo tz,
        HashSet<DateOnly>? excluded)
    {
        DateTimeOffset cursor = latestCandidateUtc;
        for (int i = 0; i < MaxExclusionSkipIterations && cursor >= firstDueUtc; i++)
        {
            if (!IsExcluded(cursor, tz, excluded))
            {
                return cursor;
            }

            // Jump back past the excluded local day in O(1) using DST-safe earliest UTC start of local day.
            DateTimeOffset dayStartUtc = GetStartOfLocalDayUtc(cursor, tz);
            DateTimeOffset targetBeforeDay = dayStartUtc.AddTicks(-1);
            if (targetBeforeDay < firstDueUtc)
            {
                return null;
            }

            long alignedStep = (targetBeforeDay - firstDueUtc).Ticks / interval.Ticks;
            DateTimeOffset nextCursor = firstDueUtc.AddTicks(alignedStep * interval.Ticks);
            cursor = nextCursor < cursor ? nextCursor : cursor - interval;
        }

        return null;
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

        if (plan.Interval is TimeSpan interval && interval > TimeSpan.Zero)
        {
            DateTimeOffset anchorUtc = cursor;
            DateTimeOffset candidate = anchorUtc.Add(interval);
            for (int i = 0; i < MaxExclusionSkipIterations; i++)
            {
                if (!IsExcluded(candidate, tz, excluded))
                {
                    return candidate;
                }

                // Jump directly past the excluded local day in O(1) arithmetic while staying aligned to anchorUtc + k * interval
                // so high-frequency (< 86.4s) intervals never exhaust MaxExclusionSkipIterations!
                DateTimeOffset endOfExcludedDayUtc = GetEndOfExcludedLocalDayUtc(candidate, tz);
                long deltaTicks = (endOfExcludedDayUtc - anchorUtc).Ticks;
                long steps = deltaTicks >= 0 ? (deltaTicks / interval.Ticks) + 1 : 1;
                DateTimeOffset jumped = anchorUtc.AddTicks(checked(steps * interval.Ticks));
                candidate = jumped > candidate ? jumped : candidate.Add(interval);
            }
        }

        return null;
    }

    private static DateTimeOffset GetStartOfLocalDayUtc(DateTimeOffset utcTimestamp, TimeZoneInfo tz)
    {
        DateTimeOffset local = TimeZoneInfo.ConvertTime(utcTimestamp, tz);
        return ResolveEarliestUtcForLocalMidnight(local.Date, tz);
    }

    private static DateTimeOffset GetEndOfExcludedLocalDayUtc(DateTimeOffset utcTimestamp, TimeZoneInfo tz)
    {
        DateTimeOffset local = TimeZoneInfo.ConvertTime(utcTimestamp, tz);
        DateTime nextLocalMidnight = local.Date.AddDays(1);
        DateTimeOffset earliestNextDayUtc = ResolveEarliestUtcForLocalMidnight(nextLocalMidnight, tz);
        return earliestNextDayUtc.AddTicks(-1);
    }

    private static DateTimeOffset ResolveEarliestUtcForLocalMidnight(DateTime localMidnight, TimeZoneInfo tz)
    {
        DateTime unspecified = DateTime.SpecifyKind(localMidnight, DateTimeKind.Unspecified);

        // Handle spring-forward DST gap at 00:00 (e.g., America/Havana, America/Santiago) by advancing to first valid instant.
        DateTime validLocal = unspecified;
        while (tz.IsInvalidTime(validLocal))
        {
            validLocal = validLocal.AddMinutes(1);
        }

        // On DST fall-back where local 00:00 occurs twice, the MAXIMUM UTC offset corresponds to the EARLIEST UTC instant
        // (utc = local - offset), ensuring ambiguous midnight hours on the following day are never skipped!
        TimeSpan offset;
        if (tz.IsAmbiguousTime(validLocal))
        {
            TimeSpan[] offsets = tz.GetAmbiguousTimeOffsets(validLocal);
            offset = offsets[0];
            for (int i = 1; i < offsets.Length; i++)
            {
                if (offsets[i] > offset)
                {
                    offset = offsets[i];
                }
            }
        }
        else
        {
            offset = tz.GetUtcOffset(validLocal);
        }

        return new DateTimeOffset(validLocal, offset).ToUniversalTime();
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

        string trimmed = timeZoneId.Trim();
        if (TimeZoneInfo.TryFindSystemTimeZoneById(trimmed, out TimeZoneInfo? direct))
        {
            return direct;
        }

        if (TimeZoneInfo.TryConvertIanaIdToWindowsId(trimmed, out string? windowsId) &&
            TimeZoneInfo.TryFindSystemTimeZoneById(windowsId, out TimeZoneInfo? winTz))
        {
            return winTz;
        }

        if (TimeZoneInfo.TryConvertWindowsIdToIanaId(trimmed, out string? ianaId) &&
            TimeZoneInfo.TryFindSystemTimeZoneById(ianaId, out TimeZoneInfo? ianaTz))
        {
            return ianaTz;
        }

        throw new TimeZoneNotFoundException($"The time zone ID '{trimmed}' was not found on the local computer.");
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
