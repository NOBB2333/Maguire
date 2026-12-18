using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Maguire.Scheduling;
using Xunit;

namespace Maguire.Tests.Unit.Scheduling;

public sealed class CronTriggerDstTests
{
    private sealed class MutableTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        public DateTimeOffset NowUtc { get; set; } = startUtc;
        public override DateTimeOffset GetUtcNow() => NowUtc;
    }

    [Fact]
    public void AmericaNewYork_SpringForward_2026_03_08_Handles_Dst_Transition_Without_Duplicate_Or_Phantom_Hour()
    {
        // 2026-03-08 02:00 AM EST jumps directly to 03:00 AM EDT in America/New_York.
        TriggerPlanSpec hourlyPlan = new(
            "ny-hourly-spring",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "0 * * * *",
            Interval: null,
            TimeZoneId: "America/New_York");

        DateTimeOffset fromUtc = new(2026, 3, 8, 6, 0, 0, TimeSpan.Zero); // 01:00 EST (-05:00)
        DateTimeOffset toUtc = new(2026, 3, 8, 9, 0, 0, TimeSpan.Zero);   // 05:00 EDT (-04:00)

        IReadOnlyList<DateTimeOffset> occs = CronTriggerEngine.PreviewOccurrences(hourlyPlan, fromUtc, toUtc);

        // Expected UTC hours: 06:00Z (01:00 EST), 07:00Z (03:00 EDT), 08:00Z (04:00 EDT), 09:00Z (05:00 EDT).
        Assert.Equal(4, occs.Count);
        for (int i = 1; i < occs.Count; i++)
        {
            Assert.Equal(TimeSpan.FromHours(1), occs[i] - occs[i - 1]);
        }

        // 02:30 AM local does not exist on 2026-03-08; Cronos skips non-existent local time on 03-08.
        TriggerPlanSpec skippedWallTimePlan = new(
            "ny-230am-spring",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "30 2 * * *",
            Interval: null,
            TimeZoneId: "America/New_York");

        DateTimeOffset dayStart = new(2026, 3, 8, 5, 0, 0, TimeSpan.Zero);
        DateTimeOffset twoDaysEnd = new(2026, 3, 9, 12, 0, 0, TimeSpan.Zero);
        IReadOnlyList<DateTimeOffset> dailyOccs = CronTriggerEngine.PreviewOccurrences(skippedWallTimePlan, dayStart, twoDaysEnd);

        // Cronos advances skipped 02:30 AM on spring-forward day 2026-03-08 to 03:00 EDT (07:00Z) once, then resumes 02:30 EDT (06:30Z) on 2026-03-09.
        Assert.Equal(2, dailyOccs.Count);
        Assert.Equal(new DateTimeOffset(2026, 3, 8, 7, 0, 0, TimeSpan.Zero), dailyOccs[0]);
        Assert.Equal(new DateTimeOffset(2026, 3, 9, 6, 30, 0, TimeSpan.Zero), dailyOccs[1]);
    }

    [Fact]
    public void AmericaNewYork_FallBack_2026_11_01_Fires_Ambiguous_Hour_Once_Not_Twice()
    {
        // 2026-11-01 01:00-02:00 occurs twice: first EDT (-04:00 = 05:00Z), then EST (-05:00 = 06:00Z).
        TriggerPlanSpec daily130Plan = new(
            "ny-130am-fallback",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "30 1 * * *",
            Interval: null,
            TimeZoneId: "America/New_York");

        DateTimeOffset fromUtc = new(2026, 11, 1, 4, 0, 0, TimeSpan.Zero); // 00:00 EDT
        DateTimeOffset toUtc = new(2026, 11, 1, 10, 0, 0, TimeSpan.Zero);  // 05:00 EST

        IReadOnlyList<DateTimeOffset> occs = CronTriggerEngine.PreviewOccurrences(daily130Plan, fromUtc, toUtc);
        Assert.Single(occs);
        Assert.Equal(new DateTimeOffset(2026, 11, 1, 5, 30, 0, TimeSpan.Zero), occs[0]);

        // Hourly cron fires steadily every 60 UTC minutes across fall-back (5 occurrences from 04:00Z..08:00Z).
        TriggerPlanSpec hourlyPlan = new(
            "ny-hourly-fallback",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "0 * * * *",
            Interval: null,
            TimeZoneId: "America/New_York");

        IReadOnlyList<DateTimeOffset> hourly = CronTriggerEngine.PreviewOccurrences(
            hourlyPlan,
            new DateTimeOffset(2026, 11, 1, 4, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 11, 1, 8, 0, 0, TimeSpan.Zero));
        Assert.Equal(5, hourly.Count);
        for (int i = 1; i < hourly.Count; i++)
        {
            Assert.Equal(TimeSpan.FromHours(1), hourly[i] - hourly[i - 1]);
        }
    }

    [Fact]
    public async Task MisfirePolicies_Skip_FireOnceCoalesced_And_CatchUpBounded_Behave_Accurately()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset t0 = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        MutableTimeProvider clock = new(t0);
        InMemoryTriggerStore store = new(clock);
        CronTriggerEngine engine = new(store, new CronTriggerEngineOptions
        {
            TimeProvider = clock,
            MisfireGraceThreshold = TimeSpan.FromSeconds(5),
        });

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "plan-skip", new TenantId("t1"), new SpiderId("sp1"),
            "* * * * *", null, "UTC", true,
            MisfirePolicy: MisfirePolicy.Skip), ct);

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "plan-coalesce", new TenantId("t1"), new SpiderId("sp1"),
            "* * * * *", null, "UTC", true,
            MisfirePolicy: MisfirePolicy.FireOnceCoalesced), ct);

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "plan-catchup", new TenantId("t1"), new SpiderId("sp1"),
            "* * * * *", null, "UTC", true,
            MisfirePolicy: MisfirePolicy.CatchUpBounded,
            MaxCatchUpCount: 3), ct);

        clock.NowUtc = t0.AddMinutes(5).AddSeconds(30);
        int fired = await engine.TriggerDuePlansAsync(clock.NowUtc, ct);

        Assert.Equal(4, fired);

        Assert.Equal(0, store.CommittedOccurrences.Count(o => o.PlanId == "plan-skip" && o.CreatedRunId.HasValue));
        Assert.Equal(1, store.CommittedOccurrences.Count(o => o.PlanId == "plan-coalesce" && o.CreatedRunId.HasValue));
        Assert.Equal(3, store.CommittedOccurrences.Count(o => o.PlanId == "plan-catchup" && o.CreatedRunId.HasValue));

        DateTimeOffset expectedNext = new(2026, 6, 1, 12, 6, 0, TimeSpan.Zero);
        Assert.Equal(expectedNext, (await store.GetPlanAsync("plan-skip", ct))!.NextFireAtUtc);
        Assert.Equal(expectedNext, (await store.GetPlanAsync("plan-coalesce", ct))!.NextFireAtUtc);
        Assert.Equal(expectedNext, (await store.GetPlanAsync("plan-catchup", ct))!.NextFireAtUtc);
    }

    [Fact]
    public async Task OverlapPolicies_Forbid_Allow_Queue_And_ReplaceCancelActive_Are_Enforced()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset t0 = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        MutableTimeProvider clock = new(t0);
        InMemoryTriggerStore store = new(clock);
        CronTriggerEngine engine = new(store, new CronTriggerEngineOptions { TimeProvider = clock });

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "ov-forbid", new TenantId("t1"), new SpiderId("sp1"),
            null, TimeSpan.FromMinutes(1), OverlapPolicy: OverlapPolicy.Forbid), ct);

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "ov-replace", new TenantId("t1"), new SpiderId("sp1"),
            null, TimeSpan.FromMinutes(1), OverlapPolicy: OverlapPolicy.ReplaceCancelActive), ct);

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "ov-queue", new TenantId("t1"), new SpiderId("sp1"),
            null, TimeSpan.FromMinutes(1), OverlapPolicy: OverlapPolicy.Queue), ct);

        clock.NowUtc = t0.AddMinutes(1);
        Assert.Equal(3, await engine.TriggerDuePlansAsync(clock.NowUtc, ct));

        RunId forbidFirstRun = (await store.GetPlanAsync("ov-forbid", ct))!.ActiveRunId!.Value;
        RunId replaceFirstRun = (await store.GetPlanAsync("ov-replace", ct))!.ActiveRunId!.Value;

        clock.NowUtc = t0.AddMinutes(2);
        Assert.Equal(2, await engine.TriggerDuePlansAsync(clock.NowUtc, ct));

        Assert.Equal(RunState.Running, store.GetRunState(forbidFirstRun));
        Assert.Equal(RunState.Cancelled, store.GetRunState(replaceFirstRun));

        TriggeredOccurrenceRecord queueOcc = store.CommittedOccurrences
            .Last(o => o.PlanId == "ov-queue");
        Assert.Equal("Queued", queueOcc.Status);
        Assert.Equal(RunState.Created, store.GetRunState(queueOcc.CreatedRunId!.Value));
    }

    [Fact]
    public async Task SixFieldCron_OneShot_And_CalendarExclusions_Work_Correctly()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset t0 = new(2026, 6, 1, 10, 0, 0, TimeSpan.Zero);
        MutableTimeProvider clock = new(t0);
        InMemoryTriggerStore store = new(clock);
        CronTriggerEngine engine = new(store, new CronTriggerEngineOptions { TimeProvider = clock });

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "oneshot", new TenantId("t1"), new SpiderId("sp1"),
            CronExpression: null, Interval: null,
            OneShotAtUtc: t0.AddSeconds(30)), ct);

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "excluded-today", new TenantId("t1"), new SpiderId("sp1"),
            CronExpression: "*/10 * * * * *", Interval: null,
            ExcludedDates: [new DateOnly(2026, 6, 1)]), ct);

        TriggerPlanStateRecord? exclState = await store.GetPlanAsync("excluded-today", ct);
        Assert.NotNull(exclState?.NextFireAtUtc);
        Assert.Equal(new DateOnly(2026, 6, 2), DateOnly.FromDateTime(exclState.NextFireAtUtc.Value.UtcDateTime));

        clock.NowUtc = t0.AddSeconds(35);
        int fired = await engine.TriggerDuePlansAsync(clock.NowUtc, ct);
        Assert.Equal(1, fired);

        TriggerPlanStateRecord? oneshotAfter = await store.GetPlanAsync("oneshot", ct);
        Assert.False(oneshotAfter!.Plan.Enabled);
        Assert.Null(oneshotAfter.NextFireAtUtc);
    }

    [Fact]
    public async Task CatchUpBounded_Caps_Total_Runs_Across_MultiTick_Long_Downtime()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset t0 = new(2026, 6, 1, 10, 0, 0, TimeSpan.Zero);
        MutableTimeProvider clock = new(t0);
        InMemoryTriggerStore store = new(clock);
        CronTriggerEngine engine = new(store, new CronTriggerEngineOptions
        {
            TimeProvider = clock,
            MisfireGraceThreshold = TimeSpan.FromSeconds(5),
        });

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "long-downtime", new TenantId("t1"), new SpiderId("sp1"),
            CronExpression: "* * * * *",
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.CatchUpBounded,
            MaxCatchUpCount: 3), ct);

        // Simulate 5 hours (300 missed minutes, > safetyCap = 64!) of downtime, then tick 3 times!
        clock.NowUtc = t0.AddHours(5).AddSeconds(10);
        int tick1 = await engine.TriggerDuePlansAsync(clock.NowUtc, ct);
        clock.NowUtc = clock.NowUtc.AddSeconds(1);
        int tick2 = await engine.TriggerDuePlansAsync(clock.NowUtc, ct);
        clock.NowUtc = clock.NowUtc.AddSeconds(1);
        int tick3 = await engine.TriggerDuePlansAsync(clock.NowUtc, ct);

        Assert.Equal(3, tick1);
        Assert.Equal(0, tick2);
        Assert.Equal(0, tick3);
        Assert.Equal(3, store.CommittedOccurrences.Count(o => o.PlanId == "long-downtime" && o.CreatedRunId.HasValue));
        Assert.Equal(t0.AddHours(5).AddMinutes(1), (await store.GetPlanAsync("long-downtime", ct))!.NextFireAtUtc);
    }
}
