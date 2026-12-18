using System.Diagnostics;
using Maguire.Scheduling;
using Xunit;

namespace Maguire.Tests.Unit.Scheduling;

public sealed class HierarchicalTimingWheelTests(ITestOutputHelper output)
{
    [Fact]
    public void P17_100K_Timers_Simultaneous_Tick_Cancellations_And_ClockJump_Fire_In_Exact_Order()
    {
        const long tickTicks = HierarchicalTimingWheel.DefaultTickDurationTicks; // 10ms
        DateTimeOffset baseUtc = new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
        HierarchicalTimingWheel wheel = new(initialMonotonicTicks: 0, tickDurationTicks: tickTicks, initialSlotCapacity: 1024);

        const int totalTimers = 100_000;
        const int simultaneousCount = 10_000;
        TimerHandle[] handles = new TimerHandle[totalTimers];
        long[] expectedDeadlines = new long[totalTimers];
        bool[] isCancelled = new bool[totalTimers];

        // 1. Schedule 10,000 simultaneous expirations on exact tick 50 (500ms).
        long simultaneousDeadline = 50 * tickTicks;
        for (int i = 0; i < simultaneousCount; i++)
        {
            expectedDeadlines[i] = simultaneousDeadline;
            handles[i] = wheel.Schedule(i + 1, i + 1000, simultaneousDeadline, baseUtc.AddTicks(simultaneousDeadline));
        }

        // 2. Schedule 90,000 timers across L0 (<2.56s), L1 (<163.84s), L2 (<2.91h), and L3 (>3h overflow).
        Random rng = new(42);
        for (int i = simultaneousCount; i < totalTimers; i++)
        {
            long delayTicks = (i % 4) switch
            {
                0 => rng.Next(1, 250) * tickTicks,          // L0
                1 => rng.Next(260, 16_000) * tickTicks,     // L1
                2 => rng.Next(17_000, 1_000_000) * tickTicks, // L2
                _ => rng.Next(1_100_000, 2_000_000) * tickTicks, // L3 overflow
            };

            // Add sub-tick offset on some entries.
            long subTick = (i % 3) * (TimeSpan.TicksPerMillisecond * 3);
            long deadline = delayTicks + subTick;
            expectedDeadlines[i] = deadline;
            handles[i] = wheel.Schedule(i + 1, i + 1000, deadline, baseUtc.AddTicks(deadline));
        }

        Assert.Equal(totalTimers, wheel.ActiveCount);

        // 3. Cancel 15,000 random timers in O(1).
        int cancelledCount = 0;
        for (int i = 0; i < totalTimers; i += 7)
        {
            if (wheel.Cancel(handles[i]))
            {
                isCancelled[i] = true;
                cancelledCount++;
            }

            // Second cancel on already-cancelled handle must return false.
            Assert.False(wheel.Cancel(handles[i]));
        }

        Assert.Equal(totalTimers - cancelledCount, wheel.ActiveCount);

        // 4. Step to 600ms (past simultaneous tick 500ms) with bounded catch-up = 3000 per step.
        List<FiredTimer> allFired = new(totalTimers - cancelledCount);
        long t600ms = 60 * tickTicks;
        List<FiredTimer> batch = [];
        bool done;
        int boundedBatches = 0;
        do
        {
            batch.Clear();
            done = wheel.AdvanceTo(t600ms, baseUtc.AddTicks(t600ms), batch, maxItemsToFire: 3000);
            allFired.AddRange(batch);
            boundedBatches++;
        }
        while (!done);

        Assert.True(boundedBatches >= 3, "Bounded catch-up should split 10,000 simultaneous timers into multiple steps.");

        // 5. Clock jump far past all L2/L3 deadlines (3,000,000 ticks = 30,000 seconds).
        long swStart = Stopwatch.GetTimestamp();
        long farFuture = 3_000_000L * tickTicks;
        do
        {
            batch.Clear();
            done = wheel.AdvanceTo(farFuture, baseUtc.AddTicks(farFuture), batch, maxItemsToFire: 25_000);
            allFired.AddRange(batch);
        }
        while (!done);

        TimeSpan elapsed = Stopwatch.GetElapsedTime(swStart);
        output.WriteLine($"TimingWheel drained {allFired.Count} items ({cancelledCount} cancelled) across 4 levels + clock jump in {elapsed.TotalMilliseconds:F2} ms.");

        // 6. Verify exact expected count, zero cancelled timers fired, and exact non-decreasing due order.
        Assert.Equal(totalTimers - cancelledCount, allFired.Count);
        Assert.Equal(0, wheel.ActiveCount);

        long prevDeadline = -1;
        HashSet<long> seenTimerIds = new(allFired.Count);
        foreach (FiredTimer fired in allFired)
        {
            int idx = (int)(fired.TimerId - 1);
            Assert.False(isCancelled[idx], $"Cancelled timer {fired.TimerId} was fired!");
            Assert.Equal(expectedDeadlines[idx], fired.DeadlineTicks);
            Assert.True(fired.DeadlineTicks >= prevDeadline,
                $"Out-of-order firing: {fired.DeadlineTicks} < {prevDeadline}");
            prevDeadline = fired.DeadlineTicks;
            Assert.True(seenTimerIds.Add(fired.TimerId));
        }
    }

    [Fact]
    public void Aba_SlotReuse_Generation_Prevents_Stale_Cancel()
    {
        HierarchicalTimingWheel wheel = new();
        DateTimeOffset utc = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        TimerHandle first = wheel.Schedule(1, 101, 50 * TimeSpan.TicksPerMillisecond, utc.AddMilliseconds(50));
        Assert.True(wheel.Cancel(first));

        // Next schedule reuses freed slot with incremented Generation.
        TimerHandle second = wheel.Schedule(2, 102, 50 * TimeSpan.TicksPerMillisecond, utc.AddMilliseconds(50));
        Assert.Equal(first.SlotIndex, second.SlotIndex);
        Assert.NotEqual(first.Generation, second.Generation);

        // Stale first handle must NOT cancel the newly scheduled second timer!
        Assert.False(wheel.Cancel(first));
        Assert.Equal(1, wheel.ActiveCount);

        List<FiredTimer> fired = [];
        wheel.AdvanceTo(100 * TimeSpan.TicksPerMillisecond, utc.AddMilliseconds(100), fired);
        Assert.Single(fired);
        Assert.Equal(2, fired[0].TimerId);
    }
}
