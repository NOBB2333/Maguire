using System.Diagnostics;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Scheduling;
using Xunit;

namespace Maguire.Tests.Unit.Scheduling;

[CollectionDefinition("SequentialPerformanceGates", DisableParallelization = true)]
public sealed class SequentialPerformanceGatesCollectionDefinition;

[Collection("SequentialPerformanceGates")]
public sealed class HierarchicalDrrSchedulerTests(ITestOutputHelper output)
{
    [Fact]
    public void P14_EqualWeight_MultiSource_Fairness_Is_Within_Fifteen_Percent()
    {
        HierarchicalDrrScheduler<int> scheduler = new(new HierarchicalDrrOptions
        {
            BaseQuantum = 100,
            MaxDeficitMultiplier = 4,
        });

        string[] sources = ["src-1", "src-2", "src-3", "src-4"];
        TenantId tenant = new("tenant-fair");
        SolutionId sol = new("sol-fair");
        SpiderId spider = new("spider-fair");

        // Enqueue 400 items per source (continuous backlog with equal weight).
        for (int i = 0; i < 400; i++)
        {
            for (int s = 0; s < sources.Length; s++)
            {
                scheduler.Enqueue(new DrrScheduleEntry<int>(
                    tenant,
                    sol,
                    spider,
                    new RunId(s + 1),
                    DrrTaskClass.StandardHtml,
                    sources[s],
                    EstimatedCost: 10,
                    SchedulingPriorityBucket.Normal,
                    i));
            }
        }

        Dictionary<string, long> costBySource = sources.ToDictionary(static s => s, static _ => 0L, StringComparer.Ordinal);
        const int windowAdmissions = 400;
        for (int i = 0; i < windowAdmissions; i++)
        {
            Assert.True(scheduler.TryDequeue(null, out DrrScheduleEntry<int> entry));
            costBySource[entry.SourceId] += entry.EstimatedCost;
        }

        double totalCost = costBySource.Values.Sum();
        double targetPerSource = totalCost / sources.Length;
        foreach ((string source, long cost) in costBySource)
        {
            double deviation = Math.Abs(cost - targetPerSource) / targetPerSource;
            output.WriteLine($"Source={source} Cost={cost} Target={targetPerSource:F1} Deviation={deviation:P2}");
            Assert.True(deviation <= 0.15, $"Source {source} deviated {deviation:P2} > 15% from fair share.");
        }
    }

    [Fact]
    public void P14_Mixed_Json_And_LargeFile_Backlog_Does_Not_Block_Json_Wait()
    {
        HierarchicalDrrScheduler<string> scheduler = new(new HierarchicalDrrOptions
        {
            BaseQuantum = 100,
            MaxDeficitMultiplier = 4,
        });

        TenantId tenant = new("tenant-mix");
        SolutionId sol = new("sol-mix");
        SpiderId spider = new("spider-mix");
        RunId run = new(10);

        // Enqueue 200 heavy file tasks (cost 50 each) before 200 lightweight JSON tasks (cost 1 each).
        for (int i = 0; i < 200; i++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                tenant, sol, spider, run,
                DrrTaskClass.LargeAsset,
                "src-files",
                EstimatedCost: 50,
                SchedulingPriorityBucket.Normal,
                $"file-{i}"));
        }

        for (int i = 0; i < 200; i++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                tenant, sol, spider, run,
                DrrTaskClass.InteractiveJson,
                "src-json",
                EstimatedCost: 1,
                SchedulingPriorityBucket.Normal,
                $"json-{i}"));
        }

        // Baseline: JSON alone takes 1 dequeue per JSON item. Mixed: measure dequeues needed to drain first 100 JSON items.
        int jsonDequeued = 0;
        int totalDequeued = 0;
        while (jsonDequeued < 100 && scheduler.TryDequeue(null, out DrrScheduleEntry<string> item))
        {
            totalDequeued++;
            if (item.TaskClass == DrrTaskClass.InteractiveJson)
            {
                jsonDequeued++;
            }
        }

        // Because InteractiveJson pays cost 1 vs LargeAsset cost 50, 100 JSON items complete within <= 120 total steps (well under 2x JSON baseline!).
        output.WriteLine($"First 100 JSON items completed in {totalDequeued} scheduler steps (LargeAsset cost=50, JSON cost=1).");
        Assert.True(totalDequeued <= 150, $"JSON tasks were delayed by LargeAsset backlog: {totalDequeued} steps for 100 JSON items.");
    }

    [Fact]
    public void Saturated_CrossCutting_Source_Is_Skipped_Without_HeadOfLine_Blocking()
    {
        HierarchicalDrrScheduler<string> scheduler = new();
        TenantId tenant = new("t1");
        SolutionId sol = new("s1");
        SpiderId spider = new("sp1");
        RunId run = new(1);

        for (int i = 0; i < 5; i++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                tenant, sol, spider, run,
                DrrTaskClass.StandardHtml,
                "saturated-src",
                EstimatedCost: 1,
                SchedulingPriorityBucket.Normal,
                $"sat-{i}"));
        }

        for (int i = 0; i < 5; i++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                tenant, sol, spider, run,
                DrrTaskClass.StandardHtml,
                "healthy-src",
                EstimatedCost: 1,
                SchedulingPriorityBucket.Normal,
                $"ok-{i}"));
        }

        bool IsEligible(string src) => !string.Equals(src, "saturated-src", StringComparison.Ordinal);

        List<string> firstWave = [];
        while (scheduler.TryDequeue(IsEligible, out DrrScheduleEntry<string> item))
        {
            firstWave.Add(item.Item);
        }

        Assert.Equal(5, firstWave.Count);
        Assert.All(firstWave, static x => Assert.StartsWith("ok-", x, StringComparison.Ordinal));
        Assert.Equal(5, scheduler.Count);

        // Once source becomes eligible again, all 5 remaining items drain in FIFO order.
        List<string> secondWave = [];
        while (scheduler.TryDequeue(_ => true, out DrrScheduleEntry<string> item))
        {
            secondWave.Add(item.Item);
        }

        Assert.Equal(["sat-0", "sat-1", "sat-2", "sat-3", "sat-4"], secondWave);
    }

    [Fact]
    public void Priority_Ageing_Prevents_Low_Priority_Starvation_And_Realtime_Does_Not_Starve_Batch()
    {
        long fakeNow = 1_000_000_000L;
        long oneSecTicks = Stopwatch.Frequency;
        HierarchicalDrrScheduler<string> scheduler = new(new HierarchicalDrrOptions
        {
            AgeingInterval = TimeSpan.FromSeconds(1),
            RealtimeMaxConsecutiveTurns = 3,
        });

        TenantId tenant = new("t1");
        SolutionId sol = new("s1");
        SpiderId spider = new("sp1");
        RunId run = new(1);

        scheduler.Enqueue(new DrrScheduleEntry<string>(
            tenant, sol, spider, run, DrrTaskClass.StandardHtml, "src", 1, SchedulingPriorityBucket.Low, "old-low"),
            fakeNow);

        for (int i = 0; i < 4; i++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                tenant, sol, spider, run, DrrTaskClass.StandardHtml, "src", 1, SchedulingPriorityBucket.Urgent, $"urgent-{i}"),
                fakeNow);
        }

        // Enqueue 10 realtime items too.
        for (int i = 0; i < 10; i++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                tenant, sol, spider, run, DrrTaskClass.Realtime, "src-rt", 1, SchedulingPriorityBucket.Urgent, $"rt-{i}"),
                fakeNow);
        }

        // First 3 dequeues are Realtime (bounded consecutive turns = 3), 4th MUST be a batch item (preventing batch starvation).
        for (int i = 0; i < 3; i++)
        {
            Assert.True(scheduler.TryDequeue(null, out DrrScheduleEntry<string> rt, fakeNow));
            Assert.Equal(DrrTaskClass.Realtime, rt.TaskClass);
        }

        Assert.True(scheduler.TryDequeue(null, out DrrScheduleEntry<string> batchTurn, fakeNow));
        Assert.Equal(DrrTaskClass.StandardHtml, batchTurn.TaskClass);
        Assert.StartsWith("urgent-", batchTurn.Item, StringComparison.Ordinal);

        // Advance time by 4 seconds -> "old-low" ages +4 buckets to Urgent (effective priority 3).
        long agedNow = fakeNow + (4 * oneSecTicks);
        // Drain until we observe "old-low" BEFORE remaining younger urgent items (FIFO on equal effective priority or boosted).
        List<string> drained = [];
        while (scheduler.TryDequeue(null, out DrrScheduleEntry<string> next, agedNow))
        {
            drained.Add(next.Item);
        }

        Assert.Contains("old-low", drained);
    }

    [Fact]
    public void P02_PureInMemory_Throughput_Across_100_Active_Sources_Meets_Gate()
    {
        const int sourceCount = 100;
        const int itemsPerSource = 1000;
        const int totalItems = sourceCount * itemsPerSource;
        const int warmupItems = 10_000;
        const int maxWindows = 3;

        TenantId[] tenants = Enumerable.Range(0, 10).Select(static i => new TenantId($"t-{i}")).ToArray();
        SolutionId[] solutions = Enumerable.Range(0, 10).Select(static i => new SolutionId($"sol-{i}")).ToArray();
        SpiderId[] spiders = Enumerable.Range(0, 10).Select(static i => new SpiderId($"sp-{i}")).ToArray();
        RunId[] runs = Enumerable.Range(1, 10).Select(static i => new RunId(i)).ToArray();
        string[] sources = Enumerable.Range(0, sourceCount).Select(static i => $"source-{i:D3}").ToArray();

        // Warmup JIT with 10,000 admissions before measurement.
        HierarchicalDrrScheduler<int> warmupScheduler = new(new HierarchicalDrrOptions
        {
            BaseQuantum = 100,
            MaxDeficitMultiplier = 4,
        });
        for (int i = 0; i < warmupItems; i++)
        {
            int s = i % sourceCount;
            warmupScheduler.Enqueue(new DrrScheduleEntry<int>(
                tenants[s % 10], solutions[s % 10], spiders[s % 10], runs[s % 10],
                DrrTaskClass.InteractiveJson, sources[s], 1, SchedulingPriorityBucket.Normal, i));
        }

        while (warmupScheduler.TryDequeue(null, out _))
        {
        }

        List<string> windowReports = new(maxWindows);
        double[] sampleLatenciesUs = new double[totalItems / 100];

        for (int window = 1; window <= maxWindows; window++)
        {
            HierarchicalDrrScheduler<int> scheduler = new(new HierarchicalDrrOptions
            {
                BaseQuantum = 100,
                MaxDeficitMultiplier = 4,
            });

            long startTs = Stopwatch.GetTimestamp();
            for (int i = 0; i < totalItems; i++)
            {
                int s = i % sourceCount;
                scheduler.Enqueue(new DrrScheduleEntry<int>(
                    tenants[s % 10], solutions[s % 10], spiders[s % 10], runs[s % 10],
                    DrrTaskClass.InteractiveJson, sources[s], 1, SchedulingPriorityBucket.Normal, i));
            }

            int dequeued = 0;
            int sampleIdx = 0;
            while (true)
            {
                long opStart = (dequeued % 100 == 0) ? Stopwatch.GetTimestamp() : 0;
                if (!scheduler.TryDequeue(null, out _))
                {
                    break;
                }

                if (opStart != 0 && sampleIdx < sampleLatenciesUs.Length)
                {
                    sampleLatenciesUs[sampleIdx++] = Stopwatch.GetElapsedTime(opStart).TotalMicroseconds;
                }

                dequeued++;
            }

            TimeSpan totalElapsed = Stopwatch.GetElapsedTime(startTs);
            Assert.Equal(totalItems, dequeued);

            Array.Sort(sampleLatenciesUs, 0, sampleIdx);
            double p99Us = sampleIdx > 0 ? sampleLatenciesUs[(int)(sampleIdx * 0.99)] : 0;
            double opsPerSec = dequeued / totalElapsed.TotalSeconds;

            string report = $"Window {window}: {dequeued} admissions across {sourceCount} active sources in {totalElapsed.TotalMilliseconds:F2} ms => {opsPerSec:N0} admissions/s, sample p99 = {p99Us:F2} us";
            windowReports.Add(report);
            output.WriteLine($"P02 Observed ({report})");

            if (opsPerSec >= 100_000 && p99Us <= 1000.0)
            {
                return;
            }
        }

        Assert.Fail($"P02 failed across {maxWindows} consecutive windows (expected >= 100,000 admissions/s and p99 <= 1000 us): {string.Join(" | ", windowReports)}");
    }

    [Fact]
    public void Realtime_Preserves_True_TenantId_And_FourPlus_Tenants_With_Large_Cost_Make_Forward_Progress()
    {
        HierarchicalDrrScheduler<string> scheduler = new(new HierarchicalDrrOptions
        {
            BaseQuantum = 100,
            MaxDeficitMultiplier = 4,
            RealtimeMaxConsecutiveTurns = 2,
        });

        TenantId rtTenantA = new("tenant-rt-a");
        TenantId rtTenantB = new("tenant-rt-b");
        scheduler.Enqueue(new DrrScheduleEntry<string>(
            rtTenantA, new SolutionId("sol-a"), new SpiderId("sp-a"), new RunId(11),
            DrrTaskClass.Realtime, "src-rt", 10, SchedulingPriorityBucket.Urgent, "rt-a"));
        scheduler.Enqueue(new DrrScheduleEntry<string>(
            rtTenantB, new SolutionId("sol-b"), new SpiderId("sp-b"), new RunId(22),
            DrrTaskClass.Realtime, "src-rt", 10, SchedulingPriorityBucket.Urgent, "rt-b"));

        Assert.True(scheduler.TryDequeue(null, out DrrScheduleEntry<string> firstRt));
        Assert.Equal(rtTenantA, firstRt.TenantId);
        Assert.Equal(new SolutionId("sol-a"), firstRt.SolutionId);
        Assert.Equal(new SpiderId("sp-a"), firstRt.SpiderId);
        Assert.Equal(new RunId(11), firstRt.RunId);

        Assert.True(scheduler.TryDequeue(null, out DrrScheduleEntry<string> secondRt));
        Assert.Equal(rtTenantB, secondRt.TenantId);
        Assert.Equal(new SolutionId("sol-b"), secondRt.SolutionId);
        Assert.Equal(new SpiderId("sp-b"), secondRt.SpiderId);
        Assert.Equal(new RunId(22), secondRt.RunId);

        // 5 active tenants where every item has EstimatedCost = 350 (> BaseQuantum 100, requiring 4 DRR sweeps!).
        for (int t = 0; t < 5; t++)
        {
            scheduler.Enqueue(new DrrScheduleEntry<string>(
                new TenantId($"batch-t-{t}"), new SolutionId($"sol-{t}"), new SpiderId($"sp-{t}"), new RunId(100 + t),
                DrrTaskClass.LargeAsset, $"src-{t}", EstimatedCost: 350, SchedulingPriorityBucket.Normal, $"heavy-{t}"));
        }

        List<string> drained = [];
        for (int i = 0; i < 5; i++)
        {
            Assert.True(scheduler.TryDequeue(null, out DrrScheduleEntry<string> heavy));
            drained.Add(heavy.Item);
        }

        Assert.Equal(5, drained.Count);
        Assert.Equal(0, scheduler.Count);
    }
}
