using System.Collections.Concurrent;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Maguire.Scheduling;
using Xunit;

namespace Maguire.Tests.Unit;

public sealed class WaveU2HardeningUnitTests
{
    private sealed class ControllableTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _utcNow = startUtc;
        private long _timestamp;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public override long GetTimestamp() => Volatile.Read(ref _timestamp);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public void Advance(TimeSpan delta)
        {
            _utcNow = _utcNow.Add(delta);
            Interlocked.Add(ref _timestamp, delta.Ticks);
        }
    }

    private sealed class TrackingIdBlockStore(bool regressOnSecondCall = false) : IIdBlockStore
    {
        private long _next = 1;
        private int _calls;

        public int AllocationCalls => Volatile.Read(ref _calls);

        public ValueTask<IdRange> AllocateBlockAsync(string idNamespace, int blockSize, CancellationToken ct = default)
        {
            int call = Interlocked.Increment(ref _calls);
            if (regressOnSecondCall && call >= 2)
            {
                // Intentionally return a regressed overlapping range to verify monotonic regression guard.
                return ValueTask.FromResult(new IdRange(1, 1 + blockSize));
            }

            long start = Interlocked.Add(ref _next, blockSize) - blockSize;
            return ValueTask.FromResult(new IdRange(start, start + blockSize));
        }
    }

    [Fact]
    public async Task HiLoIdAllocator_LockFree_Concurrent_Unique_DoubleBufferPrefetch_And_RegressionGuard()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TrackingIdBlockStore blockStore = new();
        await using HiLoIdAllocator allocator = new(blockStore, defaultBlockSize: 512);

        const int workers = 16;
        const int perWorkerSingle = 2000;
        const int perWorkerBatch = 1000;
        ConcurrentBag<long> allIds = [];

        Task[] tasks = Enumerable.Range(0, workers).Select(async _ =>
        {
            for (int i = 0; i < perWorkerSingle; i++)
            {
                long id = await allocator.NextIdAsync("task", ct);
                allIds.Add(id);
            }

            long batchStart = await allocator.NextBatchAsync("task", perWorkerBatch, ct);
            for (int i = 0; i < perWorkerBatch; i++)
            {
                allIds.Add(batchStart + i);
            }
        }).ToArray();

        await Task.WhenAll(tasks);

        int expectedTotal = workers * (perWorkerSingle + perWorkerBatch);
        Assert.Equal(expectedTotal, allIds.Count);
        Assert.Equal(expectedTotal, allIds.Distinct().Count());
        // With blockSize=512 (and 1000-ID batches taking 1 call each), durable block calls are bounded far below expectedTotal.
        Assert.InRange(blockStore.AllocationCalls, 16, 256);

        // Verify background prefetch at 25% remaining triggers ahead of exhaustion.
        TrackingIdBlockStore prefetchStore = new();
        await using HiLoIdAllocator prefetchAlloc = new(prefetchStore, defaultBlockSize: 100);
        for (int i = 0; i < 80; i++)
        {
            _ = await prefetchAlloc.NextIdAsync("prefetch_ns", ct);
        }

        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(2);
        while (prefetchStore.AllocationCalls < 2 && DateTimeOffset.UtcNow < deadline)
        {
            await Task.Delay(10, ct);
        }

        Assert.True(prefetchStore.AllocationCalls >= 2, "Expected 25% remaining threshold to trigger async double-buffer prefetch.");

        // Verify monotonic regression guard halts safely without reusing historical IDs.
        TrackingIdBlockStore regressedStore = new(regressOnSecondCall: true);
        await using HiLoIdAllocator guarded = new(regressedStore, defaultBlockSize: 4);
        for (int i = 0; i < 4; i++)
        {
            Assert.Equal(i + 1, await guarded.NextIdAsync("regressed", ct));
        }

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await guarded.NextIdAsync("regressed", ct));
    }

    [Fact]
    public async Task ReadyQueues_ReleaseInFlightBudget_AtomicCas_Never_Negative_Or_Clobbers_Reservations()
    {
        using SingleOwnerRingReadyQueue ring = new(capacity: 64, maxInFlightTasks: 1000, maxInFlightBytes: 1_000_000);
        BoundedChannelReadyQueue channel = new(capacity: 64, maxInFlightTasks: 1000, maxInFlightBytes: 1_000_000);

        await RunReadyQueueBudgetStressAsync(ring);
        await RunReadyQueueBudgetStressAsync(channel);
    }

    private static async Task RunReadyQueueBudgetStressAsync(IReadyQueue queue)
    {
        // Over-releasing from 0 must clamp cleanly to 0.
        queue.ReleaseInFlightBudget(500);
        Assert.Equal(0, queue.ActiveInFlightTasks);
        Assert.Equal(0, queue.ActiveInFlightBytes);

        // Concurrent reserve/release + over-release storm must never yield negative counters.
        Task[] tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            for (int n = 0; n < 5000; n++)
            {
                if (queue.TryAcquireInFlightBudget(128))
                {
                    queue.ReleaseInFlightBudget(128);
                }

                if ((n & 31) == 0)
                {
                    queue.ReleaseInFlightBudget(256);
                }

                Assert.True(queue.ActiveInFlightTasks >= 0);
                Assert.True(queue.ActiveInFlightBytes >= 0);
            }
        })).ToArray();

        await Task.WhenAll(tasks);
        Assert.True(queue.ActiveInFlightTasks >= 0);
        Assert.True(queue.ActiveInFlightBytes >= 0);
    }

    [Fact]
    public void ShardedExactKeyIndex_TrueLruEviction_CleanRemoval_And_ZeroAllocLookup()
    {
        // 1 shard with capacity 3 exercises exact LRU ordering deterministically.
        ShardedExactKeyIndex index = new(shardCount: 1, maxCapacity: 3);
        DedupScope scope = new(new TenantId("t1"), DedupScopeKind.Run, "1", "src", "auth", "op");

        DedupKey k1 = DedupKeyFactory.CreateFromCanonicalString(scope, "lru-k1");
        DedupKey k2 = DedupKeyFactory.CreateFromCanonicalString(scope, "lru-k2");
        DedupKey k3 = DedupKeyFactory.CreateFromCanonicalString(scope, "lru-k3");
        DedupKey k4 = DedupKeyFactory.CreateFromCanonicalString(scope, "lru-k4");

        Assert.True(index.TryPut(in k1, new GlobalTaskId(1)));
        Assert.True(index.TryPut(in k2, new GlobalTaskId(2)));
        Assert.True(index.TryPut(in k3, new GlobalTaskId(3)));

        // Touch k1 -> promotes k1 to MRU; k2 becomes LRU!
        Assert.True(index.TryGet(in k1, out GlobalTaskId id1));
        Assert.Equal(new GlobalTaskId(1), id1);

        // Insert k4 -> must evict k2 (LRU), NOT k1 (FIFO oldest)!
        Assert.True(index.TryPut(in k4, new GlobalTaskId(4)));
        Assert.Equal(3, index.Count);
        Assert.True(index.TryGet(in k1, out _));
        Assert.False(index.TryGet(in k2, out _));
        Assert.True(index.TryGet(in k3, out _));
        Assert.True(index.TryGet(in k4, out _));

        // Clean TryRemove must leave zero stale eviction queue entries.
        ShardedExactKeyIndex removeIndex = new(shardCount: 1, maxCapacity: 4);
        for (int i = 0; i < 100; i++)
        {
            DedupKey temp = DedupKeyFactory.CreateFromCanonicalString(scope, $"rm-{i}");
            removeIndex.TryPut(in temp, new GlobalTaskId(100 + i));
            Assert.True(removeIndex.TryRemove(in temp));
        }

        Assert.Equal(0, removeIndex.Count);
        Assert.True(removeIndex.TryPut(in k1, new GlobalTaskId(1)));
        Assert.True(removeIndex.TryPut(in k2, new GlobalTaskId(2)));
        Assert.True(removeIndex.TryPut(in k3, new GlobalTaskId(3)));
        Assert.Equal(3, removeIndex.Count);
        Assert.True(removeIndex.TryGet(in k1, out _));
        Assert.True(removeIndex.TryGet(in k2, out _));
        Assert.True(removeIndex.TryGet(in k3, out _));

        // Warm zero-allocation (0 B/op) lookup check (avoid xUnit Assert allocations inside measured loop).
        _ = index.TryGet(in k1, out _);
        int failures = 0;
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1000; i++)
        {
            if (!index.TryGet(in k1, out GlobalTaskId found) || found.Value != 1)
            {
                failures++;
            }
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        Assert.Equal(0, failures);
        Assert.Equal(0, after - before);
    }

    [Fact]
    public async Task ClusterResourceGovernor_DoesNotHoardConcurrency_BoundsAcquireGates_And_WiresAutoThrottle()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        ControllableTimeProvider clock = new(new DateTimeOffset(2026, 6, 1, 0, 0, 0, TimeSpan.Zero));
        InMemoryQuotaGrantAuthority authority = new(clock);

        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, "non-hoard-src");
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            sourceScope,
            new PolicyRevision(1),
            MaxConcurrency: 2,
            MaxRequestsPerSecond: null,
            MaxBufferedBytes: null), ct);

        WorkerIdentity wA = new(new WorkerId("worker-a"), 1);
        WorkerIdentity wB = new(new WorkerId("worker-b"), 1);

        await using ClusterResourceGovernor workerA = new(wA, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 4,
            TimeProvider = clock,
        });
        await using ClusterResourceGovernor workerB = new(wB, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 4,
            TimeProvider = clock,
        });

        HttpAdmissionRequest reqA = new(
            new TenantId("t1"),
            new SolutionId("sol1"),
            new SpiderId("sp1"),
            new RunId(1),
            new RequestTarget("non-hoard-src", null, "auth-u2"),
            wA,
            EstimatedResponseBytes: 1024,
            ConsumeRateToken: false);

        HttpAdmissionRequest reqB = reqA with { Worker = wB };

        // Worker A acquires 1 pure-concurrency permit: MUST NOT hoard extra concurrency credits!
        IResourcePermit permitA = await workerA.AcquireHttpPermitAsync(reqA, ct);
        Assert.Equal(0, workerA.CachedUnusedCreditCount);

        // Worker B MUST immediately acquire the 2nd concurrency slot without starvation!
        using CancellationTokenSource quickCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        quickCts.CancelAfter(TimeSpan.FromSeconds(2));
        IResourcePermit permitB = await workerB.AcquireHttpPermitAsync(reqB, quickCts.Token);

        // Permit Dispose() completes synchronously without blocking ThreadPool via sync-over-async.
        permitA.Dispose();
        permitB.Dispose();
        await workerA.FlushSettlementsAsync(ct);
        await workerB.FlushSettlementsAsync(ct);

        // U2-08: Default ConsumeRateToken: true across 2 workers under MaxConcurrency = 2 MUST NOT starve Worker B!
        // Verify BOTH with explicit GrantBatchSize = 4 (partial/tight grant immediately releases unused slots)
        // AND with default ClusterResourceGovernorOptions (GrantBatchSize defaults to 1).
        HttpAdmissionRequest rateReqA = reqA with { ConsumeRateToken = true };
        HttpAdmissionRequest rateReqB = reqB with { ConsumeRateToken = true };

        IResourcePermit ratePermitA = await workerA.AcquireHttpPermitAsync(rateReqA, ct);
        Assert.Equal(0, workerA.CachedUnusedCreditCount);

        using CancellationTokenSource rateQuickCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        rateQuickCts.CancelAfter(TimeSpan.FromSeconds(2));
        IResourcePermit ratePermitB = await workerB.AcquireHttpPermitAsync(rateReqB, rateQuickCts.Token);
        await ratePermitA.DisposeAsync();
        await ratePermitB.DisposeAsync();

        await using ClusterResourceGovernor defaultWorkerA = new(wA, authority, new ClusterResourceGovernorOptions { TimeProvider = clock });
        await using ClusterResourceGovernor defaultWorkerB = new(wB, authority, new ClusterResourceGovernorOptions { TimeProvider = clock });
        await using IResourcePermit defA = await defaultWorkerA.AcquireHttpPermitAsync(rateReqA, ct);
        Assert.Equal(0, defaultWorkerA.CachedUnusedCreditCount);
        using CancellationTokenSource defQuickCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        defQuickCts.CancelAfter(TimeSpan.FromSeconds(2));
        await using IResourcePermit defB = await defaultWorkerB.AcquireHttpPermitAsync(rateReqB, defQuickCts.Token);

        // Ref-counted _acquireGates must not leak across 300 distinct scopes (P18).
        WorkerIdentity wGates = new(new WorkerId("worker-gates"), 1);
        await using ClusterResourceGovernor gateGov = new(wGates, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 1,
            TimeProvider = clock,
        });

        for (int i = 0; i < 300; i++)
        {
            HttpAdmissionRequest req = new(
                new TenantId("t1"),
                new SolutionId("sol1"),
                new SpiderId("sp1"),
                new RunId(1),
                new RequestTarget($"ephemeral-src-{i}", null, "auth-u2"),
                wGates,
                EstimatedResponseBytes: 0,
                ConsumeRateToken: false);
            await using IResourcePermit p = await gateGov.AcquireHttpPermitAsync(req, ct);
        }

        Assert.Equal(0, gateGov.TrackedAcquireGateCount);

        // Multi-scope AutoThrottleController stays bounded by MaxTrackedScopes, respects hard ceiling, and evicts idle scopes.
        AutoThrottleController controller = new(new AutoThrottleOptions
        {
            Enabled = true,
            MinConcurrency = 1,
            MaxConcurrency = 100,
            TargetLatency = TimeSpan.FromMilliseconds(100),
            ErrorRateThreshold = 0.05,
            MaxTrackedScopes = 32,
            IdleScopeEvictionThreshold = TimeSpan.FromMinutes(10),
        }, clock);

        for (int i = 0; i < 200; i++)
        {
            controller.RecordSample($"scope-{i}", TimeSpan.FromMilliseconds(50), isTransientThrottleOrError: false, hardQuotaCeiling: 10);
            Assert.True(controller.GetEffectiveLimit($"scope-{i}", hardQuotaCeiling: 10) <= 10);
        }

        Assert.True(controller.TrackedScopeCount <= 32, $"Expected <= 32 tracked scopes, got {controller.TrackedScopeCount}.");

        // Advance past idle eviction threshold -> EvictIdleScopes clears all idle entries.
        clock.Advance(TimeSpan.FromMinutes(15));
        int evicted = controller.EvictIdleScopes();
        Assert.True(evicted > 0);
        Assert.Equal(0, controller.TrackedScopeCount);

        // Verify wired AutoThrottleController inside ClusterResourceGovernor throttles a noisy source down to MinConcurrency=1.
        MaguireConcurrencyOptions concOpts = new()
        {
            Concurrency = { PerSourceRequests = 4 },
            AutoThrottle =
            {
                Enabled = true,
                MinConcurrency = 1,
                MaxConcurrency = 4,
                TargetLatency = TimeSpan.FromMilliseconds(50),
                ErrorRateThreshold = 0.05,
                MaxTrackedScopes = 64,
            },
        };
        WorkerIdentity wThrottle = new(new WorkerId("worker-throttle"), 1);
        await using ClusterResourceGovernor throttledGov = new(wThrottle, authority, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 1,
            ConcurrencyOptions = concOpts,
            TimeProvider = clock,
        });

        for (int i = 0; i < 20; i++)
        {
            throttledGov.RecordThrottleFeedback("noisy-src", TimeSpan.FromMilliseconds(500), isTransientThrottleOrError: true, hardQuotaCeiling: 4);
        }

        Assert.Equal(1, throttledGov.AutoThrottle!.GetEffectiveLimit("noisy-src", hardQuotaCeiling: 4));

        HttpAdmissionRequest noisyReq = new(
            new TenantId("t1"),
            new SolutionId("sol1"),
            new SpiderId("sp1"),
            new RunId(1),
            new RequestTarget("noisy-src", null, "auth-u2"),
            wThrottle,
            EstimatedResponseBytes: 0,
            ConsumeRateToken: false);

        await using IResourcePermit firstNoisy = await throttledGov.AcquireHttpPermitAsync(noisyReq, ct);
        using CancellationTokenSource blockedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        blockedCts.CancelAfter(TimeSpan.FromMilliseconds(80));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await throttledGov.AcquireHttpPermitAsync(noisyReq, blockedCts.Token));

        // U2-14: PerSourceRequests == 0 MUST deny local admission even when AutoThrottle is enabled.
        await using ClusterResourceGovernor zeroPerSourceGov = new(wThrottle, authority, new ClusterResourceGovernorOptions
        {
            ConcurrencyOptions = new MaguireConcurrencyOptions
            {
                Concurrency = { PerSourceRequests = 0 },
                AutoThrottle = { Enabled = true, MinConcurrency = 1, MaxConcurrency = 4 },
            },
            TimeProvider = clock,
        });
        using CancellationTokenSource zeroCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        zeroCts.CancelAfter(TimeSpan.FromMilliseconds(80));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await zeroPerSourceGov.AcquireHttpPermitAsync(noisyReq, zeroCts.Token));
    }

    [Fact]
    public void HierarchicalDrrScheduler_Prunes10000DrainedRuns_EnforcesCaps_And_SkipsSaturatedRealtimeSourceInOSources()
    {
        HierarchicalDrrScheduler<int> scheduler = new(new HierarchicalDrrOptions
        {
            BaseQuantum = 100,
            MaxTotalQueued = 20_000,
            MaxRegisteredQueues = 20_000,
        });

        // Enqueue & drain 10,000 distinct runs -> 0 leaked nodes across all 6 hierarchy levels!
        for (int i = 1; i <= 10_000; i++)
        {
            DrrScheduleEntry<int> entry = new(
                new TenantId($"tenant-{i % 100}"),
                new SolutionId($"sol-{i % 200}"),
                new SpiderId($"spider-{i % 500}"),
                new RunId(i),
                i % 10 == 0 ? DrrTaskClass.Realtime : DrrTaskClass.StandardHtml,
                $"source-{i % 50}",
                EstimatedCost: 10,
                SchedulingPriorityBucket.Normal,
                Item: i);
            scheduler.Enqueue(in entry);
        }

        Assert.Equal(10_000, scheduler.Count);

        int drained = 0;
        while (scheduler.TryDequeue(static _ => true, out _))
        {
            drained++;
        }

        Assert.Equal(10_000, drained);
        Assert.Equal(0, scheduler.Count);
        Assert.Equal(0, scheduler.TrackedRunNodeCount);
        Assert.Equal(0, scheduler.TrackedTenantNodeCount);
        Assert.Equal(0, scheduler.RegisteredQueueCount);

        // Enforce MaxTotalQueued and MaxRegisteredQueues caps.
        HierarchicalDrrScheduler<int> capped = new(new HierarchicalDrrOptions
        {
            MaxTotalQueued = 2,
            MaxRegisteredQueues = 2,
        });

        DrrScheduleEntry<int> e1 = new(new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.StandardHtml, "src-1", 10, SchedulingPriorityBucket.Normal, 1);
        DrrScheduleEntry<int> e2 = new(new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.StandardHtml, "src-2", 10, SchedulingPriorityBucket.Normal, 2);
        DrrScheduleEntry<int> e3 = new(new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.StandardHtml, "src-3", 10, SchedulingPriorityBucket.Normal, 3);

        Assert.True(capped.TryEnqueue(in e1));
        Assert.True(capped.TryEnqueue(in e2));
        Assert.False(capped.TryEnqueue(in e3));
        Assert.Throws<InvalidOperationException>(() => capped.Enqueue(in e3));

        // Realtime O(sources) eligibility skip: 500 saturated items on source-blocked + 1 eligible on source-open.
        HierarchicalDrrScheduler<int> rtScheduler = new();
        for (int i = 0; i < 500; i++)
        {
            DrrScheduleEntry<int> blocked = new(new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.Realtime, "source-blocked", 10, SchedulingPriorityBucket.Urgent, i);
            rtScheduler.Enqueue(in blocked);
        }

        DrrScheduleEntry<int> open = new(new TenantId("t1"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.Realtime, "source-open", 10, SchedulingPriorityBucket.Normal, 9999);
        rtScheduler.Enqueue(in open);

        Assert.True(rtScheduler.TryDequeue(static src => !string.Equals(src, "source-blocked", StringComparison.Ordinal), out DrrScheduleEntry<int> popped));
        Assert.Equal(9999, popped.Item);
        Assert.Equal(500, rtScheduler.Count);

        // Verify FIFO preservation on source-blocked once it becomes eligible again.
        Assert.True(rtScheduler.TryDequeue(static _ => true, out DrrScheduleEntry<int> firstBlocked));
        Assert.Equal(0, firstBlocked.Item);

        // U2-15: Popping an oversized item (1000x BaseQuantum) clamps negative deficit floor so the
        // very next TryDequeue() on an eligible normal-cost item MUST return true (never falsely false!).
        HierarchicalDrrScheduler<int> oversizedScheduler = new(new HierarchicalDrrOptions
        {
            BaseQuantum = 100,
            MaxDeficitMultiplier = 4,
        });
        DrrScheduleEntry<int> huge = new(new TenantId("t-huge"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.LargeAsset, "src-1", EstimatedCost: 100_000, SchedulingPriorityBucket.Normal, 101);
        DrrScheduleEntry<int> normal = new(new TenantId("t-huge"), new SolutionId("s1"), new SpiderId("sp1"), new RunId(1), DrrTaskClass.StandardHtml, "src-1", EstimatedCost: 50, SchedulingPriorityBucket.Normal, 202);
        oversizedScheduler.Enqueue(in huge);
        oversizedScheduler.Enqueue(in normal);

        Assert.True(oversizedScheduler.TryDequeue(static _ => true, out DrrScheduleEntry<int> popped1));
        Assert.True(oversizedScheduler.TryDequeue(static _ => true, out DrrScheduleEntry<int> popped2));
        Assert.Equal(new[] { 101, 202 }, new[] { popped1.Item, popped2.Item }.OrderBy(static x => x).ToArray());
        Assert.Equal(0, oversizedScheduler.Count);
    }

    [Fact]
    public async Task HierarchicalTimingWheel_ThreadSafeConcurrentStorm_And_DeadRatioHeapCompaction()
    {
        HierarchicalTimingWheel wheel = new(initialMonotonicTicks: 0, initialSlotCapacity: 128);
        DateTimeOffset baseUtc = new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);

        // 1. Dead-ratio compaction on L3 overflow heap (> 3 hours) and sub-tick heap (< 1 tick = 10ms).
        long farDeadline = TimeSpan.FromHours(5).Ticks;
        List<TimerHandle> l3Handles = [];
        for (int i = 0; i < 500; i++)
        {
            l3Handles.Add(wheel.Schedule(i + 1, i + 1, farDeadline + i, baseUtc.AddHours(5)));
        }

        List<TimerHandle> subTickHandles = [];
        for (int i = 0; i < 500; i++)
        {
            subTickHandles.Add(wheel.Schedule(1000 + i, 1000 + i, 5000 + i, baseUtc)); // < 10ms (100,000 ticks)
        }

        // Advance to tick 0 (+1 tick = 100ns) to drain L0 bucket 0 into _subTickHeap without firing deadline 5000..5499.
        List<FiredTimer> warmup = [];
        wheel.AdvanceTo(1, baseUtc.AddTicks(1), warmup);
        Assert.Empty(warmup);

        Assert.Equal(500, wheel.OverflowHeapCount);
        Assert.Equal(500, wheel.SubTickHeapCount);

        for (int i = 0; i < 400; i++)
        {
            Assert.True(wheel.Cancel(l3Handles[i]));
            Assert.True(wheel.Cancel(subTickHandles[i]));
        }

        // Compaction triggers whenever dead*2 >= heap.Count (500 -> 250 -> 125 after 400 cancels; strictly < 2x live).
        Assert.True(wheel.OverflowHeapCount <= 125, $"Expected compacted OverflowHeapCount <= 125, got {wheel.OverflowHeapCount}.");
        Assert.True(wheel.SubTickHeapCount <= 125, $"Expected compacted SubTickHeapCount <= 125, got {wheel.SubTickHeapCount}.");

        // Cancel remaining and verify slot recycling keeps AllocatedSlotCapacity bounded across 4,000 cycles.
        for (int i = 400; i < 500; i++)
        {
            wheel.Cancel(l3Handles[i]);
            wheel.Cancel(subTickHandles[i]);
        }

        int capAfterBurst = wheel.AllocatedSlotCapacity;
        for (int cycle = 0; cycle < 4000; cycle++)
        {
            TimerHandle h = wheel.Schedule(50000 + cycle, cycle, TimeSpan.FromMilliseconds(50).Ticks, baseUtc);
            Assert.True(wheel.Cancel(h));
        }

        Assert.Equal(capAfterBurst, wheel.AllocatedSlotCapacity);
        Assert.Equal(0, wheel.ActiveCount);

        // 2. Multi-threaded concurrent Schedule / Cancel / AdvanceTo storm.
        HierarchicalTimingWheel concurrentWheel = new(initialMonotonicTicks: 0);
        ConcurrentDictionary<long, byte> cancelledIds = new();
        ConcurrentDictionary<long, int> firedCounts = new();
        long nextId = 0;

        Task[] producers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < 400; i++)
            {
                long id = Interlocked.Increment(ref nextId);
                long delayTicks = ((i % 200) + 1) * TimeSpan.TicksPerMillisecond;
                TimerHandle h = concurrentWheel.Schedule(id, id, delayTicks, baseUtc.AddTicks(delayTicks));
                if ((id & 1) == 0)
                {
                    if (concurrentWheel.Cancel(h))
                    {
                        cancelledIds[id] = 1;
                    }
                }
            }
        })).ToArray();

        CancellationToken ct = TestContext.Current.CancellationToken;
        Task advancer = Task.Run(() =>
        {
            List<FiredTimer> batch = new(64);
            for (int step = 1; step <= 250; step++)
            {
                batch.Clear();
                long ticks = step * TimeSpan.TicksPerMillisecond;
                concurrentWheel.AdvanceTo(ticks, baseUtc.AddTicks(ticks), batch);
                foreach (FiredTimer f in batch)
                {
                    firedCounts.AddOrUpdate(f.TimerId, 1, static (_, c) => c + 1);
                }
            }
        }, ct);

        await Task.WhenAll([.. producers, advancer]);

        // Final drain past max deadline so every remaining live timer fires.
        List<FiredTimer> finalBatch = [];
        concurrentWheel.AdvanceTo(TimeSpan.FromSeconds(10).Ticks, baseUtc.AddSeconds(10), finalBatch);
        foreach (FiredTimer f in finalBatch)
        {
            firedCounts.AddOrUpdate(f.TimerId, 1, static (_, c) => c + 1);
        }

        Assert.Equal(0, concurrentWheel.ActiveCount);
        foreach (KeyValuePair<long, int> kv in firedCounts)
        {
            Assert.Equal(1, kv.Value);
            Assert.False(cancelledIds.ContainsKey(kv.Key), $"Cancelled timer {kv.Key} fired!");
        }

        long totalScheduled = Volatile.Read(ref nextId);
        Assert.Equal(totalScheduled, firedCounts.Count + cancelledIds.Count);
    }

    [Fact]
    public async Task CronTriggerEngine_LongDowntime_FireOnceCoalesced_FiresLatestOccurrence_And_ResolvesWindowsAndIanaTz()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset t0 = new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
        ControllableTimeProvider clock = new(t0);
        InMemoryTriggerStore store = new(clock);
        CronTriggerEngine engine = new(store, new CronTriggerEngineOptions
        {
            TimeProvider = clock,
            MisfireGraceThreshold = TimeSpan.FromSeconds(5),
        });

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "long-cron-coalesce",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "* * * * *",
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.FireOnceCoalesced), ct);

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "long-interval-coalesce",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(1),
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.FireOnceCoalesced), ct);

        // Simulate 30 days (43,200 missed minutes — far beyond old safetyCap = 64!) of downtime!
        DateTimeOffset after30Days = t0.AddDays(30).AddSeconds(25);
        clock.Advance(after30Days - t0);

        IReadOnlyList<TriggerFiredRunInfo> fired = await engine.TriggerDuePlansDetailedAsync(after30Days, ct);
        Assert.Equal(2, fired.Count);

        DateTimeOffset expectedLatest = t0.AddDays(30); // 2026-07-01T00:00:00Z
        TriggerPlanStateRecord? cronState = await store.GetPlanAsync("long-cron-coalesce", ct);
        TriggerPlanStateRecord? intervalState = await store.GetPlanAsync("long-interval-coalesce", ct);
        Assert.NotNull(cronState);
        Assert.NotNull(intervalState);
        Assert.Equal(expectedLatest, cronState.LastFireAtUtc);
        Assert.Equal(expectedLatest, intervalState.LastFireAtUtc);
        Assert.Equal(expectedLatest.AddMinutes(1), cronState.NextFireAtUtc);
        Assert.Equal(after30Days.AddMinutes(1), intervalState.NextFireAtUtc);

        // Cross-platform Windows <-> IANA timezone fallback resolution must produce identical occurrences!
        TriggerPlanSpec ianaPlan = new("tz-iana", new TenantId("t1"), new SpiderId("sp1"), "0 9 * * *", null, TimeZoneId: "America/New_York");
        TriggerPlanSpec windowsPlan = new("tz-win", new TenantId("t1"), new SpiderId("sp1"), "0 9 * * *", null, TimeZoneId: "Eastern Standard Time");
        IReadOnlyList<DateTimeOffset> ianaOcc = CronTriggerEngine.PreviewOccurrences(ianaPlan, t0, t0.AddDays(3));
        IReadOnlyList<DateTimeOffset> winOcc = CronTriggerEngine.PreviewOccurrences(windowsPlan, t0, t0.AddDays(3));
        Assert.Equal(3, ianaOcc.Count);
        Assert.Equal(ianaOcc, winOcc);

        TriggerPlanSpec shanghaiIana = new("tz-cn-iana", new TenantId("t1"), new SpiderId("sp1"), "30 8 * * *", null, TimeZoneId: "Asia/Shanghai");
        TriggerPlanSpec shanghaiWin = new("tz-cn-win", new TenantId("t1"), new SpiderId("sp1"), "30 8 * * *", null, TimeZoneId: "China Standard Time");
        Assert.Equal(
            CronTriggerEngine.PreviewOccurrences(shanghaiIana, t0, t0.AddDays(2)),
            CronTriggerEngine.PreviewOccurrences(shanghaiWin, t0, t0.AddDays(2)));
    }

    [Fact]
    public async Task CronTriggerEngine_ExcludedDates_AllFourHardeningCases_U2_10()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // Case 1: Excluded-only due window (dueOccurrences.Count == 0) advances next_fire_at_utc & completes excluded one-shot.
        DateTimeOffset day1 = new(2026, 7, 10, 12, 0, 0, TimeSpan.Zero);
        ControllableTimeProvider clock1 = new(day1);
        InMemoryTriggerStore store1 = new(clock1);
        CronTriggerEngine engine1 = new(store1, new CronTriggerEngineOptions { TimeProvider = clock1 });

        // Force a persisted plan whose NextFireAtUtc lands on an excluded date (e.g. ExcludedDates updated later).
        TriggerPlanSpec recurringExcluded = new(
            "excl-advance-cursor",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "0 12 * * *",
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            ExcludedDates: [new DateOnly(2026, 7, 10)]);
        await store1.UpsertPlanAsync(recurringExcluded, day1, ct);

        TriggerPlanSpec oneShotExcluded = new(
            "excl-oneshot-complete",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: null,
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            OneShotAtUtc: day1,
            ExcludedDates: [new DateOnly(2026, 7, 10)]);
        await store1.UpsertPlanAsync(oneShotExcluded, day1, ct);

        int firedExcluded = await engine1.TriggerDuePlansAsync(day1.AddMinutes(5), ct);
        Assert.Equal(0, firedExcluded);

        TriggerPlanStateRecord? recState = await store1.GetPlanAsync("excl-advance-cursor", ct);
        Assert.NotNull(recState?.NextFireAtUtc);
        Assert.Equal(new DateTimeOffset(2026, 7, 11, 12, 0, 0, TimeSpan.Zero), recState.NextFireAtUtc);

        TriggerPlanStateRecord? oneShotState = await store1.GetPlanAsync("excl-oneshot-complete", ct);
        Assert.NotNull(oneShotState);
        Assert.Null(oneShotState.NextFireAtUtc);
        Assert.False(oneShotState.Plan.Enabled);

        // Case 2: Sub-86.4s Interval (10s = 8,640 ticks/day >> MaxExclusionSkipIterations=1000) jumps 3 consecutive excluded days in O(1)!
        DateTimeOffset ivStart = new(2026, 8, 1, 23, 59, 55, TimeSpan.Zero);
        ControllableTimeProvider clock2 = new(ivStart);
        InMemoryTriggerStore store2 = new(clock2);
        CronTriggerEngine engine2 = new(store2, new CronTriggerEngineOptions { TimeProvider = clock2 });

        await engine2.RegisterPlanAsync(new TriggerPlanSpec(
            "fast-interval-3-excluded-days",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: null,
            Interval: TimeSpan.FromSeconds(10),
            TimeZoneId: "UTC",
            Enabled: true,
            ExcludedDates: [new DateOnly(2026, 8, 2), new DateOnly(2026, 8, 3), new DateOnly(2026, 8, 4)]), ct);

        TriggerPlanStateRecord? ivState = await store2.GetPlanAsync("fast-interval-3-excluded-days", ct);
        Assert.NotNull(ivState?.NextFireAtUtc);
        // Anchor is 23:59:55 on Aug 1; +10s lands on Aug 2 00:00:05 (excluded), so O(1) jump lands on Aug 5 00:00:05!
        Assert.Equal(new DateTimeOffset(2026, 8, 5, 0, 0, 5, TimeSpan.Zero), ivState.NextFireAtUtc);

        // Case 3: 6-field second-granularity cron (* * * * * *) over 30 days downtime + trailing excluded day resolves fast via backward day slices!
        DateTimeOffset secStart = new(2026, 9, 1, 0, 0, 0, TimeSpan.Zero);
        ControllableTimeProvider clock3 = new(secStart);
        InMemoryTriggerStore store3 = new(clock3);
        CronTriggerEngine engine3 = new(store3, new CronTriggerEngineOptions { TimeProvider = clock3 });

        await engine3.RegisterPlanAsync(new TriggerPlanSpec(
            "six-field-sec-coalesce",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "* * * * * *",
            Interval: null,
            TimeZoneId: "UTC",
            Enabled: true,
            MisfirePolicy: MisfirePolicy.FireOnceCoalesced,
            ExcludedDates: [new DateOnly(2026, 10, 1)]), ct);

        DateTimeOffset oct1Noon = new(2026, 10, 1, 12, 0, 0, TimeSpan.Zero);
        clock3.Advance(oct1Noon - secStart);
        System.Diagnostics.Stopwatch sw = System.Diagnostics.Stopwatch.StartNew();
        IReadOnlyList<TriggerFiredRunInfo> secFired = await engine3.TriggerDuePlansDetailedAsync(oct1Noon, ct);
        sw.Stop();

        Assert.Single(secFired);
        TriggerPlanStateRecord? secState = await store3.GetPlanAsync("six-field-sec-coalesce", ct);
        // Oct 1 is excluded -> exact latest non-excluded second is Sep 30 23:59:59Z!
        Assert.Equal(new DateTimeOffset(2026, 9, 30, 23, 59, 59, TimeSpan.Zero), secState!.LastFireAtUtc);
        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(2), $"6-field backward slice lookup took {sw.Elapsed.TotalMilliseconds:F1}ms!");

        // Case 4: DST fall-back at local midnight (America/Havana 2026-11-01 00:00 occurs twice: -04:00 = 04:00Z and -05:00 = 05:00Z).
        // Excluding 2026-10-31 MUST land on the EARLIEST UTC instant of 2026-11-01 (04:00:00Z), NEVER skipping ambiguous midnight!
        DateTimeOffset havanaStart = new(2026, 10, 30, 23, 0, 0, TimeSpan.Zero); // 2026-10-30 19:00 -04:00 in Havana
        ControllableTimeProvider clock4 = new(havanaStart);
        InMemoryTriggerStore store4 = new(clock4);
        CronTriggerEngine engine4 = new(store4, new CronTriggerEngineOptions { TimeProvider = clock4 });

        await engine4.RegisterPlanAsync(new TriggerPlanSpec(
            "dst-fallback-midnight",
            new TenantId("t1"),
            new SpiderId("sp1"),
            CronExpression: "0 0 * * *",
            Interval: null,
            TimeZoneId: "America/Havana",
            Enabled: true,
            ExcludedDates: [new DateOnly(2026, 10, 31)]), ct);

        TriggerPlanStateRecord? havanaState = await store4.GetPlanAsync("dst-fallback-midnight", ct);
        Assert.NotNull(havanaState?.NextFireAtUtc);
        Assert.Equal(new DateTimeOffset(2026, 11, 1, 4, 0, 0, TimeSpan.Zero), havanaState.NextFireAtUtc);
    }
}
