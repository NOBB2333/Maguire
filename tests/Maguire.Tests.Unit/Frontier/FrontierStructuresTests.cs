using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Xunit;

namespace Maguire.Tests.Unit.Frontier;

public sealed class FrontierStructuresTests
{
    [Fact]
    public void TaskDescriptor_Is_Compact_Value_Struct_Within_48_Bytes_P05()
    {
        int size = Unsafe.SizeOf<TaskDescriptor>();
        Assert.Equal(40, size);
        Assert.True(size <= 48, $"Expected TaskDescriptor size <= 48B, actual {size}B.");
        Assert.False(RuntimeHelpers.IsReferenceOrContainsReferences<TaskDescriptor>());
    }

    [Fact]
    public void DenseOrdinalBitmap_100M_Ordinals_Fits_Within_16MiB_And_Tracks_Bits_Accurately_P06()
    {
        const long oneHundredMillion = 100_000_000L;
        DenseOrdinalBitmap bitmap = new(oneHundredMillion);

        Assert.Equal(12_500_000L, bitmap.ByteLength);
        Assert.True(bitmap.ByteLength <= 16L * 1024 * 1024);

        long[] probeOrdinals = [0L, 1L, 63L, 64L, 65L, 127L, 128L, 1_000_000L, 99_999_999L];
        foreach (long ord in probeOrdinals)
        {
            Assert.False(bitmap.Test(ord));
            bitmap.Set(ord);
            Assert.True(bitmap.Test(ord));
        }

        Assert.Equal(probeOrdinals.Length, bitmap.PopCount());

        bitmap.Clear(64L);
        Assert.False(bitmap.Test(64L));
        Assert.True(bitmap.Test(63L));
        Assert.True(bitmap.Test(65L));
        Assert.Equal(probeOrdinals.Length - 1, bitmap.PopCount());

        bitmap.SetRange(1_000, 200);
        for (long i = 999; i <= 1_200; i++)
        {
            bool expected = i >= 1_000 && i < 1_200;
            Assert.Equal(expected, bitmap.Test(i));
        }
    }

    [Fact]
    public async Task DenseOrdinalBitmap_TrySetAtomic_Is_ThreadSafe()
    {
        DenseOrdinalBitmap bitmap = new(4096);
        int winners = 0;

        Task[] tasks = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < 4096; i++)
            {
                if (bitmap.TrySetAtomic(i))
                {
                    Interlocked.Increment(ref winners);
                }
            }
        }, TestContext.Current.CancellationToken)).ToArray();

        await Task.WhenAll(tasks);

        Assert.Equal(4096, winners);
        Assert.Equal(4096L, bitmap.PopCount());
    }

    [Fact]
    public async Task BoundedChannelReadyQueue_Preserves_Fifo_And_Releases_Slots_On_Dequeue()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        BoundedChannelReadyQueue queue = new(capacity: 4, maxInFlightTasks: 2, maxInFlightBytes: 1024);

        for (int i = 1; i <= 4; i++)
        {
            Assert.True(queue.TryEnqueue(CreateDescriptor(i)));
        }

        Assert.False(queue.TryEnqueue(CreateDescriptor(5)));
        Assert.Equal(4, queue.Count);

        Task blockedEnqueue = queue.EnqueueAsync(CreateDescriptor(5), ct).AsTask();
        Assert.False(blockedEnqueue.IsCompleted);

        Span<TaskDescriptor> batch = stackalloc TaskDescriptor[2];
        int dequeued = queue.DequeueBatch(batch);
        Assert.Equal(2, dequeued);
        Assert.Equal(1L, batch[0].TaskId.Value);
        Assert.Equal(2L, batch[1].TaskId.Value);

        await blockedEnqueue;
        Assert.Equal(3, queue.Count);

        Assert.True(queue.TryAcquireInFlightBudget(600));
        Assert.True(queue.TryAcquireInFlightBudget(400));
        Assert.False(queue.TryAcquireInFlightBudget(100)); // exceeds maxInFlightTasks=2 and maxInFlightBytes=1024
        Assert.Equal(2, queue.ActiveInFlightTasks);
        Assert.Equal(1000, queue.ActiveInFlightBytes);

        queue.ReleaseInFlightBudget(600);
        Assert.Equal(1, queue.ActiveInFlightTasks);
        Assert.Equal(400, queue.ActiveInFlightBytes);
    }

    [Fact]
    public async Task SingleOwnerRingReadyQueue_Preserves_Fifo_Batch_Without_Cloning()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using SingleOwnerRingReadyQueue ring = new(capacity: 4, maxInFlightTasks: 2, maxInFlightBytes: 512);

        Assert.Equal(4, ring.Capacity);
        for (int i = 1; i <= 4; i++)
        {
            Assert.True(ring.TryEnqueue(CreateDescriptor(i)));
        }

        Assert.False(ring.TryEnqueue(CreateDescriptor(5)));

        Task blockedEnqueue = ring.EnqueueAsync(CreateDescriptor(5), ct).AsTask();
        Assert.False(blockedEnqueue.IsCompleted);

        TaskDescriptor[] batch = new TaskDescriptor[3];
        int count = ring.DequeueBatch(batch);
        Assert.Equal(3, count);
        Assert.Equal([1L, 2L, 3L], batch.Select(static d => d.TaskId.Value).ToArray());

        await blockedEnqueue;

        Assert.True(ring.TryDequeue(out TaskDescriptor d4));
        Assert.Equal(4L, d4.TaskId.Value);
        Assert.True(ring.TryDequeue(out TaskDescriptor d5));
        Assert.Equal(5L, d5.TaskId.Value);
        Assert.False(ring.TryDequeue(out _));
    }

    [Fact]
    public async Task HiLoIdAllocator_Generates_100k_Unique_Ids_Concurrently_And_Halts_Safely_On_Store_Failure()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        FakeIdBlockStore store = new();
        using HiLoIdAllocator allocator = new(store, defaultBlockSize: 1024);

        const int workers = 16;
        const int perWorker = 6250; // 100,000 total
        ConcurrentBag<long> allIds = new();

        Task[] tasks = Enumerable.Range(0, workers).Select(_ => Task.Run(async () =>
        {
            for (int i = 0; i < perWorker; i++)
            {
                long id = await allocator.NextIdAsync("task", ct);
                allIds.Add(id);
            }
        }, ct)).ToArray();

        await Task.WhenAll(tasks);

        Assert.Equal(100_000, allIds.Count);
        Assert.Equal(100_000, allIds.Distinct().Count());
        Assert.All(allIds, static id => Assert.True(id > 0));
        Assert.InRange(store.CallCount, 98, 120);

        // Drain current block and simulate store failure: must throw and never reuse historical ranges.
        store.ShouldFail = true;
        long maxBeforeFailure = allIds.Max();
        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            for (int i = 0; i < 2000; i++)
            {
                await allocator.NextIdAsync("task", ct);
            }
        });

        store.ShouldFail = false;
        long afterRecovery = await allocator.NextIdAsync("task", ct);
        Assert.True(afterRecovery > maxBeforeFailure);
    }

    [Fact]
    public async Task ShardedExactKeyIndex_And_DedupKeyFactory_Handle_Collisions_And_Query_Params_R10()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DedupScope scope = new(
            new TenantId("t1"),
            DedupScopeKind.Run,
            "run-1",
            "synthetic",
            "scope-a",
            "handler.list");

        RequestSpec req1 = new("GET", new Uri("/items?page=1&sort=asc", UriKind.Relative), RequestTarget.ForSource("synthetic", "/items?page=1&sort=asc", authorizationScope: "scope-a"), handlerId: "handler.list");
        RequestSpec req2 = new("GET", new Uri("/items?page=2&sort=asc", UriKind.Relative), RequestTarget.ForSource("synthetic", "/items?page=2&sort=asc", authorizationScope: "scope-a"), handlerId: "handler.list");
        RequestSpec req3 = new("GET", new Uri("/items?sort=asc&page=1", UriKind.Relative), RequestTarget.ForSource("synthetic", "/items?sort=asc&page=1", authorizationScope: "scope-a"), handlerId: "handler.list");

        DedupKey k1 = DedupKeyFactory.CreateForRequest(scope, req1);
        DedupKey k2 = DedupKeyFactory.CreateForRequest(scope, req2);
        DedupKey k3 = DedupKeyFactory.CreateForRequest(scope, req3);

        Assert.NotEqual(k1, k2);
        Assert.NotEqual(k1, k3);

        // POST body differences must yield distinct DedupKeys
        RequestSpec post1 = new("POST", new Uri("/api/detail", UriKind.Relative), RequestTarget.ForSource("synthetic", "/api/detail", authorizationScope: "scope-a"), body: RequestBodySpec.FromJsonString("{\"sku\":\"A\"}"), handlerId: "handler.detail");
        RequestSpec post2 = new("POST", new Uri("/api/detail", UriKind.Relative), RequestTarget.ForSource("synthetic", "/api/detail", authorizationScope: "scope-a"), body: RequestBodySpec.FromJsonString("{\"sku\":\"B\"}"), handlerId: "handler.detail");
        Assert.NotEqual(DedupKeyFactory.CreateForRequest(scope, post1), DedupKeyFactory.CreateForRequest(scope, post2));

        // Synthetic 128-bit fingerprint collision with distinct canonical bytes MUST store both (R10)
        UInt128 collidingFingerprint = new(0xCAFEBABEDEADBEEFUL, 0x0123456789ABCDEFUL);
        DedupKey collideA = new(scope, Encoding.UTF8.GetBytes("canonical-A"), collidingFingerprint);
        DedupKey collideB = new(scope, Encoding.UTF8.GetBytes("canonical-B"), collidingFingerprint);

        ShardedExactKeyIndex exactIndex = new();
        Assert.True(await exactIndex.TryAddAsync(collideA, new GlobalTaskId(101), ct));
        Assert.False(await exactIndex.TryAddAsync(collideA, new GlobalTaskId(999), ct));
        Assert.True(await exactIndex.TryAddAsync(collideB, new GlobalTaskId(102), ct));

        Assert.Equal(new GlobalTaskId(101), await exactIndex.TryGetTaskIdAsync(collideA, ct));
        Assert.Equal(new GlobalTaskId(102), await exactIndex.TryGetTaskIdAsync(collideB, ct));

        // Bounded IMutableKeyCache mode evicts oldest entries when capacity is reached
        ShardedExactKeyIndex boundedCache = new(shardCount: 1, maxCapacity: 4);
        for (int i = 1; i <= 10; i++)
        {
            DedupKey key = DedupKeyFactory.CreateFromCanonicalString(scope, $"item-{i}");
            Assert.True(boundedCache.TryPut(in key, new GlobalTaskId(i)));
        }

        Assert.True(boundedCache.Count <= boundedCache.Capacity);
    }

    [Fact]
    public async Task SingleOwnerRingReadyQueue_Handles_Over_100k_Items_And_Wakes_All_Consumers_On_Complete()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using SingleOwnerRingReadyQueue ring = new(capacity: 128, maxInFlightTasks: 1024, maxInFlightBytes: 1024 * 1024);

        const int totalItems = 120_000;
        long consumed = 0;

        Task producer = Task.Run(async () =>
        {
            for (int i = 1; i <= totalItems; i++)
            {
                await ring.EnqueueAsync(CreateDescriptor(i), ct).ConfigureAwait(false);
            }

            ring.Complete();
        }, ct);

        Task[] consumers = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            while (await ring.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (ring.TryDequeue(out TaskDescriptor _))
                {
                    Interlocked.Increment(ref consumed);
                }
            }
        }, ct)).ToArray();

        await Task.WhenAll([producer, .. consumers]).WaitAsync(TimeSpan.FromSeconds(15), ct);
        Assert.Equal(totalItems, consumed);

        // Verify waking ALL concurrent waiters when Complete() is called on an empty queue.
        using SingleOwnerRingReadyQueue emptyRing = new(capacity: 8);
        Task<bool>[] waiters = Enumerable.Range(0, 4)
            .Select(_ => emptyRing.WaitToReadAsync(ct).AsTask())
            .ToArray();

        await Task.Delay(25, ct);
        emptyRing.Complete();

        bool[] results = await Task.WhenAll(waiters).WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.All(results, static r => Assert.False(r));
    }

    private static TaskDescriptor CreateDescriptor(long id) =>
        new(
            new GlobalTaskId(id),
            new AttemptEpoch(1),
            PayloadRef: id * 10,
            DueUnixMs: 1_700_000_000_000L + id,
            RouteKey: (uint)id,
            PriorityBucket: 0,
            Flags: 0);

    private sealed class FakeIdBlockStore : IIdBlockStore
    {
        private long _next = 1;
        private int _calls;

        public bool ShouldFail { get; set; }
        public int CallCount => Volatile.Read(ref _calls);

        public ValueTask<IdRange> AllocateBlockAsync(string idNamespace, int blockSize, CancellationToken ct = default)
        {
            Interlocked.Increment(ref _calls);
            if (ShouldFail)
            {
                throw new InvalidOperationException("Simulated store outage.");
            }

            long end = Interlocked.Add(ref _next, blockSize);
            long start = end - blockSize;
            return ValueTask.FromResult(new IdRange(start, end));
        }
    }
}
