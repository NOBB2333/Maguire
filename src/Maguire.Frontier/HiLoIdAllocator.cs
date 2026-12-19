using System.Collections.Concurrent;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Lock-free, thread-safe durable Hi/Lo 64-bit identifier allocator backed by <see cref="IIdBlockStore"/>
/// (<c>TECHNICAL-SPEC.md</c> §6.1.2). Serves the hot path via atomic <see cref="Interlocked"/> operations,
/// asynchronously double-buffer prefetches the next durable block at 25% remaining capacity, enforces strict
/// monotonic regression guards against storage anomalies, and halts safely without reusing historical ranges
/// if <see cref="IIdBlockStore"/> fails.
/// </summary>
public sealed class HiLoIdAllocator : IIdAllocator, IAsyncDisposable, IDisposable
{
    private const double DefaultPrefetchThresholdRatio = 0.25;

    private readonly IIdBlockStore _blockStore;
    private readonly int _defaultBlockSize;
    private readonly ConcurrentDictionary<string, NamespaceBucket> _buckets = new(StringComparer.Ordinal);
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="HiLoIdAllocator"/>.
    /// </summary>
    /// <param name="blockStore">Authoritative durable block store.</param>
    /// <param name="defaultBlockSize">Default number of IDs reserved per durable block allocation (e.g. 1024 or 16384).</param>
    public HiLoIdAllocator(IIdBlockStore blockStore, int defaultBlockSize = 1024)
    {
        ArgumentNullException.ThrowIfNull(blockStore);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(defaultBlockSize);
        _blockStore = blockStore;
        _defaultBlockSize = defaultBlockSize;
    }

    /// <inheritdoc />
    public ValueTask<IdRange> AllocateRangeAsync(string @namespace, int blockSize, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        return _blockStore.AllocateBlockAsync(@namespace.Trim(), blockSize, ct);
    }

    /// <inheritdoc />
    public ValueTask<long> NextIdAsync(string @namespace, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        string normalized = @namespace.Trim();
        NamespaceBucket bucket = _buckets.GetOrAdd(normalized, static ns => new NamespaceBucket(ns));

        if (bucket.TryTakeRangeFast(1, _blockStore, _defaultBlockSize, out long fastId))
        {
            return ValueTask.FromResult(fastId);
        }

        return bucket.AllocateRangeFromStoreAsync(1, _blockStore, _defaultBlockSize, ct);
    }

    /// <summary>
    /// Pre-allocates <paramref name="count"/> contiguous monotonic IDs from the in-memory Hi/Lo segment
    /// (or durably allocates a fresh block if needed), returning the inclusive starting ID.
    /// </summary>
    public ValueTask<long> NextBatchAsync(string @namespace, int count, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(count);

        string normalized = @namespace.Trim();
        NamespaceBucket bucket = _buckets.GetOrAdd(normalized, static ns => new NamespaceBucket(ns));

        if (bucket.TryTakeRangeFast(count, _blockStore, _defaultBlockSize, out long fastStart))
        {
            return ValueTask.FromResult(fastStart);
        }

        return bucket.AllocateRangeFromStoreAsync(count, _blockStore, _defaultBlockSize, ct);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (NamespaceBucket bucket in _buckets.Values)
        {
            await bucket.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (NamespaceBucket bucket in _buckets.Values)
        {
            bucket.Dispose();
        }
    }

    private sealed class Segment
    {
        public readonly long StartInclusive;
        public readonly long EndExclusive;
        public readonly long PrefetchTriggerRemaining;
        public long Next;

        public Segment(long startInclusive, long endExclusive)
        {
            StartInclusive = startInclusive;
            EndExclusive = endExclusive;
            Next = startInclusive;
            long size = Math.Max(1L, endExclusive - startInclusive);
            PrefetchTriggerRemaining = Math.Max(1L, (long)Math.Ceiling(size * DefaultPrefetchThresholdRatio));
        }
    }

    private sealed class NamespaceBucket(string idNamespace) : IAsyncDisposable, IDisposable
    {
        private readonly string _namespace = idNamespace;
        private readonly SemaphoreSlim _refillGate = new(1, 1);
        private readonly SemaphoreSlim _storeGate = new(1, 1);
        private readonly CancellationTokenSource _disposeCts = new();
        private Segment? _activeSegment;
        private Segment? _prefetchedSegment;
        private Task? _prefetchTask;
        private long _highWaterExclusive;
        private int _prefetchInFlight;
        private int _disposed;

        public bool TryTakeRangeFast(int count, IIdBlockStore store, int blockSize, out long startInclusive)
        {
            while (true)
            {
                Segment? seg = Volatile.Read(ref _activeSegment);
                if (seg is not null)
                {
                    if (TryConsumeFromSegment(seg, count, store, blockSize, out startInclusive))
                    {
                        return true;
                    }
                }

                // Only pop the prefetched segment if it can satisfy `count`; never discard a valid smaller prefetched segment.
                Segment? candidate = Volatile.Read(ref _prefetchedSegment);
                if (candidate is null || candidate.EndExclusive - Volatile.Read(ref candidate.Next) < count)
                {
                    startInclusive = 0;
                    return false;
                }

                Segment? prefetched = Interlocked.Exchange(ref _prefetchedSegment, null);
                if (prefetched is null)
                {
                    continue;
                }

                // Consume directly from the popped prefetched segment first, then CAS-publish it as _activeSegment
                // only if no other thread already installed a newer active segment.
                if (TryConsumeFromSegment(prefetched, count, store, blockSize, out startInclusive))
                {
                    if (Volatile.Read(ref prefetched.Next) < prefetched.EndExclusive)
                    {
                        if (Interlocked.CompareExchange(ref _activeSegment, prefetched, seg) != seg)
                        {
                            // Another thread installed a newer _activeSegment; stash remaining prefetched range back if slot is empty.
                            Interlocked.CompareExchange(ref _prefetchedSegment, prefetched, null);
                        }
                    }

                    return true;
                }

                // Concurrent exhaustion or undersized after race: stash back if still unused and retry/fall back.
                if (Volatile.Read(ref prefetched.Next) < prefetched.EndExclusive)
                {
                    Interlocked.CompareExchange(ref _prefetchedSegment, prefetched, null);
                }

                startInclusive = 0;
                return false;
            }
        }

        public async ValueTask<long> AllocateRangeFromStoreAsync(
            int count,
            IIdBlockStore store,
            int blockSize,
            CancellationToken ct)
        {
            await _refillGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (TryTakeRangeFast(count, store, blockSize, out long fast))
                {
                    return fast;
                }

                // If a prefetch is currently in flight and can satisfy our request, await it first
                // so we never issue duplicate concurrent durable block allocations.
                Task? pendingPrefetch = Volatile.Read(ref _prefetchTask);
                if (pendingPrefetch is not null && !pendingPrefetch.IsCompleted)
                {
                    try
                    {
                        await pendingPrefetch.WaitAsync(ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch
                    {
                        // Foreground allocation below will surface real store errors.
                    }

                    if (TryTakeRangeFast(count, store, blockSize, out long fromPrefetch))
                    {
                        return fromPrefetch;
                    }
                }

                int requestSize = Math.Max(blockSize, count);
                Segment fresh = await AllocateValidatedSegmentAsync(store, requestSize, ct).ConfigureAwait(false);
                long allocatedStart = fresh.StartInclusive;

                // When an oversized batch (count >= blockSize) exhausts the entire fresh segment,
                // return its starting ID directly without clobbering _activeSegment with an exhausted segment!
                if (count >= requestSize)
                {
                    return allocatedStart;
                }

                Volatile.Write(ref fresh.Next, checked(allocatedStart + count));
                Volatile.Write(ref _activeSegment, fresh);

                long remaining = fresh.EndExclusive - Volatile.Read(ref fresh.Next);
                if (remaining <= fresh.PrefetchTriggerRemaining && blockSize >= 4)
                {
                    TriggerPrefetchIfNeeded(store, blockSize);
                }

                return allocatedStart;
            }
            finally
            {
                _refillGate.Release();
            }
        }

        private bool TryConsumeFromSegment(Segment seg, int count, IIdBlockStore store, int blockSize, out long startInclusive)
        {
            while (true)
            {
                long current = Volatile.Read(ref seg.Next);
                long nextEnd = current + count;
                if (nextEnd > seg.EndExclusive)
                {
                    startInclusive = 0;
                    return false;
                }

                if (Interlocked.CompareExchange(ref seg.Next, nextEnd, current) == current)
                {
                    long remaining = seg.EndExclusive - nextEnd;
                    if (remaining <= seg.PrefetchTriggerRemaining && blockSize >= 4)
                    {
                        TriggerPrefetchIfNeeded(store, blockSize);
                    }

                    startInclusive = current;
                    return true;
                }
            }
        }

        private void TriggerPrefetchIfNeeded(IIdBlockStore store, int blockSize)
        {
            if (Volatile.Read(ref _disposed) != 0 ||
                Volatile.Read(ref _prefetchedSegment) is not null)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _prefetchInFlight, 1, 0) != 0)
            {
                return;
            }

            if (Volatile.Read(ref _disposed) != 0 ||
                Volatile.Read(ref _prefetchedSegment) is not null)
            {
                Volatile.Write(ref _prefetchInFlight, 0);
                return;
            }

            _prefetchTask = Task.Run(() => PrefetchBackgroundAsync(store, blockSize));
        }

        private async Task PrefetchBackgroundAsync(IIdBlockStore store, int blockSize)
        {
            try
            {
                CancellationToken token = _disposeCts.Token;
                if (token.IsCancellationRequested)
                {
                    return;
                }

                Segment prefetched = await AllocateValidatedSegmentAsync(store, blockSize, token).ConfigureAwait(false);
                if (Interlocked.CompareExchange(ref _prefetchedSegment, prefetched, null) is not null)
                {
                    // Another segment was already staged; leave monotonic high-water intact (gaps are valid in Hi/Lo).
                }
            }
            catch
            {
                // Transient store or cancellation errors during background prefetch are swallowed cleanly;
                // foreground callers will observe authoritative store failures when the active segment drains.
            }
            finally
            {
                Volatile.Write(ref _prefetchInFlight, 0);
            }
        }

        private async ValueTask<Segment> AllocateValidatedSegmentAsync(IIdBlockStore store, int blockSize, CancellationToken ct)
        {
            await _storeGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                // Allocate durably BEFORE updating in-memory watermarks so failures never reuse historical ranges.
                IdRange range = await store.AllocateBlockAsync(_namespace, blockSize, ct).ConfigureAwait(false);
                if (range.StartInclusive <= 0 || range.EndExclusive <= range.StartInclusive)
                {
                    throw new InvalidOperationException(
                        $"IIdBlockStore returned invalid IdRange [{range.StartInclusive}, {range.EndExclusive}) for namespace '{_namespace}'.");
                }

                long highWater = Volatile.Read(ref _highWaterExclusive);
                if (range.StartInclusive < highWater)
                {
                    throw new InvalidOperationException(
                        $"Monotonic Hi/Lo ID regression detected for namespace '{_namespace}': allocated start {range.StartInclusive} < high-water {highWater}.");
                }

                Volatile.Write(ref _highWaterExclusive, range.EndExclusive);
                return new Segment(range.StartInclusive, range.EndExclusive);
            }
            finally
            {
                _storeGate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            try
            {
                _disposeCts.Cancel();
            }
            catch
            {
            }

            Task? prefetch = Volatile.Read(ref _prefetchTask);
            if (prefetch is not null)
            {
                try
                {
                    await prefetch.ConfigureAwait(false);
                }
                catch
                {
                }
            }

            _disposeCts.Dispose();
            _refillGate.Dispose();
            _storeGate.Dispose();
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            try
            {
                _disposeCts.Cancel();
            }
            catch
            {
            }

            Task? prefetch = Volatile.Read(ref _prefetchTask);
            if (prefetch is not null && !prefetch.IsCompleted)
            {
                try
                {
                    prefetch.Wait(TimeSpan.FromMilliseconds(250));
                }
                catch
                {
                }
            }

            _disposeCts.Dispose();
            _refillGate.Dispose();
            _storeGate.Dispose();
        }
    }
}
