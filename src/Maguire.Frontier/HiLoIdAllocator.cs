using System.Collections.Concurrent;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Thread-safe durable Hi/Lo 64-bit identifier allocator backed by <see cref="IIdBlockStore"/>
/// (<c>TECHNICAL-SPEC.md</c> §6.1.2). Consumes pre-allocated blocks in memory without per-ID database roundtrips
/// and halts safely without reusing historical ranges if <see cref="IIdBlockStore"/> fails.
/// </summary>
public sealed class HiLoIdAllocator : IIdAllocator, IDisposable
{
    private readonly IIdBlockStore _blockStore;
    private readonly int _defaultBlockSize;
    private readonly ConcurrentDictionary<string, NamespaceBucket> _buckets = new(StringComparer.Ordinal);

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
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        return _blockStore.AllocateBlockAsync(@namespace.Trim(), blockSize, ct);
    }

    /// <inheritdoc />
    public ValueTask<long> NextIdAsync(string @namespace, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(@namespace);
        string normalized = @namespace.Trim();
        NamespaceBucket bucket = _buckets.GetOrAdd(normalized, static ns => new NamespaceBucket(ns));

        if (bucket.TryTakeFast(out long fastId))
        {
            return ValueTask.FromResult(fastId);
        }

        return bucket.AllocateFromStoreAsync(_blockStore, _defaultBlockSize, ct);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        foreach (NamespaceBucket bucket in _buckets.Values)
        {
            bucket.Dispose();
        }
    }

    private sealed class NamespaceBucket(string idNamespace) : IDisposable
    {
        private readonly string _namespace = idNamespace;
        private readonly Lock _rangeLock = new();
        private readonly SemaphoreSlim _refillGate = new(1, 1);
        private long _next;
        private long _endExclusive;

        public bool TryTakeFast(out long id)
        {
            using (_rangeLock.EnterScope())
            {
                if (_next < _endExclusive)
                {
                    id = _next++;
                    return true;
                }
            }

            id = 0;
            return false;
        }

        public async ValueTask<long> AllocateFromStoreAsync(
            IIdBlockStore store,
            int blockSize,
            CancellationToken ct)
        {
            await _refillGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (TryTakeFast(out long existing))
                {
                    return existing;
                }

                // Allocate durably BEFORE updating in-memory watermarks so failures never reuse ranges.
                IdRange range = await store.AllocateBlockAsync(_namespace, blockSize, ct).ConfigureAwait(false);

                using (_rangeLock.EnterScope())
                {
                    long allocated = range.StartInclusive;
                    _next = checked(range.StartInclusive + 1);
                    _endExclusive = range.EndExclusive;
                    return allocated;
                }
            }
            finally
            {
                _refillGate.Release();
            }
        }

        public void Dispose() => _refillGate.Dispose();
    }
}
