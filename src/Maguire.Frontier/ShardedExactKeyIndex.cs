using System.Numerics;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Sharded exact key index and bounded hot key cache keyed by 128-bit <see cref="DedupKey.Fingerprint"/>
/// with collision chains comparing full <see cref="DedupScope"/> and <see cref="DedupKey.CanonicalKeyBytes"/> (<c>R10</c>).
/// </summary>
public sealed class ShardedExactKeyIndex : IExactKeyIndex, IMutableKeyCache
{
    private readonly Shard[] _shards;
    private readonly int _shardMask;
    private readonly int _maxCapacity;
    private int _count;

    /// <summary>
    /// Initializes a new <see cref="ShardedExactKeyIndex"/>.
    /// </summary>
    /// <param name="shardCount">Number of partition shards (rounded up to power of two; default 64).</param>
    /// <param name="maxCapacity">Optional hard upper capacity for bounded hot-cache eviction (<see cref="int.MaxValue"/> if unbounded).</param>
    public ShardedExactKeyIndex(int shardCount = 64, int maxCapacity = int.MaxValue)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(shardCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCapacity);

        int pow2Shards = (int)BitOperations.RoundUpToPowerOf2((uint)shardCount);
        _shardMask = pow2Shards - 1;
        _maxCapacity = maxCapacity;

        int perShardCap = maxCapacity == int.MaxValue
            ? int.MaxValue
            : Math.Max(1, (maxCapacity + pow2Shards - 1) / pow2Shards);

        _shards = new Shard[pow2Shards];
        for (int i = 0; i < _shards.Length; i++)
        {
            _shards[i] = new Shard(perShardCap);
        }
    }

    /// <inheritdoc />
    public int Count => Math.Max(0, Volatile.Read(ref _count));

    /// <inheritdoc />
    public int Capacity => _maxCapacity;

    /// <inheritdoc />
    public ValueTask<bool> ContainsAsync(DedupKey key, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(TryGet(in key, out _));
    }

    /// <inheritdoc />
    public ValueTask<bool> TryAddAsync(DedupKey key, GlobalTaskId taskId, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        Shard shard = SelectShard(key.Fingerprint);
        int delta = shard.TryAdd(in key, taskId, out bool added);
        if (delta != 0)
        {
            Interlocked.Add(ref _count, delta);
        }

        return ValueTask.FromResult(added);
    }

    /// <inheritdoc />
    public ValueTask<GlobalTaskId?> TryGetTaskIdAsync(DedupKey key, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(TryGet(in key, out GlobalTaskId id) ? id : (GlobalTaskId?)null);
    }

    /// <inheritdoc />
    public bool TryGet(in DedupKey key, out GlobalTaskId taskId)
    {
        Shard shard = SelectShard(key.Fingerprint);
        return shard.TryGet(in key, out taskId);
    }

    /// <inheritdoc />
    public bool TryPut(in DedupKey key, GlobalTaskId taskId)
    {
        Shard shard = SelectShard(key.Fingerprint);
        int delta = shard.PutOrUpdate(in key, taskId);
        if (delta != 0)
        {
            Interlocked.Add(ref _count, delta);
        }

        return true;
    }

    /// <inheritdoc />
    public bool TryRemove(in DedupKey key)
    {
        Shard shard = SelectShard(key.Fingerprint);
        if (!shard.TryRemove(in key))
        {
            return false;
        }

        Interlocked.Decrement(ref _count);
        return true;
    }

    private Shard SelectShard(UInt128 fingerprint)
    {
        ulong lo = (ulong)fingerprint;
        ulong hi = (ulong)(fingerprint >> 64);
        int index = (int)((lo ^ (hi >> 32)) & (ulong)_shardMask);
        return _shards[index];
    }

    private sealed class Shard(int shardCapacity)
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<UInt128, List<BucketEntry>> _buckets = new();
        private readonly Queue<(UInt128 Fingerprint, DedupScope Scope, byte[] Bytes)>? _evictionOrder =
            shardCapacity == int.MaxValue ? null : new Queue<(UInt128, DedupScope, byte[])>();
        private readonly int _shardCapacity = shardCapacity;
        private int _shardCount;

        public bool TryGet(in DedupKey key, out GlobalTaskId taskId)
        {
            using (_gate.EnterScope())
            {
                if (_buckets.TryGetValue(key.Fingerprint, out List<BucketEntry>? chain))
                {
                    ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                    for (int i = 0; i < chain.Count; i++)
                    {
                        BucketEntry entry = chain[i];
                        if (entry.Scope.Equals(key.Scope) && entry.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                        {
                            taskId = entry.TaskId;
                            return true;
                        }
                    }
                }
            }

            taskId = default;
            return false;
        }

        public int TryAdd(in DedupKey key, GlobalTaskId taskId, out bool added)
        {
            using (_gate.EnterScope())
            {
                if (_buckets.TryGetValue(key.Fingerprint, out List<BucketEntry>? chain))
                {
                    ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                    for (int i = 0; i < chain.Count; i++)
                    {
                        BucketEntry entry = chain[i];
                        if (entry.Scope.Equals(key.Scope) && entry.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                        {
                            added = false;
                            return 0;
                        }
                    }
                }
                else
                {
                    chain = new List<BucketEntry>(1);
                    _buckets[key.Fingerprint] = chain;
                }

                int delta = InsertNewEntryLocked(chain, in key, taskId);
                added = true;
                return delta;
            }
        }

        public int PutOrUpdate(in DedupKey key, GlobalTaskId taskId)
        {
            using (_gate.EnterScope())
            {
                if (_buckets.TryGetValue(key.Fingerprint, out List<BucketEntry>? chain))
                {
                    ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                    for (int i = 0; i < chain.Count; i++)
                    {
                        BucketEntry entry = chain[i];
                        if (entry.Scope.Equals(key.Scope) && entry.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                        {
                            chain[i] = new BucketEntry(entry.Scope, entry.CanonicalBytes, taskId);
                            return 0;
                        }
                    }
                }
                else
                {
                    chain = new List<BucketEntry>(1);
                    _buckets[key.Fingerprint] = chain;
                }

                return InsertNewEntryLocked(chain, in key, taskId);
            }
        }

        public bool TryRemove(in DedupKey key)
        {
            using (_gate.EnterScope())
            {
                if (!_buckets.TryGetValue(key.Fingerprint, out List<BucketEntry>? chain))
                {
                    return false;
                }

                ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                for (int i = 0; i < chain.Count; i++)
                {
                    BucketEntry entry = chain[i];
                    if (entry.Scope.Equals(key.Scope) && entry.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                    {
                        chain.RemoveAt(i);
                        if (chain.Count == 0)
                        {
                            _buckets.Remove(key.Fingerprint);
                        }

                        _shardCount--;
                        return true;
                    }
                }

                return false;
            }
        }

        private int InsertNewEntryLocked(List<BucketEntry> chain, in DedupKey key, GlobalTaskId taskId)
        {
            int delta = 1;
            if (_evictionOrder is not null)
            {
                while (_shardCount >= _shardCapacity && _evictionOrder.TryDequeue(out var oldest))
                {
                    if (RemoveExactLocked(oldest.Fingerprint, oldest.Scope, oldest.Bytes))
                    {
                        delta--;
                    }
                }
            }

            byte[] copiedBytes = key.CanonicalKeyBytes.ToArray();
            chain.Add(new BucketEntry(key.Scope, copiedBytes, taskId));
            _shardCount++;
            _evictionOrder?.Enqueue((key.Fingerprint, key.Scope, copiedBytes));
            return delta;
        }

        private bool RemoveExactLocked(UInt128 fingerprint, DedupScope scope, byte[] bytes)
        {
            if (!_buckets.TryGetValue(fingerprint, out List<BucketEntry>? chain))
            {
                return false;
            }

            for (int i = 0; i < chain.Count; i++)
            {
                BucketEntry entry = chain[i];
                if (entry.Scope.Equals(scope) && ReferenceEquals(entry.CanonicalBytes, bytes))
                {
                    chain.RemoveAt(i);
                    if (chain.Count == 0)
                    {
                        _buckets.Remove(fingerprint);
                    }

                    _shardCount--;
                    return true;
                }
            }

            return false;
        }

        private readonly record struct BucketEntry(DedupScope Scope, byte[] CanonicalBytes, GlobalTaskId TaskId);
    }
}
