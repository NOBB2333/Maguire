using System.Numerics;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Frontier;

/// <summary>
/// Sharded exact key index and bounded O(1) LRU hot key cache keyed by 128-bit <see cref="DedupKey.Fingerprint"/>
/// with collision chains comparing full <see cref="DedupScope"/> and <see cref="DedupKey.CanonicalKeyBytes"/> (<c>R10</c>).
/// Supports zero-allocation (<c>0 B/op</c>) lookups and O(1) clean removal with zero stale eviction entries.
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
    /// <param name="maxCapacity">Optional hard upper capacity for bounded LRU hot-cache eviction (<see cref="int.MaxValue"/> if unbounded).</param>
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
        private readonly Dictionary<UInt128, List<LruNode>> _buckets = new();
        private readonly int _shardCapacity = shardCapacity;
        private readonly bool _isBounded = shardCapacity != int.MaxValue;
        private LruNode? _lruHead; // Most recently used
        private LruNode? _lruTail; // Least recently used
        private int _shardCount;

        public bool TryGet(in DedupKey key, out GlobalTaskId taskId)
        {
            using (_gate.EnterScope())
            {
                if (_buckets.TryGetValue(key.Fingerprint, out List<LruNode>? chain))
                {
                    ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                    for (int i = 0; i < chain.Count; i++)
                    {
                        LruNode node = chain[i];
                        if (node.Scope.Equals(key.Scope) && node.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                        {
                            if (_isBounded)
                            {
                                MoveToHeadLocked(node);
                            }

                            taskId = node.TaskId;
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
                if (_buckets.TryGetValue(key.Fingerprint, out List<LruNode>? chain))
                {
                    ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                    for (int i = 0; i < chain.Count; i++)
                    {
                        LruNode node = chain[i];
                        if (node.Scope.Equals(key.Scope) && node.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                        {
                            if (_isBounded)
                            {
                                MoveToHeadLocked(node);
                            }

                            added = false;
                            return 0;
                        }
                    }
                }
                else
                {
                    chain = new List<LruNode>(1);
                    _buckets[key.Fingerprint] = chain;
                }

                int delta = InsertNewNodeLocked(chain, in key, taskId);
                added = true;
                return delta;
            }
        }

        public int PutOrUpdate(in DedupKey key, GlobalTaskId taskId)
        {
            using (_gate.EnterScope())
            {
                if (_buckets.TryGetValue(key.Fingerprint, out List<LruNode>? chain))
                {
                    ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                    for (int i = 0; i < chain.Count; i++)
                    {
                        LruNode node = chain[i];
                        if (node.Scope.Equals(key.Scope) && node.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                        {
                            node.TaskId = taskId;
                            if (_isBounded)
                            {
                                MoveToHeadLocked(node);
                            }

                            return 0;
                        }
                    }
                }
                else
                {
                    chain = new List<LruNode>(1);
                    _buckets[key.Fingerprint] = chain;
                }

                return InsertNewNodeLocked(chain, in key, taskId);
            }
        }

        public bool TryRemove(in DedupKey key)
        {
            using (_gate.EnterScope())
            {
                if (!_buckets.TryGetValue(key.Fingerprint, out List<LruNode>? chain))
                {
                    return false;
                }

                ReadOnlySpan<byte> targetSpan = key.CanonicalKeyBytes.Span;
                for (int i = 0; i < chain.Count; i++)
                {
                    LruNode node = chain[i];
                    if (node.Scope.Equals(key.Scope) && node.CanonicalBytes.AsSpan().SequenceEqual(targetSpan))
                    {
                        chain.RemoveAt(i);
                        if (chain.Count == 0)
                        {
                            _buckets.Remove(key.Fingerprint);
                        }

                        if (_isBounded)
                        {
                            UnlinkLocked(node);
                        }

                        _shardCount--;
                        return true;
                    }
                }

                return false;
            }
        }

        private int InsertNewNodeLocked(List<LruNode> chain, in DedupKey key, GlobalTaskId taskId)
        {
            int delta = 1;
            if (_isBounded)
            {
                while (_shardCount >= _shardCapacity && _lruTail is not null)
                {
                    LruNode victim = _lruTail;
                    UnlinkLocked(victim);
                    RemoveNodeFromBucketLocked(victim);
                    _shardCount--;
                    delta--;
                }
            }

            // Re-fetch or re-insert bucket chain in case eviction removed the same fingerprint bucket.
            if (!_buckets.TryGetValue(key.Fingerprint, out List<LruNode>? activeChain))
            {
                activeChain = chain;
                _buckets[key.Fingerprint] = activeChain;
            }

            byte[] copiedBytes = key.CanonicalKeyBytes.ToArray();
            LruNode created = new(key.Fingerprint, key.Scope, copiedBytes, taskId);
            activeChain.Add(created);
            if (_isBounded)
            {
                AttachAtHeadLocked(created);
            }

            _shardCount++;
            return delta;
        }

        private void RemoveNodeFromBucketLocked(LruNode node)
        {
            if (!_buckets.TryGetValue(node.Fingerprint, out List<LruNode>? chain))
            {
                return;
            }

            for (int i = 0; i < chain.Count; i++)
            {
                if (ReferenceEquals(chain[i], node))
                {
                    chain.RemoveAt(i);
                    if (chain.Count == 0)
                    {
                        _buckets.Remove(node.Fingerprint);
                    }

                    return;
                }
            }
        }

        private void AttachAtHeadLocked(LruNode node)
        {
            node.Prev = null;
            node.Next = _lruHead;
            if (_lruHead is not null)
            {
                _lruHead.Prev = node;
            }
            else
            {
                _lruTail = node;
            }

            _lruHead = node;
        }

        private void UnlinkLocked(LruNode node)
        {
            LruNode? prev = node.Prev;
            LruNode? next = node.Next;

            if (prev is not null)
            {
                prev.Next = next;
            }
            else
            {
                _lruHead = next;
            }

            if (next is not null)
            {
                next.Prev = prev;
            }
            else
            {
                _lruTail = prev;
            }

            node.Prev = null;
            node.Next = null;
        }

        private void MoveToHeadLocked(LruNode node)
        {
            if (ReferenceEquals(_lruHead, node))
            {
                return;
            }

            UnlinkLocked(node);
            AttachAtHeadLocked(node);
        }

        private sealed class LruNode(UInt128 fingerprint, DedupScope scope, byte[] canonicalBytes, GlobalTaskId taskId)
        {
            public readonly UInt128 Fingerprint = fingerprint;
            public readonly DedupScope Scope = scope;
            public readonly byte[] CanonicalBytes = canonicalBytes;
            public GlobalTaskId TaskId = taskId;
            public LruNode? Prev;
            public LruNode? Next;
        }
    }
}
