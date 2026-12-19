using System.Buffers;
using System.Globalization;
using System.IO.Hashing;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Cluster;

/// <summary>
/// Exception thrown when a shard write or route lookup presents a stale <see cref="ShardRouteManifest.RouteRevision"/>
/// or targets a <see cref="BucketMigrationState.Frozen"/> bucket (<c>TECHNICAL-SPEC.md</c> §12.6).
/// </summary>
public sealed class StaleRouteRevisionException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="StaleRouteRevisionException"/>.
    /// </summary>
    public StaleRouteRevisionException(string message) : base(message)
    {
    }
}

/// <summary>
/// Resolved routing target specifying virtual bucket, partition, owning shard, and manifest revision.
/// </summary>
/// <param name="BucketId">Resolved virtual bucket identifier.</param>
/// <param name="PartitionId">Partition identifier mapped to <paramref name="BucketId"/>.</param>
/// <param name="ShardId">Authoritative owning shard identifier.</param>
/// <param name="RouteRevision">Manifest revision at resolution time.</param>
/// <param name="MigrationState">Bucket migration state.</param>
/// <param name="TargetShardId">Optional migration target shard during <see cref="BucketMigrationState.DualCheckMigrating"/>.</param>
public readonly record struct ShardRouteDecision(
    int BucketId,
    PartitionId PartitionId,
    string ShardId,
    long RouteRevision,
    BucketMigrationState MigrationState,
    string? TargetShardId);

/// <summary>
/// Deterministic virtual-bucket shard router using <c>XxHash3</c> (<c>TECHNICAL-SPEC.md</c> §12.3.1, §12.6).
/// Supports configurable virtual buckets (1024/4096), deterministic <see cref="DedupKey"/> ownership routing,
/// explicit <c>SessionAffinityKey</c> co-location, hot-source spreading, and versioned manifest fencing.
/// </summary>
public sealed class ShardRouter
{
    private readonly Lock _gate = new();
    private ShardRouteManifest _manifest;

    /// <summary>
    /// Initializes a new <see cref="ShardRouter"/> with an initial <see cref="ShardRouteManifest"/>.
    /// </summary>
    public ShardRouter(ShardRouteManifest initialManifest)
    {
        ArgumentNullException.ThrowIfNull(initialManifest);
        ValidateManifest(initialManifest);
        _manifest = initialManifest;
    }

    /// <summary>
    /// Gets the active <see cref="ShardRouteManifest"/> snapshot.
    /// </summary>
    public ShardRouteManifest CurrentManifest
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _manifest;
            }
        }
    }

    /// <summary>
    /// Maps an arbitrary 64-bit unsigned integer deterministically onto the open IEEE-754 unit interval <c>(0, 1)</c>
    /// using 52 top bits plus exact half-ULP (<c>53</c> exact significand bits, range <c>[2^-53, 1 - 2^-53]</c>)
    /// so <c>u</c> can NEVER round to <c>0.0</c> or <c>1.0</c> under IEEE-754 round-to-even.
    /// </summary>
    public static double MapUInt64ToOpenUnitInterval(ulong u64) =>
        ((u64 >> 12) + 0.5) / (1UL << 52);

    /// <summary>
    /// Builds a deterministic uniform <see cref="ShardRouteManifest"/> distributing <paramref name="virtualBucketCount"/>
    /// buckets across <paramref name="shardIds"/> via Weighted Rendezvous Hashing (HRW) using <c>XxHash3</c> and exact
    /// 53-bit open-interval mapping so scaling from <c>N</c> to <c>N + 1</c> shards moves ONLY buckets into the new shard
    /// (zero inter-existing-shard churn).
    /// </summary>
    public static ShardRouteManifest CreateUniformManifest(
        long routeRevision,
        int virtualBucketCount,
        IReadOnlyList<string> shardIds,
        DateTimeOffset? updatedAtUtc = null)
    {
        ArgumentNullException.ThrowIfNull(shardIds);
        if (shardIds.Count == 0)
        {
            throw new ArgumentException("At least one shard ID is required.", nameof(shardIds));
        }

        Dictionary<string, double> weights = new(shardIds.Count, StringComparer.Ordinal);
        foreach (string rawId in shardIds)
        {
            if (string.IsNullOrWhiteSpace(rawId))
            {
                throw new ArgumentException("Shard IDs must be non-empty.", nameof(shardIds));
            }

            string trimmed = rawId.Trim();
            if (!weights.TryAdd(trimmed, 1.0))
            {
                throw new ArgumentException($"Duplicate shard ID '{trimmed}' in manifest.", nameof(shardIds));
            }
        }

        return CreateWeightedManifest(routeRevision, virtualBucketCount, weights, updatedAtUtc);
    }

    /// <summary>
    /// Builds a deterministic weighted <see cref="ShardRouteManifest"/> distributing <paramref name="virtualBucketCount"/>
    /// buckets across <paramref name="shardWeights"/> via Weighted Rendezvous Hashing (HRW) using <c>XxHash3</c>
    /// and exact 53-bit IEEE-754 open-interval mapping.
    /// </summary>
    public static ShardRouteManifest CreateWeightedManifest(
        long routeRevision,
        int virtualBucketCount,
        IReadOnlyDictionary<string, double> shardWeights,
        DateTimeOffset? updatedAtUtc = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(routeRevision);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(virtualBucketCount);
        ArgumentNullException.ThrowIfNull(shardWeights);
        if (shardWeights.Count == 0)
        {
            throw new ArgumentException("At least one shard ID is required.", nameof(shardWeights));
        }

        List<(string ShardId, double Weight)> sortedShards = new(shardWeights.Count);
        HashSet<string> seenShardIds = new(StringComparer.Ordinal);
        foreach ((string rawId, double weight) in shardWeights)
        {
            if (string.IsNullOrWhiteSpace(rawId))
            {
                throw new ArgumentException("Shard IDs must be non-empty.", nameof(shardWeights));
            }

            if (double.IsNaN(weight) || double.IsInfinity(weight) || weight <= 0.0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(shardWeights),
                    $"Shard '{rawId}' weight must be finite and positive.");
            }

            string normalizedId = rawId.Trim();
            if (!seenShardIds.Add(normalizedId))
            {
                throw new ArgumentException($"Duplicate shard ID '{normalizedId}' after trimming.", nameof(shardWeights));
            }

            sortedShards.Add((normalizedId, weight));
        }

        sortedShards.Sort(static (a, b) => string.CompareOrdinal(a.ShardId, b.ShardId));

        Dictionary<int, ShardRouteEntry> buckets = new(virtualBucketCount);
        for (int b = 0; b < virtualBucketCount; b++)
        {
            string winner = SelectWeightedRendezvousShard(b, sortedShards);
            buckets[b] = new ShardRouteEntry(b, winner);
        }

        return new ShardRouteManifest(
            routeRevision,
            virtualBucketCount,
            buckets,
            (updatedAtUtc ?? DateTimeOffset.UtcNow).ToUniversalTime());
    }

    private static string SelectWeightedRendezvousShard(int bucket, List<(string ShardId, double Weight)> sortedShards)
    {
        string bestShard = sortedShards[0].ShardId;
        double bestScore = double.NegativeInfinity;
        Span<byte> stackBuf = stackalloc byte[256];

        foreach ((string shardId, double weight) in sortedShards)
        {
            string input = string.Create(CultureInfo.InvariantCulture, $"vbucket:{bucket}\u001fshard:{shardId}");
            int byteCount = Encoding.UTF8.GetByteCount(input);
            byte[]? rented = byteCount > stackBuf.Length ? ArrayPool<byte>.Shared.Rent(byteCount) : null;
            Span<byte> buf = rented is not null ? rented.AsSpan(0, byteCount) : stackBuf[..byteCount];
            try
            {
                int written = Encoding.UTF8.GetBytes(input.AsSpan(), buf);
                ulong u64 = XxHash3.HashToUInt64(buf[..written]);
                double u = MapUInt64ToOpenUnitInterval(u64);
                double score = -weight / Math.Log(u);
                if (score > bestScore)
                {
                    bestScore = score;
                    bestShard = shardId;
                }
            }
            finally
            {
                if (rented is not null)
                {
                    ArrayPool<byte>.Shared.Return(rented);
                }
            }
        }

        return bestShard;
    }

    /// <summary>
    /// Atomically updates the routing manifest, rejecting non-monotonic revisions.
    /// </summary>
    public void UpdateManifest(ShardRouteManifest nextManifest)
    {
        ArgumentNullException.ThrowIfNull(nextManifest);
        ValidateManifest(nextManifest);

        using (_gate.EnterScope())
        {
            if (nextManifest.RouteRevision <= _manifest.RouteRevision)
            {
                throw new StaleRouteRevisionException(
                    $"Cannot apply route revision {nextManifest.RouteRevision} <= current {_manifest.RouteRevision}.");
            }

            _manifest = nextManifest;
        }
    }

    /// <summary>
    /// Deterministically routes a canonical <see cref="DedupKey"/> to its exact owning virtual bucket and shard.
    /// Any two submissions of the same <see cref="DedupKey"/> ALWAYS map to the same shard owner.
    /// </summary>
    public ShardRouteDecision RouteDedupKey(
        DedupKey dedupKey,
        long? expectedRouteRevision = null,
        bool allowFrozenForRead = false)
    {
        if (dedupKey.Scope is null)
        {
            throw new ArgumentException("DedupKey.Scope must be non-null.", nameof(dedupKey));
        }

        ulong hash = ComputeScopeAndKeyHash(dedupKey.Scope, dedupKey.CanonicalKeyBytes.Span);
        return ResolveBucket(hash, expectedRouteRevision, allowFrozenForRead);
    }

    /// <summary>
    /// Routes a <see cref="TaskSpec"/> and its <see cref="DedupKey"/>.
    /// When <see cref="TaskSpec.DedupPolicy"/> is enabled, exact deduplication requires deterministic <see cref="DedupKey"/>
    /// ownership; when dedup is disabled and <see cref="TaskSpec.SessionAffinityKey"/> is set, co-locates by session affinity.
    /// </summary>
    public ShardRouteDecision RouteTask(
        TaskSpec spec,
        DedupKey dedupKey,
        long? expectedRouteRevision = null,
        bool allowFrozenForRead = false)
    {
        ArgumentNullException.ThrowIfNull(spec);
        if (!spec.DedupPolicy.Enabled && !string.IsNullOrWhiteSpace(spec.SessionAffinityKey))
        {
            return RouteSessionAffinity(spec.TenantId, spec.AuthorizationScope, spec.SessionAffinityKey, expectedRouteRevision, allowFrozenForRead);
        }

        return RouteDedupKey(dedupKey, expectedRouteRevision, allowFrozenForRead);
    }

    /// <summary>
    /// Routes session-bound tasks deterministically to co-locate cookie/cursor state.
    /// </summary>
    public ShardRouteDecision RouteSessionAffinity(
        TenantId tenantId,
        string authorizationScope,
        string sessionAffinityKey,
        long? expectedRouteRevision = null,
        bool allowFrozenForRead = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionAffinityKey);

        string composite = $"aff|{tenantId.Value}|{authorizationScope.Trim()}|{sessionAffinityKey.Trim()}";
        ulong hash = XxHash3.HashToUInt64(Encoding.UTF8.GetBytes(composite));
        return ResolveBucket(hash, expectedRouteRevision, allowFrozenForRead);
    }

    /// <summary>
    /// Spreads a hot source across <paramref name="subBucketCount"/> deterministic sub-buckets derived from
    /// <paramref name="canonicalKeyBytes"/> to avoid single-partition hot spots while preserving shared source quota.
    /// </summary>
    public ShardRouteDecision RouteHotSource(
        TenantId tenantId,
        string sourceId,
        ReadOnlySpan<byte> canonicalKeyBytes,
        int subBucketCount,
        long? expectedRouteRevision = null,
        bool allowFrozenForRead = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(subBucketCount);

        ulong keyHash = XxHash3.HashToUInt64(canonicalKeyBytes);
        uint subSlot = (uint)(keyHash % (uint)subBucketCount);
        string composite = $"hot|{tenantId.Value}|{sourceId.Trim()}|{subSlot}";
        ulong bucketHash = XxHash3.HashToUInt64(Encoding.UTF8.GetBytes(composite));
        return ResolveBucket(bucketHash, expectedRouteRevision, allowFrozenForRead);
    }

    private ShardRouteDecision ResolveBucket(ulong hash, long? expectedRouteRevision, bool allowFrozenForRead)
    {
        ShardRouteManifest manifest = CurrentManifest;
        if (expectedRouteRevision.HasValue && expectedRouteRevision.Value != manifest.RouteRevision)
        {
            throw new StaleRouteRevisionException(
                $"Stale route revision {expectedRouteRevision.Value}; authoritative revision is {manifest.RouteRevision}.");
        }

        int bucketId = (int)(hash % (uint)manifest.VirtualBucketCount);
        if (!manifest.Buckets.TryGetValue(bucketId, out ShardRouteEntry? entry))
        {
            throw new InvalidOperationException($"Bucket {bucketId} missing from ShardRouteManifest revision {manifest.RouteRevision}.");
        }

        if (!allowFrozenForRead && entry.MigrationState == BucketMigrationState.Frozen)
        {
            throw new StaleRouteRevisionException(
                $"Virtual bucket {bucketId} on shard '{entry.ShardId}' is currently Frozen for migration.");
        }

        return new ShardRouteDecision(
            bucketId,
            new PartitionId(bucketId),
            entry.ShardId,
            manifest.RouteRevision,
            entry.MigrationState,
            entry.TargetShardId);
    }

    private static ulong ComputeScopeAndKeyHash(DedupScope scope, ReadOnlySpan<byte> canonicalKeyBytes)
    {
        string prefix = $"{scope.TenantId.Value}|{(int)scope.Kind}|{scope.ScopeId}|{scope.SourceId}|{scope.AuthorizationScope}|{scope.TaskKind}|";
        int prefixByteCount = Encoding.UTF8.GetByteCount(prefix);
        int totalLen = prefixByteCount + canonicalKeyBytes.Length;

        byte[]? rented = totalLen > 1024 ? ArrayPool<byte>.Shared.Rent(totalLen) : null;
        Span<byte> buffer = rented is not null ? rented.AsSpan(0, totalLen) : stackalloc byte[totalLen];
        try
        {
            int written = Encoding.UTF8.GetBytes(prefix.AsSpan(), buffer);
            canonicalKeyBytes.CopyTo(buffer[written..]);
            return XxHash3.HashToUInt64(buffer);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private static void ValidateManifest(ShardRouteManifest manifest)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.RouteRevision);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(manifest.VirtualBucketCount);
        if (manifest.Buckets.Count != manifest.VirtualBucketCount)
        {
            throw new ArgumentException(
                $"Manifest bucket count ({manifest.Buckets.Count}) must equal VirtualBucketCount ({manifest.VirtualBucketCount}).",
                nameof(manifest));
        }
    }
}
