using System.Buffers;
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
    /// Builds a deterministic uniform <see cref="ShardRouteManifest"/> distributing <paramref name="virtualBucketCount"/>
    /// buckets across <paramref name="shardIds"/>.
    /// </summary>
    public static ShardRouteManifest CreateUniformManifest(
        long routeRevision,
        int virtualBucketCount,
        IReadOnlyList<string> shardIds,
        DateTimeOffset? updatedAtUtc = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(routeRevision);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(virtualBucketCount);
        ArgumentNullException.ThrowIfNull(shardIds);
        if (shardIds.Count == 0)
        {
            throw new ArgumentException("At least one shard ID is required.", nameof(shardIds));
        }

        Dictionary<int, ShardRouteEntry> buckets = new(virtualBucketCount);
        for (int b = 0; b < virtualBucketCount; b++)
        {
            string shard = shardIds[b % shardIds.Count];
            buckets[b] = new ShardRouteEntry(b, shard);
        }

        return new ShardRouteManifest(
            routeRevision,
            virtualBucketCount,
            buckets,
            (updatedAtUtc ?? DateTimeOffset.UtcNow).ToUniversalTime());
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
