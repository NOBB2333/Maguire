using System.Collections.Concurrent;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Assets;

/// <summary>
/// Thread-safe in-memory <see cref="IAssetCatalogStore"/> for unit tests and ephemeral embedded hosts.
/// </summary>
public sealed class InMemoryAssetCatalogStore : IAssetCatalogStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string TenantId, string Digest), AssetObjectRecord> _objects = new();
    private readonly List<AssetReferenceRecord> _references = [];
    private readonly ConcurrentDictionary<(string TenantId, string AssetKey), AssetDownloadCheckpoint> _checkpoints = new();
    private readonly TimeProvider _timeProvider;
    private long _nextRefId;

    /// <summary>
    /// Initializes a new <see cref="InMemoryAssetCatalogStore"/>.
    /// </summary>
    public InMemoryAssetCatalogStore(TimeProvider? timeProvider = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using (_gate.EnterScope())
        {
            _objects.TryGetValue((tenantId.Value, digest.Value), out AssetObjectRecord? record);
            return ValueTask.FromResult(record);
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(
        AssetCommitRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        DateTimeOffset now = _timeProvider.GetUtcNow();
        using (_gate.EnterScope())
        {
            (string Value, string) key = (request.TenantId.Value, request.Digest.Value);
            if (!_objects.TryGetValue(key, out AssetObjectRecord? obj))
            {
                obj = new AssetObjectRecord(
                    request.TenantId,
                    request.Digest,
                    request.StoreId,
                    request.Bucket,
                    request.ObjectKey,
                    request.LengthBytes,
                    request.ContentType,
                    now);
                _objects[key] = obj;
            }

            long refId = ++_nextRefId;
            _references.Add(new AssetReferenceRecord(
                refId,
                request.TenantId,
                request.RunId,
                request.TaskId,
                request.Digest,
                request.SourceUri,
                request.AuthorizationScope,
                request.ETag,
                now));

            return ValueTask.FromResult(obj);
        }
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(
        TenantId tenantId,
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using (_gate.EnterScope())
        {
            List<AssetReferenceRecord> matches = _references
                .Where(r => r.TenantId == tenantId && r.TaskId == taskId)
                .ToList();
            return ValueTask.FromResult<IReadOnlyList<AssetReferenceRecord>>(matches);
        }
    }

    /// <inheritdoc />
    public ValueTask<int> CountObjectReferencesAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using (_gate.EnterScope())
        {
            int count = _references.Count(r => r.TenantId == tenantId && r.Digest == digest);
            return ValueTask.FromResult(count);
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);
        ct.ThrowIfCancellationRequested();
        _checkpoints.TryGetValue((tenantId.Value, assetKey.Trim()), out AssetDownloadCheckpoint? cp);
        return ValueTask.FromResult(cp);
    }

    /// <inheritdoc />
    public ValueTask SaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        ct.ThrowIfCancellationRequested();
        _checkpoints[(checkpoint.TenantId.Value, checkpoint.AssetKey)] = checkpoint;
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(_checkpoints.TryRemove((tenantId.Value, assetKey.Trim()), out _));
    }
}
