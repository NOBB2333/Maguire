using System.Collections.Concurrent;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Assets;

/// <summary>
/// Thread-safe in-memory <see cref="IAssetCatalogStore"/> for unit tests and ephemeral embedded hosts.
/// </summary>
public sealed class InMemoryAssetCatalogStore : IAssetCatalogStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<(string TenantId, string Digest), AssetObjectRecord> _objects = new();
    private readonly List<ReferenceEntry> _references = [];
    private readonly ConcurrentDictionary<(string TenantId, string AssetKey), AssetDownloadCheckpoint> _checkpoints = new();
    private readonly TimeProvider _timeProvider;
    private long _nextRefId;

    private sealed record ReferenceEntry(
        AssetReferenceRecord Record,
        string? BusinessKey,
        string? FileName,
        string? IdempotencyKey);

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

            if (!string.IsNullOrWhiteSpace(request.IdempotencyKey) && request.RunId.HasValue)
            {
                string idem = request.IdempotencyKey.Trim();
                bool duplicate = _references.Any(r =>
                    r.Record.TenantId == request.TenantId &&
                    r.Record.RunId == request.RunId &&
                    string.Equals(r.IdempotencyKey, idem, StringComparison.Ordinal));
                if (duplicate)
                {
                    return ValueTask.FromResult(obj);
                }
            }

            long refId = ++_nextRefId;
            AssetReferenceRecord refRecord = new(
                refId,
                request.TenantId,
                request.RunId,
                request.TaskId,
                request.Digest,
                request.SourceUri,
                request.AuthorizationScope,
                request.ETag,
                now);
            _references.Add(new ReferenceEntry(
                refRecord,
                string.IsNullOrWhiteSpace(request.BusinessKey) ? null : request.BusinessKey.Trim(),
                string.IsNullOrWhiteSpace(request.FileName) ? null : request.FileName.Trim(),
                string.IsNullOrWhiteSpace(request.IdempotencyKey) ? null : request.IdempotencyKey.Trim()));

            return ValueTask.FromResult(obj);
        }
    }

    /// <inheritdoc />
    public ValueTask<AssetObjectRecord?> TryAddReferenceToExistingObjectAsync(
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
                return ValueTask.FromResult<AssetObjectRecord?>(null);
            }

            if (!string.IsNullOrWhiteSpace(request.IdempotencyKey) && request.RunId.HasValue)
            {
                string idem = request.IdempotencyKey.Trim();
                bool duplicate = _references.Any(r =>
                    r.Record.TenantId == request.TenantId &&
                    r.Record.RunId == request.RunId &&
                    string.Equals(r.IdempotencyKey, idem, StringComparison.Ordinal));
                if (duplicate)
                {
                    return ValueTask.FromResult<AssetObjectRecord?>(obj);
                }
            }

            long refId = ++_nextRefId;
            AssetReferenceRecord refRecord = new(
                refId,
                request.TenantId,
                request.RunId,
                request.TaskId,
                request.Digest,
                request.SourceUri,
                request.AuthorizationScope,
                request.ETag,
                now);
            _references.Add(new ReferenceEntry(
                refRecord,
                string.IsNullOrWhiteSpace(request.BusinessKey) ? null : request.BusinessKey.Trim(),
                string.IsNullOrWhiteSpace(request.FileName) ? null : request.FileName.Trim(),
                string.IsNullOrWhiteSpace(request.IdempotencyKey) ? null : request.IdempotencyKey.Trim()));

            return ValueTask.FromResult<AssetObjectRecord?>(obj);
        }
    }

    /// <summary>
    /// Deletes a CAS object record from the in-memory catalog (for orphan GC and 304 non-resurrection testing).
    /// </summary>
    public bool RemoveObject(TenantId tenantId, AssetId digest)
    {
        using (_gate.EnterScope())
        {
            return _objects.Remove((tenantId.Value, digest.Value));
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
                .Where(r => r.Record.TenantId == tenantId && r.Record.TaskId == taskId)
                .Select(static r => r.Record)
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
            int count = _references.Count(r => r.Record.TenantId == tenantId && r.Record.Digest == digest);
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
    public async ValueTask SaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        bool saved = await TrySaveCheckpointAsync(checkpoint, ct).ConfigureAwait(false);
        if (!saved)
        {
            throw new InvalidOperationException(
                $"Stale asset download checkpoint version conflict for '{checkpoint.TenantId.Value}/{checkpoint.AssetKey}' (version {checkpoint.Version}).");
        }
    }

    /// <inheritdoc />
    public ValueTask<bool> TrySaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);
        ct.ThrowIfCancellationRequested();

        (string TenantId, string AssetKey) key = (checkpoint.TenantId.Value, checkpoint.AssetKey);
        using (_gate.EnterScope())
        {
            if (checkpoint.Version > 0 &&
                _checkpoints.TryGetValue(key, out AssetDownloadCheckpoint? existing) &&
                existing.Version >= checkpoint.Version)
            {
                return ValueTask.FromResult(false);
            }

            _checkpoints[key] = checkpoint;
            return ValueTask.FromResult(true);
        }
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

    /// <inheritdoc />
    public ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        long expectedVersion,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);
        ct.ThrowIfCancellationRequested();

        (string TenantId, string AssetKey) key = (tenantId.Value, assetKey.Trim());
        using (_gate.EnterScope())
        {
            if (!_checkpoints.TryGetValue(key, out AssetDownloadCheckpoint? existing) ||
                existing.Version != expectedVersion)
            {
                return ValueTask.FromResult(false);
            }

            return ValueTask.FromResult(_checkpoints.TryRemove(key, out _));
        }
    }

    /// <inheritdoc />
    public ValueTask<RunAssetsPage> QueryRunAssetsPagedAsync(
        TenantId tenantId,
        RunId runId,
        long? cursorReferenceId = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        int clampedLimit = Math.Clamp(limit, 1, 200);

        using (_gate.EnterScope())
        {
            List<ReferenceEntry> allForRun = _references
                .Where(r => r.Record.TenantId == tenantId && r.Record.RunId == runId)
                .OrderBy(static r => r.Record.ReferenceId)
                .ToList();

            long totalRefCount = allForRun.Count;
            long distinctObjCount = allForRun
                .Select(static r => r.Record.Digest.Value)
                .Distinct(StringComparer.Ordinal)
                .Count();

            List<ReferenceEntry> slice = allForRun
                .Where(r => !cursorReferenceId.HasValue || r.Record.ReferenceId > cursorReferenceId.Value)
                .Take(clampedLimit + 1)
                .ToList();

            bool hasMore = slice.Count > clampedLimit;
            if (hasMore)
            {
                slice.RemoveAt(slice.Count - 1);
            }

            List<RunAssetReferenceItem> items = new(slice.Count);
            foreach (ReferenceEntry entry in slice)
            {
                AssetReferenceRecord r = entry.Record;
                bool hasObj = _objects.TryGetValue((r.TenantId.Value, r.Digest.Value), out AssetObjectRecord? obj);
                items.Add(new RunAssetReferenceItem(
                    r.ReferenceId,
                    runId,
                    r.TaskId,
                    entry.BusinessKey,
                    AssetFileNameSanitizer.DeriveSafeFileName(entry.FileName, r.SourceUri, r.ReferenceId),
                    obj?.ContentType ?? "application/octet-stream",
                    obj?.LengthBytes ?? 0L,
                    r.Digest,
                    r.CreatedAtUtc,
                    hasObj ? "Available" : "Missing"));
            }

            long? nextCursor = hasMore && items.Count > 0 ? items[^1].ReferenceId : null;
            return ValueTask.FromResult(new RunAssetsPage(items, nextCursor, hasMore, totalRefCount, distinctObjCount));
        }
    }

    /// <inheritdoc />
    public ValueTask<ResolvedRunAssetReadDescriptor?> ResolveRunAssetForReadAsync(
        TenantId tenantId,
        RunId runId,
        long referenceId,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using (_gate.EnterScope())
        {
            ReferenceEntry? entry = _references.FirstOrDefault(r =>
                r.Record.TenantId == tenantId &&
                r.Record.RunId == runId &&
                r.Record.ReferenceId == referenceId);
            if (entry is null)
            {
                return ValueTask.FromResult<ResolvedRunAssetReadDescriptor?>(null);
            }

            if (!_objects.TryGetValue((tenantId.Value, entry.Record.Digest.Value), out AssetObjectRecord? obj))
            {
                return ValueTask.FromResult<ResolvedRunAssetReadDescriptor?>(null);
            }

            string contentType = obj.ContentType ?? "application/octet-stream";
            StoredObjectRef objRef = new(
                obj.StoreId,
                obj.Bucket,
                obj.ObjectKey,
                obj.Digest,
                obj.LengthBytes,
                contentType);

            return ValueTask.FromResult<ResolvedRunAssetReadDescriptor?>(new ResolvedRunAssetReadDescriptor(
                entry.Record.ReferenceId,
                objRef,
                AssetFileNameSanitizer.DeriveSafeFileName(entry.FileName, entry.Record.SourceUri, entry.Record.ReferenceId),
                contentType,
                obj.LengthBytes,
                entry.Record.CreatedAtUtc));
        }
    }
}
