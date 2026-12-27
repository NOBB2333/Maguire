using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Committed tenant-scoped content-addressed asset object record in <see cref="IAssetCatalogStore"/>
/// (<c>TECHNICAL-SPEC.md</c> §11.2, §12.5.2).
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="Digest">SHA-256 content digest.</param>
/// <param name="StoreId">Target object store identifier.</param>
/// <param name="Bucket">Object store bucket or container.</param>
/// <param name="ObjectKey">Tenant-namespaced object key.</param>
/// <param name="LengthBytes">Verified byte length.</param>
/// <param name="ContentType">Optional MIME content type.</param>
/// <param name="CreatedAtUtc">UTC timestamp when first committed.</param>
public sealed record AssetObjectRecord(
    TenantId TenantId,
    AssetId Digest,
    string StoreId,
    string Bucket,
    string ObjectKey,
    long LengthBytes,
    string? ContentType,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Business reference linking a logical run/task/source URI to a committed CAS <see cref="AssetId"/>.
/// </summary>
/// <param name="ReferenceId">Unique monotonic reference identifier.</param>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="RunId">Optional owning run identifier.</param>
/// <param name="TaskId">Optional owning task identifier.</param>
/// <param name="Digest">Committed SHA-256 asset digest.</param>
/// <param name="SourceUri">Normalized source URI.</param>
/// <param name="AuthorizationScope">Authorization isolation scope.</param>
/// <param name="ETag">Optional HTTP ETag observed at acquisition.</param>
/// <param name="CreatedAtUtc">UTC timestamp when recorded.</param>
public sealed record AssetReferenceRecord(
    long ReferenceId,
    TenantId TenantId,
    RunId? RunId,
    GlobalTaskId? TaskId,
    AssetId Digest,
    string SourceUri,
    string AuthorizationScope,
    string? ETag,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Durable range-resume download checkpoint persisted only after corresponding file bytes have been flushed to disk (<c>R09</c>).
/// </summary>
/// <param name="AssetKey">Stable caller-supplied logical asset key within the tenant.</param>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SourceUri">Origin source URI.</param>
/// <param name="AuthorizationScope">Authorization isolation scope.</param>
/// <param name="StrongETag">Observed strong HTTP ETag when available.</param>
/// <param name="TotalLength">Known total content length when declared by server.</param>
/// <param name="FlushedBytes">Number of contiguous bytes durably flushed to disk (<c>RandomAccess.FlushToDisk</c>).</param>
/// <param name="PartialChunkHashes">Optional ordered SHA-256 digests of flushed chunks.</param>
/// <param name="UpdatedAtUtc">UTC timestamp when checkpoint was updated.</param>
/// <param name="Version">Monotonic CAS checkpoint version (0 for unversioned legacy writes; strictly increasing for CAS-guarded writes).</param>
public sealed record AssetDownloadCheckpoint(
    string AssetKey,
    TenantId TenantId,
    Uri SourceUri,
    string AuthorizationScope,
    string? StrongETag,
    long? TotalLength,
    long FlushedBytes,
    IReadOnlyList<string> PartialChunkHashes,
    DateTimeOffset UpdatedAtUtc,
    long Version = 0);

/// <summary>
/// Atomic catalog commit request executed only after the payload is verified and staged in <see cref="IObjectStore"/>.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="Digest">Verified SHA-256 content digest.</param>
/// <param name="StoreId">Target object store identifier.</param>
/// <param name="Bucket">Object store bucket.</param>
/// <param name="ObjectKey">Tenant-namespaced object key.</param>
/// <param name="LengthBytes">Verified byte length.</param>
/// <param name="ContentType">Optional MIME content type.</param>
/// <param name="SourceUri">Source URI from which the asset was acquired.</param>
/// <param name="AuthorizationScope">Authorization isolation scope.</param>
/// <param name="ETag">Optional HTTP ETag validator.</param>
/// <param name="RunId">Optional owning run identifier.</param>
/// <param name="TaskId">Optional owning task identifier.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
/// <param name="FileName">Optional caller-supplied display filename.</param>
/// <param name="IdempotencyKey">Optional per-Run reference idempotency key.</param>
public sealed record AssetCommitRequest(
    TenantId TenantId,
    AssetId Digest,
    string StoreId,
    string Bucket,
    string ObjectKey,
    long LengthBytes,
    string? ContentType,
    string SourceUri,
    string AuthorizationScope,
    string? ETag,
    RunId? RunId = null,
    GlobalTaskId? TaskId = null,
    string? BusinessKey = null,
    string? FileName = null,
    string? IdempotencyKey = null);

/// <summary>
/// Sanitized Run-scoped asset reference item returned by <see cref="IAssetCatalogStore.QueryRunAssetsPagedAsync"/> (<c>F05</c>).
/// Intentionally omits storage bucket, raw object keys, filesystem paths, and <c>source_uri</c> query strings/signatures.
/// </summary>
public sealed record RunAssetReferenceItem(
    long ReferenceId,
    RunId RunId,
    GlobalTaskId? TaskId,
    string? BusinessKey,
    string SafeFileName,
    string ContentType,
    long LengthBytes,
    AssetId Sha256Digest,
    DateTimeOffset CreatedAtUtc,
    string AvailabilityState);

/// <summary>
/// Cursor-paginated Run asset catalog page separating total reference count from deduplicated CAS object count (<c>F05</c>).
/// </summary>
public sealed record RunAssetsPage(
    IReadOnlyList<RunAssetReferenceItem> Items,
    long? NextCursor,
    bool HasMore,
    long TotalReferenceCount,
    long DistinctObjectCount);

/// <summary>
/// Internal descriptor returned by <see cref="IAssetCatalogStore.ResolveRunAssetForReadAsync"/> only when
/// <c>(tenant_id, run_id, reference_id)</c> matches. Never serialize <see cref="ObjectRef"/> to external clients (<c>F05</c>).
/// </summary>
public sealed record ResolvedRunAssetReadDescriptor(
    long ReferenceId,
    StoredObjectRef ObjectRef,
    string SafeFileName,
    string ContentType,
    long LengthBytes,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Shared filename sanitization helper for <see cref="IAssetCatalogStore"/> implementations (<c>F05</c>).
/// Strips directory segments, query strings, fragments, and control characters so storage paths and signatures never leak.
/// </summary>
public static class AssetFileNameSanitizer
{
    /// <summary>
    /// Derives a safe download display filename from <paramref name="fileName"/> or <paramref name="sourceUri"/>.
    /// </summary>
    public static string DeriveSafeFileName(string? fileName, string? sourceUri, long referenceId)
    {
        if (TryCleanCandidate(fileName, out string cleaned))
        {
            return cleaned;
        }

        if (!string.IsNullOrWhiteSpace(sourceUri))
        {
            string trimmed = sourceUri.Trim();
            int queryOrFragment = trimmed.IndexOfAny(['?', '#']);
            if (queryOrFragment >= 0)
            {
                trimmed = trimmed[..queryOrFragment];
            }

            string pathOnly = Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? absUri)
                ? absUri.AbsolutePath
                : trimmed;

            string unescaped;
            try
            {
                unescaped = Uri.UnescapeDataString(pathOnly);
            }
            catch (UriFormatException)
            {
                unescaped = pathOnly;
            }

            int afterUnescapeQuery = unescaped.IndexOfAny(['?', '#']);
            if (afterUnescapeQuery >= 0)
            {
                unescaped = unescaped[..afterUnescapeQuery];
            }

            if (TryCleanCandidate(unescaped, out string fromUri))
            {
                return fromUri;
            }
        }

        return $"asset-{referenceId.ToString(System.Globalization.CultureInfo.InvariantCulture)}";
    }

    private static bool TryCleanCandidate(string? raw, out string result)
    {
        result = string.Empty;
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        string candidate = raw.Trim();
        int qIdx = candidate.IndexOfAny(['?', '#']);
        if (qIdx >= 0)
        {
            candidate = candidate[..qIdx];
        }

        candidate = candidate.Replace('\\', '/');
        int lastSlash = candidate.LastIndexOf('/');
        if (lastSlash >= 0)
        {
            candidate = candidate[(lastSlash + 1)..];
        }

        Span<char> buffer = candidate.Length <= 256 ? stackalloc char[candidate.Length] : new char[candidate.Length];
        int len = 0;
        foreach (char c in candidate)
        {
            if (char.IsControl(c) || c is '/' or '\\' or '?' or '#' or '\0' or ':' or '*' or '"' or '<' or '>' or '|')
            {
                continue;
            }

            buffer[len++] = c;
        }

        string cleaned = new string(buffer[..len]).Trim();
        if (cleaned.Length == 0 || cleaned is "." or "..")
        {
            return false;
        }

        result = cleaned.Length > 200 ? cleaned[..200] : cleaned;
        return true;
    }
}

/// <summary>
/// Authoritative catalog and checkpoint store for tenant-scoped content-addressed assets
/// (<c>TECHNICAL-SPEC.md</c> §11.2, §12.5.2, <c>R09</c>).
/// </summary>
public interface IAssetCatalogStore
{
    /// <summary>
    /// Looks up an already-committed tenant-scoped CAS object by its <see cref="AssetId"/>.
    /// </summary>
    ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically records the tenant-scoped CAS object (idempotent on <c>(tenant_id, sha256_digest)</c>)
    /// and inserts the associated task/run asset reference in one database transaction.
    /// </summary>
    ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(
        AssetCommitRequest request,
        CancellationToken ct = default);

    /// <summary>
    /// Lists committed asset references associated with <paramref name="taskId"/> inside <paramref name="tenantId"/>.
    /// </summary>
    ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(
        TenantId tenantId,
        GlobalTaskId taskId,
        CancellationToken ct = default);

    /// <summary>
    /// Counts active references pointing to <paramref name="digest"/> inside <paramref name="tenantId"/>.
    /// </summary>
    ValueTask<int> CountObjectReferencesAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves a durable range-resume checkpoint if present.
    /// </summary>
    ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default);

    /// <summary>
    /// Persists or updates a durable range-resume checkpoint after file bytes are flushed to disk.
    /// </summary>
    ValueTask SaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically persists or updates a durable range-resume checkpoint using a monotonic version CAS guard.
    /// Returns <see langword="false"/> when a concurrent writer has already persisted an equal or higher
    /// <see cref="AssetDownloadCheckpoint.Version"/>.
    /// </summary>
    async ValueTask<bool> TrySaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        await SaveCheckpointAsync(checkpoint, ct).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Atomically attaches a new asset reference ONLY if the tenant-scoped CAS object still exists in the catalog
    /// (preventing HTTP 304 Not Modified from resurrecting GC-deleted CAS objects).
    /// Returns <see langword="null"/> if the object no longer exists.
    /// </summary>
    async ValueTask<AssetObjectRecord?> TryAddReferenceToExistingObjectAsync(
        AssetCommitRequest request,
        CancellationToken ct = default)
    {
        AssetObjectRecord? existing = await FindObjectByDigestAsync(request.TenantId, request.Digest, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return null;
        }

        return await CommitObjectAndReferenceAsync(request, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Deletes a download checkpoint after successful completion or version reset.
    /// </summary>
    ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically deletes a download checkpoint only when its stored <see cref="AssetDownloadCheckpoint.Version"/>
    /// matches <paramref name="expectedVersion"/>, preventing a lagging attempt from deleting a newer checkpoint
    /// created by a concurrent attempt.
    /// </summary>
    async ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        long expectedVersion,
        CancellationToken ct = default)
    {
        AssetDownloadCheckpoint? current = await GetCheckpointAsync(tenantId, assetKey, ct).ConfigureAwait(false);
        if (current is null || current.Version != expectedVersion)
        {
            return false;
        }

        return await DeleteCheckpointAsync(tenantId, assetKey, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Queries sanitized committed asset references for <paramref name="runId"/> within <paramref name="tenantId"/>
    /// using keyset pagination on <c>reference_id</c> (<c>F05</c>).
    /// </summary>
    ValueTask<RunAssetsPage> QueryRunAssetsPagedAsync(
        TenantId tenantId,
        RunId runId,
        long? cursorReferenceId = null,
        int limit = 50,
        CancellationToken ct = default);

    /// <summary>
    /// Resolves the internal object-store read descriptor strictly when <c>(tenant_id, run_id, reference_id)</c> matches (<c>F05</c>).
    /// </summary>
    ValueTask<ResolvedRunAssetReadDescriptor?> ResolveRunAssetForReadAsync(
        TenantId tenantId,
        RunId runId,
        long referenceId,
        CancellationToken ct = default);
}
