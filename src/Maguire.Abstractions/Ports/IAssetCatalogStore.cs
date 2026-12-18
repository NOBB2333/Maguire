using Maguire.Abstractions.Identifiers;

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
public sealed record AssetDownloadCheckpoint(
    string AssetKey,
    TenantId TenantId,
    Uri SourceUri,
    string AuthorizationScope,
    string? StrongETag,
    long? TotalLength,
    long FlushedBytes,
    IReadOnlyList<string> PartialChunkHashes,
    DateTimeOffset UpdatedAtUtc);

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
    GlobalTaskId? TaskId = null);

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
    /// Deletes a download checkpoint after successful completion or version reset.
    /// </summary>
    ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default);
}
