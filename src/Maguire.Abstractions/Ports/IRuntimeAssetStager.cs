using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Verified staged binary asset metadata produced before the authoritative database transaction commits
/// (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>Q05</c>).
/// Committed atomically to <c>assets.object</c> and <c>assets.reference</c> inside the parent task commit transaction.
/// </summary>
/// <param name="ObjectId">Stable content-addressed object identifier (<c>{tenantId}:{sha256}</c>).</param>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="StoreId">Target object store identifier.</param>
/// <param name="StorageKey">Tenant-isolated CAS object key (<c>tenants/{tenantId}/cas/sha256/{sha256}</c>).</param>
/// <param name="ContentSha256">Verified lowercase SHA-256 hex digest.</param>
/// <param name="SizeBytes">Verified byte length.</param>
/// <param name="ContentType">MIME media type.</param>
/// <param name="FileName">Optional logical file name.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
/// <param name="IdempotencyKey">Unique per-task/per-run asset reference idempotency key.</param>
/// <param name="Bucket">Target object store bucket.</param>
/// <param name="SourceUri">Source URI or inline URI descriptor.</param>
/// <param name="AuthorizationScope">Authorization isolation scope.</param>
/// <param name="ETag">Optional HTTP ETag validator.</param>
public sealed record StagedAssetCommitRecord(
    string ObjectId,
    TenantId TenantId,
    string StoreId,
    string StorageKey,
    string ContentSha256,
    long SizeBytes,
    string ContentType,
    string? FileName,
    string? BusinessKey,
    string IdempotencyKey,
    string Bucket = "assets",
    string? SourceUri = null,
    string? AuthorizationScope = null,
    string? ETag = null)
{
    /// <summary>
    /// Gets a value indicating whether this staged asset reused an already-cataloged CAS object via
    /// HTTP <c>304 Not Modified</c> without re-uploading bytes, so authoritative commit MUST verify the
    /// <c>assets.object</c> row still exists rather than resurrecting a GC-deleted object.
    /// </summary>
    public bool ReusedFromNotModified { get; init; }
}

/// <summary>
/// Execution request for downloading, verifying, and staging a remote asset during a <see cref="TaskKind.AssetDownload"/> task.
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="SolutionId">Owning solution identifier.</param>
/// <param name="SpiderId">Owning spider identifier.</param>
/// <param name="SpiderVersion">Pinned spider version.</param>
/// <param name="RunId">Owning run identifier.</param>
/// <param name="TaskId">Owning task identifier.</param>
/// <param name="AttemptEpoch">Active attempt fencing epoch.</param>
/// <param name="Worker">Executing worker identity.</param>
/// <param name="Request">Declarative asset request specification.</param>
/// <param name="AssetKey">Stable logical checkpoint key within the tenant.</param>
/// <param name="LogicalName">Optional logical file name.</param>
/// <param name="ExpectedDigest">Optional expected SHA-256 digest.</param>
/// <param name="BusinessKey">Optional business correlation key.</param>
/// <param name="IdempotencyKey">Unique per-task/per-run asset reference idempotency key.</param>
public sealed record RemoteAssetStageRequest(
    TenantId TenantId,
    SolutionId SolutionId,
    SpiderId SpiderId,
    SpiderVersionId SpiderVersion,
    RunId RunId,
    GlobalTaskId TaskId,
    AttemptEpoch AttemptEpoch,
    WorkerIdentity Worker,
    RequestSpec Request,
    string AssetKey,
    string? LogicalName,
    AssetId? ExpectedDigest,
    string? BusinessKey,
    string IdempotencyKey);

/// <summary>
/// Runtime port staging inline and remote binary assets into <see cref="IObjectStore"/> before authoritative DB commit
/// (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>Q05</c>).
/// </summary>
public interface IRuntimeAssetStager
{
    /// <summary>
    /// Verifies digest and byte length of <paramref name="asset"/>, stages it into <see cref="IObjectStore"/> under
    /// tenant-isolated CAS storage, and returns a <see cref="StagedAssetCommitRecord"/> for atomic DB commit.
    /// </summary>
    ValueTask<StagedAssetCommitRecord> StageInlineAssetAsync(
        TenantId tenantId,
        RunId runId,
        GlobalTaskId taskId,
        string authorizationScope,
        InlineAssetEffect asset,
        string idempotencyKey,
        CancellationToken ct = default);

    /// <summary>
    /// Downloads a remote asset with Range-resume/ETag safety, verifies SHA-256, stages it into <see cref="IObjectStore"/>
    /// under tenant-isolated CAS storage, and returns a <see cref="StagedAssetCommitRecord"/> for atomic DB commit.
    /// </summary>
    ValueTask<StagedAssetCommitRecord> DownloadAndStageRemoteAssetAsync(
        RemoteAssetStageRequest request,
        CancellationToken ct = default);
}
