using System.Security.Cryptography;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Assets;

/// <summary>
/// Default <see cref="IRuntimeAssetStager"/> implementation coordinating <see cref="IObjectStore"/>,
/// <see cref="IAssetCatalogStore"/>, and <see cref="AssetEngine"/> to stage inline and remote binary assets
/// into tenant-isolated CAS storage BEFORE authoritative database commit (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>Q05</c>).
/// </summary>
public sealed class RuntimeAssetStager : IRuntimeAssetStager
{
    private readonly IObjectStore _objectStore;
    private readonly IAssetCatalogStore _catalogStore;
    private readonly AssetEngine _assetEngine;
    private readonly IResourceGovernor _resourceGovernor;
    private readonly AssetEngineOptions _options;

    /// <summary>
    /// Initializes a new <see cref="RuntimeAssetStager"/>.
    /// </summary>
    public RuntimeAssetStager(
        IObjectStore objectStore,
        IAssetCatalogStore catalogStore,
        AssetEngine assetEngine,
        IResourceGovernor resourceGovernor,
        AssetEngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(objectStore);
        ArgumentNullException.ThrowIfNull(catalogStore);
        ArgumentNullException.ThrowIfNull(assetEngine);
        ArgumentNullException.ThrowIfNull(resourceGovernor);

        _objectStore = objectStore;
        _catalogStore = catalogStore;
        _assetEngine = assetEngine;
        _resourceGovernor = resourceGovernor;
        _options = options ?? new AssetEngineOptions();
    }

    /// <inheritdoc />
    public async ValueTask<StagedAssetCommitRecord> StageInlineAssetAsync(
        TenantId tenantId,
        RunId runId,
        GlobalTaskId taskId,
        string authorizationScope,
        InlineAssetEffect asset,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        ArgumentNullException.ThrowIfNull(asset);
        ArgumentException.ThrowIfNullOrWhiteSpace(authorizationScope);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);
        ct.ThrowIfCancellationRequested();

        // Verify SHA-256 digest of inline bytes before staging.
        Span<byte> actualHash = stackalloc byte[32];
        SHA256.HashData(asset.ContentBytes.Span, actualHash);
        AssetId verifiedDigest = AssetId.FromHashBytes(actualHash);
        if (verifiedDigest != asset.ContentDigest)
        {
            throw new InvalidDataException(
                $"Inline asset '{asset.FileName}' digest mismatch: expected {asset.ContentDigest}, computed {verifiedDigest}.");
        }

        ResourceScopeKey transferScope = new(ResourceScopeKind.Tenant, tenantId.Value);
        await using IResourcePermit stagePermit = await _resourceGovernor
            .AcquireStagePermitAsync(ResourceStageKind.FileTransfer, transferScope, asset.ContentBytes.Length, ct)
            .ConfigureAwait(false);

        string bucket = _options.DefaultBucket;
        string casKey = AssetEngine.FormatTenantCasObjectKey(tenantId, verifiedDigest);
        long sizeBytes = asset.ContentBytes.Length;

        AssetObjectRecord? existingCas = await _catalogStore
            .FindObjectByDigestAsync(tenantId, verifiedDigest, ct)
            .ConfigureAwait(false);

        bool alreadyPresent = false;
        if (existingCas is not null &&
            string.Equals(existingCas.Bucket, bucket, StringComparison.Ordinal) &&
            string.Equals(existingCas.ObjectKey, casKey, StringComparison.Ordinal))
        {
            ObjectMetadata? head = await _objectStore.HeadAsync(bucket, casKey, ct).ConfigureAwait(false);
            if (head is not null && head.LengthBytes == sizeBytes)
            {
                alreadyPresent = true;
            }
        }

        if (!alreadyPresent)
        {
            await using MemoryStream contentStream = new(asset.ContentBytes.ToArray(), writable: false);
            ObjectMetadata putMeta = await _objectStore.PutAsync(
                bucket,
                casKey,
                contentStream,
                asset.ContentType,
                expectedDigest: verifiedDigest,
                ct).ConfigureAwait(false);

            if (putMeta.LengthBytes != sizeBytes)
            {
                throw new IOException(
                    $"ObjectStore length mismatch after staging inline asset '{asset.FileName}': expected {sizeBytes}, got {putMeta.LengthBytes}.");
            }
        }

        return new StagedAssetCommitRecord(
            ObjectId: $"{tenantId.Value}:{verifiedDigest.Value}",
            TenantId: tenantId,
            StoreId: _options.StoreId,
            StorageKey: casKey,
            ContentSha256: verifiedDigest.Value,
            SizeBytes: sizeBytes,
            ContentType: asset.ContentType,
            FileName: asset.FileName,
            BusinessKey: asset.BusinessKey,
            IdempotencyKey: idempotencyKey.Trim(),
            Bucket: bucket,
            SourceUri: $"inline://{Uri.EscapeDataString(asset.FileName)}",
            AuthorizationScope: authorizationScope,
            ETag: $"\"{verifiedDigest.Value}\"");
    }

    /// <inheritdoc />
    public ValueTask<StagedAssetCommitRecord> DownloadAndStageRemoteAssetAsync(
        RemoteAssetStageRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        AssetDownloadRequest downloadRequest = new(
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersion,
            request.RunId,
            request.TaskId,
            request.AttemptEpoch,
            request.Worker,
            request.Request,
            request.AssetKey,
            request.ExpectedDigest,
            allowRangeResume: true);

        return _assetEngine.DownloadAndStageAsync(
            downloadRequest,
            request.IdempotencyKey,
            fileName: request.LogicalName,
            businessKey: request.BusinessKey,
            ct: ct);
    }
}
