using System.Buffers;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Microsoft.Win32.SafeHandles;

namespace Maguire.Assets;

/// <summary>
/// Streaming binary asset acquisition and content-addressed storage engine (<c>TECHNICAL-SPEC.md</c> §9.2, §11.2, §12.5, <c>R09</c>).
/// Uses bounded pooled chunks, durable <see cref="RandomAccess.FlushToDisk"/> range checkpoints, strict <c>206</c>/<c>Content-Range</c>/strong-<c>ETag</c>
/// validation with clean <c>200</c>/version-change fallback, and staging-before-DB-commit CAS deduplication.
/// </summary>
public sealed class AssetEngine
{
    private readonly IRequestExecutor _requestExecutor;
    private readonly IObjectStore _objectStore;
    private readonly IAssetCatalogStore _catalogStore;
    private readonly IResourceGovernor _resourceGovernor;
    private readonly AssetEngineOptions _options;
    private readonly IActiveDownloadTracker? _downloadTracker;

    /// <summary>
    /// Initializes a new <see cref="AssetEngine"/>.
    /// </summary>
    public AssetEngine(
        IRequestExecutor requestExecutor,
        IObjectStore objectStore,
        IAssetCatalogStore catalogStore,
        IResourceGovernor resourceGovernor,
        AssetEngineOptions? options = null,
        IActiveDownloadTracker? downloadTracker = null)
    {
        ArgumentNullException.ThrowIfNull(requestExecutor);
        ArgumentNullException.ThrowIfNull(objectStore);
        ArgumentNullException.ThrowIfNull(catalogStore);
        ArgumentNullException.ThrowIfNull(resourceGovernor);

        _requestExecutor = requestExecutor;
        _objectStore = objectStore;
        _catalogStore = catalogStore;
        _resourceGovernor = resourceGovernor;
        _options = options ?? new AssetEngineOptions();
        _downloadTracker = downloadTracker;

        if (_options.StreamChunkSizeBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "StreamChunkSizeBytes must be positive.");
        }

        if (_options.CheckpointFlushIntervalBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "CheckpointFlushIntervalBytes must be positive.");
        }

        Directory.CreateDirectory(_options.StagingDirectory);
    }

    /// <summary>
    /// Gets the configured tenant-scoped CAS object key (<c>{tenantId}/cas/{sha256}</c>).
    /// </summary>
    public static string FormatCasObjectKey(TenantId tenantId, AssetId digest) =>
        $"{tenantId.Value}/cas/{digest.Value}";

    /// <summary>
    /// Gets the tenant-isolated runtime CAS object key (<c>tenants/{tenantId}/cas/sha256/{sha256}</c>).
    /// </summary>
    public static string FormatTenantCasObjectKey(TenantId tenantId, AssetId digest) =>
        $"tenants/{tenantId.Value}/cas/sha256/{digest.Value}";

    /// <summary>
    /// Downloads, verifies, and stages a remote asset into <see cref="IObjectStore"/> without writing
    /// <c>assets.object</c>/<c>assets.reference</c> rows so the caller can commit them atomically inside the
    /// authoritative task commit transaction (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>Q05</c>).
    /// </summary>
    public async ValueTask<StagedAssetCommitRecord> DownloadAndStageAsync(
        AssetDownloadRequest request,
        string idempotencyKey,
        string? fileName = null,
        string? businessKey = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);

        StagedTransferResult staged = await DownloadAndStageCoreAsync(
            request,
            useTenantPrefixCasLayout: true,
            ct).ConfigureAwait(false);

        return new StagedAssetCommitRecord(
            ObjectId: $"{request.TenantId.Value}:{staged.Digest.Value}",
            TenantId: request.TenantId,
            StoreId: _options.StoreId,
            StorageKey: staged.ObjectKey,
            ContentSha256: staged.Digest.Value,
            SizeBytes: staged.TotalFileLength,
            ContentType: staged.ContentType ?? "application/octet-stream",
            FileName: fileName,
            BusinessKey: businessKey,
            IdempotencyKey: idempotencyKey.Trim(),
            Bucket: staged.Bucket,
            SourceUri: request.Request.RequestUri.OriginalString,
            AuthorizationScope: request.Request.Target.AuthorizationScope,
            ETag: staged.FinalETag);
    }

    /// <summary>
    /// Downloads, verifies, stages, deduplicates via tenant-scoped CAS, and atomically commits an asset reference.
    /// </summary>
    public async ValueTask<AssetDownloadResult> DownloadAndCommitAsync(
        AssetDownloadRequest request,
        CancellationToken ct = default)
    {
        StagedTransferResult staged = await DownloadAndStageCoreAsync(
            request,
            useTenantPrefixCasLayout: false,
            ct).ConfigureAwait(false);

        AssetObjectRecord committedObject = await _catalogStore.CommitObjectAndReferenceAsync(
            new AssetCommitRequest(
                request.TenantId,
                staged.Digest,
                _options.StoreId,
                staged.Bucket,
                staged.ObjectKey,
                staged.TotalFileLength,
                staged.ContentType,
                request.Request.RequestUri.OriginalString,
                request.Request.Target.AuthorizationScope,
                staged.FinalETag,
                request.RunId,
                request.TaskId),
            ct).ConfigureAwait(false);

        StoredObjectRef storedRef = new(
            committedObject.StoreId,
            committedObject.Bucket,
            committedObject.ObjectKey,
            committedObject.Digest,
            committedObject.LengthBytes,
            committedObject.ContentType,
            staged.ObjectVersionId);

        return new AssetDownloadResult(
            committedObject,
            storedRef,
            staged.DeduplicatedByCas,
            staged.ResumedFromCheckpoint,
            staged.RestartedFromZeroOnFallback,
            staged.FinalStatusCode,
            staged.FinalETag,
            staged.BytesWrittenThisCall);
    }

    private async ValueTask<StagedTransferResult> DownloadAndStageCoreAsync(
        AssetDownloadRequest request,
        bool useTenantPrefixCasLayout,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        ResourceScopeKey transferScope = new(ResourceScopeKind.Tenant, request.TenantId.Value);
        await using IResourcePermit stagePermit = await _resourceGovernor
            .AcquireStagePermitAsync(ResourceStageKind.FileTransfer, transferScope, _options.StreamChunkSizeBytes, ct)
            .ConfigureAwait(false);
        using IDisposable? activeDownload = _downloadTracker?.BeginDownload(request.TenantId, request.RunId, request.SpiderId);

        string stagingPath = GetStagingFilePath(request.TenantId, request.AssetKey);
        string? stagingDir = Path.GetDirectoryName(stagingPath);
        if (!string.IsNullOrEmpty(stagingDir))
        {
            Directory.CreateDirectory(stagingDir);
        }

        AssetDownloadCheckpoint? checkpoint = request.AllowRangeResume
            ? await _catalogStore.GetCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false)
            : null;

        long resumeFromOffset = 0;
        string? expectedStrongETag = null;
        long? expectedTotalLength = null;
        List<string> chunkHashes = [];

        if (checkpoint is not null && File.Exists(stagingPath))
        {
            FileInfo fi = new(stagingPath);
            if (checkpoint.FlushedBytes > 0 &&
                fi.Length >= checkpoint.FlushedBytes &&
                string.Equals(checkpoint.AuthorizationScope, request.Request.Target.AuthorizationScope, StringComparison.Ordinal))
            {
                // Truncate any unflushed trailing bytes beyond the durable flushed checkpoint (R09).
                if (fi.Length > checkpoint.FlushedBytes)
                {
                    using SafeFileHandle truncateHandle = File.OpenHandle(stagingPath, FileMode.Open, FileAccess.Write, FileShare.None);
                    RandomAccess.SetLength(truncateHandle, checkpoint.FlushedBytes);
                    RandomAccess.FlushToDisk(truncateHandle);
                }

                resumeFromOffset = checkpoint.FlushedBytes;
                expectedStrongETag = checkpoint.StrongETag;
                expectedTotalLength = checkpoint.TotalLength;
                chunkHashes.AddRange(checkpoint.PartialChunkHashes);
            }
            else
            {
                TryDeleteFile(stagingPath);
                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);
            }
        }
        else if (checkpoint is not null)
        {
            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);
        }

        bool resumedFromCheckpoint = false;
        bool restartedFromZeroOnFallback = false;
        long bytesWrittenThisCall = 0;
        string? finalETag;
        string? contentType;
        int finalStatusCode;
        long totalFileLength;

        RequestExecutionContext execCtx = new(
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersion,
            request.RunId,
            request.TaskId,
            request.AttemptEpoch,
            request.Worker,
            Session: null,
            ct);

        while (true)
        {
            long currentResumeOffset = resumeFromOffset;
            string? currentETag = expectedStrongETag;

            using TransportResponse response = await ExecuteAssetRequestAsync(
                execCtx,
                request.Request,
                currentResumeOffset,
                currentETag,
                ct).ConfigureAwait(false);

            finalStatusCode = response.Metadata.StatusCode;
            contentType = response.Metadata.ContentType;
            string? responseETag = TryGetHeader(response.Metadata.Headers, "ETag");
            string? responseStrongETag = IsStrongETag(responseETag) ? responseETag : null;

            if (finalStatusCode == (int)HttpStatusCode.RequestedRangeNotSatisfiable)
            {
                // Cleanly discard invalid range state and restart from offset 0 once.
                if (currentResumeOffset > 0)
                {
                    TryDeleteFile(stagingPath);
                    await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);
                    resumeFromOffset = 0;
                    expectedStrongETag = null;
                    expectedTotalLength = null;
                    chunkHashes.Clear();
                    restartedFromZeroOnFallback = true;
                    continue;
                }

                throw new HttpRequestException(
                    $"Asset request returned HTTP 416 Range Not Satisfiable at offset 0 for '{request.AssetKey}'.",
                    inner: null,
                    HttpStatusCode.RequestedRangeNotSatisfiable);
            }

            if (finalStatusCode == (int)HttpStatusCode.OK)
            {
                if (currentResumeOffset > 0)
                {
                    // R09: Server ignored Range and returned 200 OK — NEVER append to existing partial file!
                    TryDeleteFile(stagingPath);
                    await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);
                    resumeFromOffset = 0;
                    expectedStrongETag = null;
                    expectedTotalLength = null;
                    chunkHashes.Clear();
                    restartedFromZeroOnFallback = true;
                }

                long? declaredLength = response.Metadata.ContentLength;
                (long written, long finalOffset) = await StreamResponseToStagingAsync(
                    response.Body,
                    stagingPath,
                    startOffset: 0,
                    truncateExisting: true,
                    request,
                    responseStrongETag,
                    declaredLength,
                    chunkHashes,
                    ct).ConfigureAwait(false);

                bytesWrittenThisCall += written;
                totalFileLength = finalOffset;
                finalETag = responseETag;

                if (declaredLength.HasValue && totalFileLength != declaredLength.Value)
                {
                    throw new IOException(
                        $"Truncated response body for '{request.AssetKey}': expected {declaredLength.Value} bytes, got {totalFileLength}.");
                }

                break;
            }

            if (finalStatusCode == (int)HttpStatusCode.PartialContent)
            {
                if (currentResumeOffset <= 0)
                {
                    throw new IOException($"Unexpected HTTP 206 Partial Content without Range request for '{request.AssetKey}'.");
                }

                string? contentRangeRaw = TryGetHeader(response.Metadata.Headers, "Content-Range");
                if (!TryValidatePartialResponse(
                        contentRangeRaw,
                        currentResumeOffset,
                        expectedTotalLength,
                        expectedStrongETag,
                        responseETag,
                        out long? rangeTotalLength))
                {
                    // R09: Content-Range mismatch or ETag version changed — NEVER splice mixed versions!
                    TryDeleteFile(stagingPath);
                    await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);
                    resumeFromOffset = 0;
                    expectedStrongETag = null;
                    expectedTotalLength = null;
                    chunkHashes.Clear();
                    restartedFromZeroOnFallback = true;
                    continue;
                }

                resumedFromCheckpoint = true;
                long? effectiveTotalLength = rangeTotalLength ?? expectedTotalLength;

                (long written, long finalOffset) = await StreamResponseToStagingAsync(
                    response.Body,
                    stagingPath,
                    startOffset: currentResumeOffset,
                    truncateExisting: false,
                    request,
                    responseStrongETag ?? expectedStrongETag,
                    effectiveTotalLength,
                    chunkHashes,
                    ct).ConfigureAwait(false);

                bytesWrittenThisCall += written;
                totalFileLength = finalOffset;
                finalETag = responseETag ?? expectedStrongETag;

                if (effectiveTotalLength.HasValue && totalFileLength != effectiveTotalLength.Value)
                {
                    throw new IOException(
                        $"Resumed download incomplete for '{request.AssetKey}': expected total {effectiveTotalLength.Value} bytes, got {totalFileLength}.");
                }

                break;
            }

            throw new HttpRequestException(
                $"Asset download failed with HTTP {finalStatusCode} for '{request.AssetKey}'.",
                inner: null,
                (HttpStatusCode)finalStatusCode);
        }

        // Compute authoritative full-file SHA-256 directly from the flushed staging file.
        AssetId actualDigest = await ComputeFileSha256Async(stagingPath, ct).ConfigureAwait(false);
        if (request.ExpectedDigest.HasValue && actualDigest != request.ExpectedDigest.Value)
        {
            TryDeleteFile(stagingPath);
            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);
            throw new InvalidDataException(
                $"Asset SHA-256 verification failed for '{request.AssetKey}': expected {request.ExpectedDigest.Value}, got {actualDigest}.");
        }

        string bucket = request.Bucket ?? _options.DefaultBucket;
        string casKey = useTenantPrefixCasLayout
            ? FormatTenantCasObjectKey(request.TenantId, actualDigest)
            : FormatCasObjectKey(request.TenantId, actualDigest);

        // Tenant-scoped CAS check + staging-before-DB-commit (§11.2 & §12.5.2).
        AssetObjectRecord? existingCas = await _catalogStore
            .FindObjectByDigestAsync(request.TenantId, actualDigest, ct)
            .ConfigureAwait(false);

        bool deduplicatedByCas = false;
        ObjectMetadata? headMeta = null;
        if (existingCas is not null &&
            string.Equals(existingCas.Bucket, bucket, StringComparison.Ordinal) &&
            string.Equals(existingCas.ObjectKey, casKey, StringComparison.Ordinal))
        {
            headMeta = await _objectStore.HeadAsync(bucket, casKey, ct).ConfigureAwait(false);
            if (headMeta is not null && headMeta.LengthBytes == totalFileLength)
            {
                deduplicatedByCas = true;
            }
        }

        if (!deduplicatedByCas)
        {
            await using FileStream uploadStream = new(
                stagingPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                _options.StreamChunkSizeBytes,
                FileOptions.Asynchronous);

            headMeta = await _objectStore.PutAsync(
                bucket,
                casKey,
                uploadStream,
                contentType,
                expectedDigest: actualDigest,
                ct).ConfigureAwait(false);
        }

        TryDeleteFile(stagingPath);
        await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false);

        return new StagedTransferResult(
            actualDigest,
            bucket,
            casKey,
            totalFileLength,
            contentType,
            finalETag,
            headMeta?.VersionId,
            deduplicatedByCas,
            resumedFromCheckpoint,
            restartedFromZeroOnFallback,
            finalStatusCode,
            bytesWrittenThisCall);
    }

    private sealed record StagedTransferResult(
        AssetId Digest,
        string Bucket,
        string ObjectKey,
        long TotalFileLength,
        string? ContentType,
        string? FinalETag,
        string? ObjectVersionId,
        bool DeduplicatedByCas,
        bool ResumedFromCheckpoint,
        bool RestartedFromZeroOnFallback,
        int FinalStatusCode,
        long BytesWrittenThisCall);

    private ValueTask<TransportResponse> ExecuteAssetRequestAsync(
        RequestExecutionContext execCtx,
        RequestSpec baseRequest,
        long resumeFromOffset,
        string? strongETag,
        CancellationToken ct)
    {
        return _requestExecutor.ExecuteAsync(
            execCtx,
            baseRequest.Target,
            builder =>
            {
                builder.WithMethod(baseRequest.Method)
                    .WithUri(baseRequest.RequestUri.OriginalString)
                    .WithBody(baseRequest.Body)
                    .WithResponseMode(ResponseMode.Stream)
                    .WithIdempotency(baseRequest.Idempotency)
                    .WithTimeout(baseRequest.Timeout)
                    .WithRetryPolicy(baseRequest.RetryPolicy)
                    .WithDedupPolicy(baseRequest.DedupPolicy)
                    .WithSessionAffinity(baseRequest.SessionAffinityKey);

                foreach ((string name, IReadOnlyList<string> values) in baseRequest.Headers)
                {
                    if (name.Equals("Range", StringComparison.OrdinalIgnoreCase) ||
                        name.Equals("If-Range", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (values.Count > 0)
                    {
                        builder.WithHeader(name, values[0]);
                    }
                }

                if (resumeFromOffset > 0)
                {
                    builder.WithHeader("Range", $"bytes={resumeFromOffset}-");
                    if (!string.IsNullOrWhiteSpace(strongETag))
                    {
                        builder.WithHeader("If-Range", strongETag);
                    }
                }
            },
            ct);
    }

    private async ValueTask<(long WrittenBytes, long FinalOffset)> StreamResponseToStagingAsync(
        ResponseBody body,
        string stagingPath,
        long startOffset,
        bool truncateExisting,
        AssetDownloadRequest request,
        string? strongETag,
        long? totalLength,
        List<string> chunkHashes,
        CancellationToken ct)
    {
        await using Stream stream = body.Kind switch
        {
            ResponseBodyKind.Streaming => body.OpenStream(),
            ResponseBodyKind.Buffered => new MemoryStream(body.ConsumeBuffered().ToArray(), writable: false),
            ResponseBodyKind.Empty => Stream.Null,
            _ => throw new InvalidOperationException($"Unsupported ResponseBodyKind {body.Kind} for asset download."),
        };

        FileMode mode = truncateExisting ? FileMode.Create : FileMode.OpenOrCreate;
        using SafeFileHandle handle = File.OpenHandle(
            stagingPath,
            mode,
            FileAccess.ReadWrite,
            FileShare.None,
            FileOptions.Asynchronous | FileOptions.RandomAccess);

        if (truncateExisting)
        {
            RandomAccess.SetLength(handle, 0);
        }

        byte[] buffer = ArrayPool<byte>.Shared.Rent(_options.StreamChunkSizeBytes);
        long currentOffset = startOffset;
        long bytesWritten = 0;
        long bytesSinceFlush = 0;

        try
        {
            while (true)
            {
                int read = await stream.ReadAsync(buffer.AsMemory(0, _options.StreamChunkSizeBytes), ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                if (currentOffset + read > _options.MaxAssetBytes)
                {
                    throw new IOException($"Asset download exceeded MaxAssetBytes ceiling {_options.MaxAssetBytes}.");
                }

                ReadOnlyMemory<byte> slice = buffer.AsMemory(0, read);
                await RandomAccess.WriteAsync(handle, slice, currentOffset, ct).ConfigureAwait(false);
                currentOffset += read;
                bytesWritten += read;
                bytesSinceFlush += read;

                if (bytesSinceFlush >= _options.CheckpointFlushIntervalBytes)
                {
                    // R09: MUST flush bytes to disk BEFORE recording durable checkpoint!
                    RandomAccess.FlushToDisk(handle);
                    chunkHashes.Add(Convert.ToHexStringLower(SHA256.HashData(slice.Span)));
                    await PersistCheckpointAsync(
                        request,
                        strongETag,
                        totalLength,
                        currentOffset,
                        chunkHashes,
                        ct).ConfigureAwait(false);
                    bytesSinceFlush = 0;
                }
            }

            if (bytesSinceFlush > 0 || currentOffset == 0)
            {
                RandomAccess.FlushToDisk(handle);
                await PersistCheckpointAsync(
                    request,
                    strongETag,
                    totalLength,
                    currentOffset,
                    chunkHashes,
                    ct).ConfigureAwait(false);
            }

            return (bytesWritten, currentOffset);
        }
        catch
        {
            // Flush any already-written contiguous bytes cleanly before recording checkpoint so recovery never exceeds disk.
            if (bytesSinceFlush > 0 && request.AllowRangeResume)
            {
                try
                {
                    RandomAccess.FlushToDisk(handle);
                    await PersistCheckpointAsync(
                        request,
                        strongETag,
                        totalLength,
                        currentOffset,
                        chunkHashes,
                        CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                }
            }

            throw;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private ValueTask PersistCheckpointAsync(
        AssetDownloadRequest request,
        string? strongETag,
        long? totalLength,
        long flushedBytes,
        List<string> chunkHashes,
        CancellationToken ct)
    {
        if (!request.AllowRangeResume)
        {
            return ValueTask.CompletedTask;
        }

        AssetDownloadCheckpoint checkpoint = new(
            request.AssetKey,
            request.TenantId,
            request.Request.RequestUri,
            request.Request.Target.AuthorizationScope,
            strongETag,
            totalLength,
            flushedBytes,
            chunkHashes.ToArray(),
            _options.TimeProvider.GetUtcNow());

        return _catalogStore.SaveCheckpointAsync(checkpoint, ct);
    }

    internal static bool TryValidatePartialResponse(
        string? contentRangeHeader,
        long expectedStartOffset,
        long? expectedTotalLength,
        string? expectedStrongETag,
        string? responseETag,
        out long? parsedTotalLength)
    {
        parsedTotalLength = null;

        if (!string.IsNullOrWhiteSpace(expectedStrongETag))
        {
            if (string.IsNullOrWhiteSpace(responseETag) ||
                !IsStrongETag(responseETag) ||
                !string.Equals(expectedStrongETag, responseETag, StringComparison.Ordinal))
            {
                return false;
            }
        }

        if (string.IsNullOrWhiteSpace(contentRangeHeader) ||
            !ContentRangeHeaderValue.TryParse(contentRangeHeader, out ContentRangeHeaderValue? range) ||
            !string.Equals(range.Unit, "bytes", StringComparison.OrdinalIgnoreCase) ||
            !range.From.HasValue ||
            range.From.Value != expectedStartOffset)
        {
            return false;
        }

        if (expectedTotalLength.HasValue && range.Length.HasValue && range.Length.Value != expectedTotalLength.Value)
        {
            return false;
        }

        parsedTotalLength = range.Length;
        return true;
    }

    private static bool IsStrongETag(string? etag) =>
        !string.IsNullOrWhiteSpace(etag) &&
        !etag.TrimStart().StartsWith("W/", StringComparison.OrdinalIgnoreCase);

    private static string? TryGetHeader(IReadOnlyDictionary<string, IReadOnlyList<string>> headers, string name) =>
        headers.TryGetValue(name, out IReadOnlyList<string>? values) && values.Count > 0
            ? values[0]
            : null;

    private string GetStagingFilePath(TenantId tenantId, string assetKey)
    {
        string tenantHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(tenantId.Value)))[..16];
        string keyHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(assetKey)));
        return Path.Combine(_options.StagingDirectory, tenantHash, $"{keyHash}.part");
    }

    private static async ValueTask<AssetId> ComputeFileSha256Async(string path, CancellationToken ct)
    {
        await using FileStream fs = new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024, FileOptions.Asynchronous);
        byte[] hash = await SHA256.HashDataAsync(fs, ct).ConfigureAwait(false);
        return AssetId.FromHashBytes(hash);
    }

    private static void TryDeleteFile(string path)
    {
        try
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
        catch
        {
        }
    }
}
