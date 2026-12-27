using System.Buffers;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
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
/// Uses bounded pooled chunks, durable <see cref="RandomAccess.FlushToDisk"/> range checkpoints with monotonic CAS versioning
/// and verified interval SHA-256 digests, strict <c>206</c>/<c>Content-Range</c>/strong-<c>ETag</c>/non-compressed validation
/// with clean <c>200</c>/version-change fallback, hop-by-hop SSRF-validated redirects, non-resurrecting <c>304 Not Modified</c>
/// handling, staged HTTP permit release before hashing/upload/DB commit, and staging-before-DB-commit CAS deduplication.
/// </summary>
public sealed class AssetEngine
{
    private static readonly HashSet<string> SensitiveRedirectHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        "Authorization",
        "Cookie",
        "Proxy-Authorization",
        "Host",
    };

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

        if (_options.MaxRedirects < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxRedirects cannot be negative.");
        }

        Directory.CreateDirectory(_options.StagingDirectory);
    }

    /// <summary>
    /// Gets the canonical tenant-scoped CAS object key (<c>tenants/{escapedTenantId}/cas/sha256/{sha256}</c>).
    /// </summary>
    public static string FormatCasObjectKey(TenantId tenantId, AssetId digest) =>
        FormatTenantCasObjectKey(tenantId, digest);

    /// <summary>
    /// Gets the tenant-isolated runtime CAS object key (<c>tenants/{escapedTenantId}/cas/sha256/{sha256}</c>).
    /// </summary>
    public static string FormatTenantCasObjectKey(TenantId tenantId, AssetId digest) =>
        $"tenants/{ObjectStoreKeyUtility.EscapeTenantSegment(tenantId.Value)}/cas/sha256/{digest.Value}";

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="etag"/> is a valid RFC 9110 strong ETag:
    /// enclosed in double quotes (<c>"..."</c>) and NOT prefixed with the weak indicator <c>W/</c>.
    /// </summary>
    public static bool IsStrongETag(string? etag)
    {
        if (string.IsNullOrWhiteSpace(etag))
        {
            return false;
        }

        string trimmed = etag.Trim();
        if (trimmed.StartsWith("W/", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return trimmed.Length >= 2 && trimmed[0] == '"' && trimmed[^1] == '"';
    }

    /// <summary>
    /// Strictly parses an RFC 9110 <c>Content-Range: bytes &lt;start&gt;-&lt;end&gt;/&lt;total&gt;</c> header,
    /// rejecting unknown total length (<c>*</c>) and malformed intervals.
    /// </summary>
    public static bool TryParseContentRange(
        string? headerValue,
        out long start,
        out long end,
        out long total)
    {
        start = 0;
        end = 0;
        total = 0;

        if (string.IsNullOrWhiteSpace(headerValue))
        {
            return false;
        }

        string trimmed = headerValue.Trim();
        if (!trimmed.StartsWith("bytes ", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        string rest = trimmed["bytes ".Length..].Trim();
        int slash = rest.IndexOf('/');
        if (slash <= 0 || slash == rest.Length - 1)
        {
            return false;
        }

        string rangePart = rest[..slash].Trim();
        string totalPart = rest[(slash + 1)..].Trim();
        if (string.Equals(totalPart, "*", StringComparison.Ordinal) ||
            string.Equals(rangePart, "*", StringComparison.Ordinal))
        {
            return false;
        }

        int dash = rangePart.IndexOf('-');
        if (dash <= 0 || dash == rangePart.Length - 1)
        {
            return false;
        }

        if (!long.TryParse(rangePart[..dash].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out start) ||
            !long.TryParse(rangePart[(dash + 1)..].Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out end) ||
            !long.TryParse(totalPart, NumberStyles.None, CultureInfo.InvariantCulture, out total))
        {
            return false;
        }

        return start >= 0 && end >= start && total > 0 && end < total;
    }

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
            forceUnconditional: false,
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
            ETag: staged.FinalETag)
        {
            ReusedFromNotModified = staged.ReusedFromNotModified,
        };
    }

    /// <summary>
    /// Downloads, verifies, stages, deduplicates via tenant-scoped CAS, and atomically commits an asset reference.
    /// </summary>
    public async ValueTask<AssetDownloadResult> DownloadAndCommitAsync(
        AssetDownloadRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        bool forceUnconditional = false;
        for (int attempt = 0; attempt < 2; attempt++)
        {
            StagedTransferResult staged = await DownloadAndStageCoreAsync(
                request,
                forceUnconditional: forceUnconditional,
                ct).ConfigureAwait(false);

            AssetCommitRequest commitReq = new(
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
                request.TaskId);

            AssetObjectRecord committedObject;
            if (staged.ReusedFromNotModified)
            {
                // NEVER resurrect a GC-deleted CAS object on HTTP 304 Not Modified!
                AssetObjectRecord? existing = await _catalogStore
                    .TryAddReferenceToExistingObjectAsync(commitReq, ct)
                    .ConfigureAwait(false);
                if (existing is null)
                {
                    if (attempt == 0)
                    {
                        forceUnconditional = true;
                        continue;
                    }

                    throw new IOException(
                        $"Asset '{request.AssetKey}' received HTTP 304 Not Modified after concurrent CAS garbage collection.");
                }

                committedObject = existing;
            }
            else
            {
                committedObject = await _catalogStore
                    .CommitObjectAndReferenceAsync(commitReq, ct)
                    .ConfigureAwait(false);
            }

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

        throw new IOException($"Asset download failed after unconditional retry for '{request.AssetKey}'.");
    }

    private async ValueTask<StagedTransferResult> DownloadAndStageCoreAsync(
        AssetDownloadRequest request,
        bool forceUnconditional,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        await ValidateAssetUriSsrfAsync(
            request.Request.RequestUri,
            request.Request.Target.AllowedOrigin,
            ct).ConfigureAwait(false);

        ResourceScopeKey transferScope = new(ResourceScopeKind.Tenant, request.TenantId.Value);
        await using IResourcePermit stagePermit = await _resourceGovernor
            .AcquireStagePermitAsync(ResourceStageKind.FileTransfer, transferScope, _options.StreamChunkSizeBytes, ct)
            .ConfigureAwait(false);
        using IDisposable? activeDownload = _downloadTracker?.BeginDownload(request.TenantId, request.RunId, request.SpiderId);

        (string tenantStagingDir, string keyHash, string stagingPath) = AllocateUniqueStagingFilePath(request.TenantId, request.AssetKey);
        Directory.CreateDirectory(tenantStagingDir);

        string? resumedSourcePath = null;
        bool persistedCheckpointInThisAttempt = false;
        bool completedSuccessfully = false;

        try
        {
            AssetDownloadCheckpoint? checkpoint = request.AllowRangeResume
                ? await _catalogStore.GetCheckpointAsync(request.TenantId, request.AssetKey, ct).ConfigureAwait(false)
                : null;

            long resumeFromOffset = 0;
            long checkpointVersion = checkpoint?.Version ?? 0;
            bool hasOwnedCheckpoint = checkpoint is not null;
            string? expectedStrongETag = null;
            long? expectedTotalLength = null;
            List<string> chunkHashes = [];
            bool restartedFromZeroOnFallback = false;

            if (checkpoint is not null)
            {
                if (checkpoint.FlushedBytes > 0 &&
                    string.Equals(checkpoint.AuthorizationScope, request.Request.Target.AuthorizationScope, StringComparison.Ordinal) &&
                    IsStrongETag(checkpoint.StrongETag))
                {
                    (bool restored, string? matchedSourcePath, string? tamperedLegacyPath) = await TryRestoreVerifiedCheckpointPrefixAsync(
                        tenantStagingDir,
                        keyHash,
                        stagingPath,
                        checkpoint,
                        ct).ConfigureAwait(false);

                    if (restored)
                    {
                        resumedSourcePath = matchedSourcePath;
                        resumeFromOffset = checkpoint.FlushedBytes;
                        expectedStrongETag = checkpoint.StrongETag!.Trim();
                        expectedTotalLength = checkpoint.TotalLength;
                        chunkHashes.AddRange(checkpoint.PartialChunkHashes);
                    }
                    else
                    {
                        TryDeleteFile(stagingPath);
                        if (tamperedLegacyPath is not null)
                        {
                            TryDeleteFile(tamperedLegacyPath);
                        }

                        await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                        checkpointVersion = 0;
                        hasOwnedCheckpoint = false;
                        restartedFromZeroOnFallback = true;
                    }
                }
                else
                {
                    await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                    checkpointVersion = 0;
                    hasOwnedCheckpoint = false;
                }
            }

            bool resumedFromCheckpoint = false;
            bool stripConditionalHeaders = forceUnconditional;
            long bytesWrittenThisCall = 0;
            string? finalETag = null;
            string? contentType = null;
            int finalStatusCode = 0;
            long totalFileLength = 0;
            string bucket = request.Bucket ?? _options.DefaultBucket;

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

            const int maxOuterPasses = 4;
            bool completedBodyTransfer = false;

            for (int pass = 0; pass < maxOuterPasses && !completedBodyTransfer; pass++)
            {
                long currentResumeOffset = resumeFromOffset;
                string? currentETag = expectedStrongETag;
                Uri currentUri = request.Request.RequestUri;
                string currentMethod = request.Request.Method;
                RequestTarget currentTarget = request.Request.Target;
                IReadOnlyDictionary<string, IReadOnlyList<string>> currentHeaders = request.Request.Headers;
                int redirectCount = 0;

                while (true)
                {
                    await ValidateAssetUriSsrfAsync(
                        currentUri,
                        request.Request.Target.AllowedOrigin,
                        ct).ConfigureAwait(false);

                    TransportResponse response = await ExecuteAssetRequestAsync(
                        execCtx,
                        request.Request,
                        currentTarget,
                        currentMethod,
                        currentUri,
                        currentHeaders,
                        currentResumeOffset,
                        currentETag,
                        stripConditionalHeaders,
                        ct).ConfigureAwait(false);

                    bool responseDisposed = false;
                    async ValueTask DisposeResponseOnceAsync()
                    {
                        if (!responseDisposed)
                        {
                            responseDisposed = true;
                            await response.DisposeAsync().ConfigureAwait(false);
                        }
                    }

                    try
                    {
                        finalStatusCode = response.Metadata.StatusCode;
                        contentType = response.Metadata.ContentType;
                        string? responseETag = TryGetHeader(response.Metadata.Headers, "ETag");
                        string? responseStrongETag = IsStrongETag(responseETag) ? responseETag!.Trim() : null;
                        bool isCompressed = HasNonIdentityContentEncoding(response.Metadata.Headers);

                        // 0. Hop-by-hop SSRF-validated redirect handling (301/302/303/307/308).
                        if (finalStatusCode is 301 or 302 or 303 or 307 or 308 &&
                            TryGetLocationHeaderValues(response.Metadata.Headers, out List<string> locations) &&
                            locations.Count > 0)
                        {
                            await DisposeResponseOnceAsync().ConfigureAwait(false);

                            if (locations.Count > 1)
                            {
                                throw new UnauthorizedAccessException(
                                    $"Asset download blocked: ambiguous multiple Location headers returned for '{request.AssetKey}'.");
                            }

                            if (redirectCount >= _options.MaxRedirects)
                            {
                                throw new HttpRequestException(
                                    $"Asset download exceeded maximum redirect hops ({_options.MaxRedirects}) for '{request.AssetKey}'.",
                                    inner: null,
                                    (HttpStatusCode)finalStatusCode);
                            }

                            Uri nextUri = ResolveRedirectUri(currentUri, locations[0]);
                            await ValidateAssetUriSsrfAsync(
                                nextUri,
                                request.Request.Target.AllowedOrigin,
                                ct).ConfigureAwait(false);

                            currentHeaders = StripSensitiveRedirectHeaders(currentHeaders);
                            if (finalStatusCode == 303 ||
                                ((finalStatusCode is 301 or 302) && string.Equals(currentMethod, "POST", StringComparison.OrdinalIgnoreCase)))
                            {
                                currentMethod = "GET";
                            }

                            Uri nextOrigin = new(nextUri.GetLeftPart(UriPartial.Authority), UriKind.Absolute);
                            currentTarget = new RequestTarget(
                                currentTarget.SourceId,
                                nextOrigin,
                                currentTarget.AuthorizationScope,
                                currentTarget.SessionId,
                                currentTarget.TransportId);
                            currentUri = nextUri;
                            redirectCount++;
                            continue;
                        }

                        // 1. Handle HTTP 304 Not Modified WITHOUT resurrecting GC-deleted CAS objects!
                        if (finalStatusCode == (int)HttpStatusCode.NotModified)
                        {
                            await DisposeResponseOnceAsync().ConfigureAwait(false);

                            if (request.ExpectedDigest is AssetId cachedDigest)
                            {
                                AssetObjectRecord? existingCas = await _catalogStore
                                    .FindObjectByDigestAsync(request.TenantId, cachedDigest, ct)
                                    .ConfigureAwait(false);

                                if (existingCas is not null &&
                                    string.Equals(existingCas.StoreId, _options.StoreId, StringComparison.Ordinal))
                                {
                                    ObjectMetadata? headCheck = await _objectStore
                                        .HeadAsync(existingCas.Bucket, existingCas.ObjectKey, ct)
                                        .ConfigureAwait(false);

                                    if (headCheck is not null && headCheck.LengthBytes == existingCas.LengthBytes)
                                    {
                                        completedSuccessfully = true;
                                        TryDeleteFile(stagingPath);
                                        if (resumedSourcePath is not null)
                                        {
                                            TryDeleteFile(resumedSourcePath);
                                        }

                                        if (hasOwnedCheckpoint)
                                        {
                                            await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                                            hasOwnedCheckpoint = false;
                                        }

                                        return new StagedTransferResult(
                                            existingCas.Digest,
                                            existingCas.Bucket,
                                            existingCas.ObjectKey,
                                            existingCas.LengthBytes,
                                            existingCas.ContentType ?? contentType,
                                            responseETag ?? expectedStrongETag,
                                            headCheck.VersionId,
                                            DeduplicatedByCas: true,
                                            ResumedFromCheckpoint: false,
                                            RestartedFromZeroOnFallback: restartedFromZeroOnFallback,
                                            FinalStatusCode: finalStatusCode,
                                            BytesWrittenThisCall: 0,
                                            ReusedFromNotModified: true);
                                    }
                                }
                            }

                            // Cached CAS object was GC-deleted or not resolvable -> strip conditional headers & retry unconditionally!
                            stripConditionalHeaders = true;
                            resumeFromOffset = 0;
                            expectedStrongETag = null;
                            expectedTotalLength = null;
                            chunkHashes.Clear();
                            break;
                        }

                        // 2. Handle HTTP 416 Range Not Satisfiable -> discard stale checkpoint & restart cleanly from offset 0.
                        if (finalStatusCode == (int)HttpStatusCode.RequestedRangeNotSatisfiable)
                        {
                            await DisposeResponseOnceAsync().ConfigureAwait(false);

                            if (currentResumeOffset > 0)
                            {
                                TryDeleteFile(stagingPath);
                                if (resumedSourcePath is not null)
                                {
                                    TryDeleteFile(resumedSourcePath);
                                    resumedSourcePath = null;
                                }

                                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                                persistedCheckpointInThisAttempt = false;
                                resumeFromOffset = 0;
                                checkpointVersion = 0;
                                hasOwnedCheckpoint = false;
                                expectedStrongETag = null;
                                expectedTotalLength = null;
                                chunkHashes.Clear();
                                restartedFromZeroOnFallback = true;
                                break;
                            }

                            throw new HttpRequestException(
                                $"Asset request returned HTTP 416 Range Not Satisfiable at offset 0 for '{request.AssetKey}'.",
                                inner: null,
                                HttpStatusCode.RequestedRangeNotSatisfiable);
                        }

                        // 3. Handle HTTP 200 OK
                        if (finalStatusCode == (int)HttpStatusCode.OK)
                        {
                            if (currentResumeOffset > 0)
                            {
                                // R09: Server ignored Range and returned 200 OK — NEVER append to existing partial file!
                                TryDeleteFile(stagingPath);
                                if (resumedSourcePath is not null)
                                {
                                    TryDeleteFile(resumedSourcePath);
                                    resumedSourcePath = null;
                                }

                                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                                persistedCheckpointInThisAttempt = false;
                                resumeFromOffset = 0;
                                checkpointVersion = 0;
                                hasOwnedCheckpoint = false;
                                expectedStrongETag = null;
                                expectedTotalLength = null;
                                chunkHashes.Clear();
                                restartedFromZeroOnFallback = true;
                            }

                            long? declaredLength = isCompressed ? null : response.Metadata.ContentLength;
                            string? persistStrongETag = isCompressed ? null : responseStrongETag;
                            bool allowCheckpointing = request.AllowRangeResume && !isCompressed;

                            (long written, long finalOffset, long nextVersion) = await StreamResponseToStagingAsync(
                                response.Body,
                                stagingPath,
                                startOffset: 0,
                                truncateExisting: true,
                                request,
                                persistStrongETag,
                                declaredLength,
                                chunkHashes,
                                checkpointVersion,
                                allowCheckpointing,
                                () =>
                                {
                                    persistedCheckpointInThisAttempt = true;
                                    hasOwnedCheckpoint = true;
                                },
                                ct).ConfigureAwait(false);

                            checkpointVersion = nextVersion;
                            bytesWrittenThisCall += written;
                            totalFileLength = finalOffset;
                            finalETag = isCompressed ? null : responseETag;

                            // Release HTTP response, socket, and HTTP permit IMMEDIATELY after reading body —
                            // BEFORE SHA-256 verification, IObjectStore upload, and DB catalog commit!
                            await DisposeResponseOnceAsync().ConfigureAwait(false);

                            if (declaredLength.HasValue && totalFileLength != declaredLength.Value)
                            {
                                throw new IOException(
                                    $"Truncated response body for '{request.AssetKey}': expected {declaredLength.Value} bytes, got {totalFileLength}.");
                            }

                            completedBodyTransfer = true;
                            break;
                        }

                        // 4. Handle HTTP 206 Partial Content
                        if (finalStatusCode == (int)HttpStatusCode.PartialContent)
                        {
                            if (currentResumeOffset <= 0)
                            {
                                await DisposeResponseOnceAsync().ConfigureAwait(false);
                                throw new IOException($"Unexpected HTTP 206 Partial Content without Range request for '{request.AssetKey}'.");
                            }

                            string? contentRangeRaw = TryGetHeader(response.Metadata.Headers, "Content-Range");
                            if (isCompressed ||
                                !TryValidatePartialResponse(
                                    contentRangeRaw,
                                    currentResumeOffset,
                                    expectedTotalLength,
                                    expectedStrongETag,
                                    responseETag,
                                    response.Metadata.ContentLength,
                                    out long? rangeTotalLength))
                            {
                                // R09: Compressed 206, Content-Range mismatch, '*' unknown length, or ETag rotation — NEVER splice!
                                await DisposeResponseOnceAsync().ConfigureAwait(false);
                                TryDeleteFile(stagingPath);
                                if (resumedSourcePath is not null)
                                {
                                    TryDeleteFile(resumedSourcePath);
                                    resumedSourcePath = null;
                                }

                                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                                persistedCheckpointInThisAttempt = false;
                                resumeFromOffset = 0;
                                checkpointVersion = 0;
                                hasOwnedCheckpoint = false;
                                expectedStrongETag = null;
                                expectedTotalLength = null;
                                chunkHashes.Clear();
                                restartedFromZeroOnFallback = true;
                                break;
                            }

                            resumedFromCheckpoint = true;
                            long? effectiveTotalLength = rangeTotalLength ?? expectedTotalLength;

                            (long written, long finalOffset, long nextVersion) = await StreamResponseToStagingAsync(
                                response.Body,
                                stagingPath,
                                startOffset: currentResumeOffset,
                                truncateExisting: false,
                                request,
                                responseStrongETag ?? expectedStrongETag,
                                effectiveTotalLength,
                                chunkHashes,
                                checkpointVersion,
                                allowCheckpointing: request.AllowRangeResume,
                                () =>
                                {
                                    persistedCheckpointInThisAttempt = true;
                                    hasOwnedCheckpoint = true;
                                },
                                ct).ConfigureAwait(false);

                            checkpointVersion = nextVersion;
                            bytesWrittenThisCall += written;
                            totalFileLength = finalOffset;
                            finalETag = responseETag ?? expectedStrongETag;

                            // Release HTTP response, socket, and HTTP permit BEFORE hashing/upload/DB commit!
                            await DisposeResponseOnceAsync().ConfigureAwait(false);

                            if (effectiveTotalLength.HasValue && totalFileLength != effectiveTotalLength.Value)
                            {
                                throw new IOException(
                                    $"Resumed download incomplete for '{request.AssetKey}': expected total {effectiveTotalLength.Value} bytes, got {totalFileLength}.");
                            }

                            completedBodyTransfer = true;
                            break;
                        }

                        await DisposeResponseOnceAsync().ConfigureAwait(false);
                        throw new HttpRequestException(
                            $"Asset download failed with HTTP {finalStatusCode} for '{request.AssetKey}'.",
                            inner: null,
                            (HttpStatusCode)finalStatusCode);
                    }
                    finally
                    {
                        await DisposeResponseOnceAsync().ConfigureAwait(false);
                    }
                }
            }

            if (!completedBodyTransfer)
            {
                throw new IOException($"Asset download exceeded maximum restart attempts for '{request.AssetKey}'.");
            }

            // Compute authoritative full-file SHA-256 directly from the flushed staging file (HTTP permit is already released!).
            AssetId actualDigest = await ComputeFileSha256Async(stagingPath, ct).ConfigureAwait(false);
            if (request.ExpectedDigest.HasValue && actualDigest != request.ExpectedDigest.Value)
            {
                persistedCheckpointInThisAttempt = false;
                TryDeleteFile(stagingPath);
                if (resumedSourcePath is not null)
                {
                    TryDeleteFile(resumedSourcePath);
                    resumedSourcePath = null;
                }

                if (hasOwnedCheckpoint)
                {
                    await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                    hasOwnedCheckpoint = false;
                }
                throw new InvalidDataException(
                    $"Asset SHA-256 verification failed for '{request.AssetKey}': expected {request.ExpectedDigest.Value}, got {actualDigest}.");
            }

            string casKey = FormatTenantCasObjectKey(request.TenantId, actualDigest);

            // Tenant-scoped CAS check + staging-before-DB-commit (§11.2 & §12.5.2).
            AssetObjectRecord? existingCasObj = await _catalogStore
                .FindObjectByDigestAsync(request.TenantId, actualDigest, ct)
                .ConfigureAwait(false);

            bool deduplicatedByCas = false;
            ObjectMetadata? headMeta = null;
            if (existingCasObj is not null &&
                string.Equals(existingCasObj.Bucket, bucket, StringComparison.Ordinal) &&
                string.Equals(existingCasObj.ObjectKey, casKey, StringComparison.Ordinal))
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

            completedSuccessfully = true;
            TryDeleteFile(stagingPath);
            if (resumedSourcePath is not null)
            {
                TryDeleteFile(resumedSourcePath);
            }

            if (hasOwnedCheckpoint)
            {
                await _catalogStore.DeleteCheckpointAsync(request.TenantId, request.AssetKey, checkpointVersion, ct).ConfigureAwait(false);
                hasOwnedCheckpoint = false;
            }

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
                bytesWrittenThisCall,
                ReusedFromNotModified: false);
        }
        finally
        {
            if (completedSuccessfully || !persistedCheckpointInThisAttempt)
            {
                TryDeleteFile(stagingPath);
            }
        }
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
        long BytesWrittenThisCall,
        bool ReusedFromNotModified);

    private ValueTask<TransportResponse> ExecuteAssetRequestAsync(
        RequestExecutionContext execCtx,
        RequestSpec baseRequest,
        RequestTarget hopTarget,
        string method,
        Uri targetUri,
        IReadOnlyDictionary<string, IReadOnlyList<string>> sourceHeaders,
        long resumeFromOffset,
        string? strongETag,
        bool stripConditionalHeaders,
        CancellationToken ct)
    {
        Dictionary<string, IReadOnlyList<string>> headers = new(StringComparer.OrdinalIgnoreCase);
        foreach ((string name, IReadOnlyList<string> values) in sourceHeaders)
        {
            if (name.Equals("Range", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("If-Range", StringComparison.OrdinalIgnoreCase) ||
                name.Equals("Accept-Encoding", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (stripConditionalHeaders &&
                (name.Equals("If-None-Match", StringComparison.OrdinalIgnoreCase) ||
                 name.Equals("If-Modified-Since", StringComparison.OrdinalIgnoreCase)))
            {
                continue;
            }

            if (values.Count > 0)
            {
                headers[name] = values.ToArray();
            }
        }

        // Always request uncompressed identity bytes for deterministic asset hashing and exact Range offsets.
        headers["Accept-Encoding"] = ["identity"];

        if (resumeFromOffset > 0)
        {
            headers["Range"] = [string.Create(CultureInfo.InvariantCulture, $"bytes={resumeFromOffset}-")];
            if (!string.IsNullOrWhiteSpace(strongETag))
            {
                headers["If-Range"] = [strongETag];
            }
        }

        RequestSpec hopSpec = new(
            method,
            targetUri,
            hopTarget,
            headers,
            string.Equals(method, baseRequest.Method, StringComparison.OrdinalIgnoreCase)
                ? baseRequest.Body
                : RequestBodySpec.Empty,
            ResponseMode.Stream,
            baseRequest.Idempotency,
            baseRequest.Timeout,
            baseRequest.RetryPolicy,
            baseRequest.DedupPolicy,
            baseRequest.HandlerId,
            baseRequest.SessionAffinityKey,
            baseRequest.Priority,
            baseRequest.DueAtUtc,
            baseRequest.DeadlineUtc);

        return _requestExecutor.ExecuteAsync(execCtx, hopSpec, ct);
    }

    private async ValueTask<(long WrittenBytes, long FinalOffset, long CheckpointVersion)> StreamResponseToStagingAsync(
        ResponseBody body,
        string stagingPath,
        long startOffset,
        bool truncateExisting,
        AssetDownloadRequest request,
        string? strongETag,
        long? totalLength,
        List<string> chunkHashes,
        long checkpointVersion,
        bool allowCheckpointing,
        Action onCheckpointPersisted,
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
        using IncrementalHash intervalHasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        long currentOffset = startOffset;
        long intervalStartOffset = startOffset;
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
                intervalHasher.AppendData(slice.Span);
                currentOffset += read;
                bytesWritten += read;
                bytesSinceFlush += read;

                if (bytesSinceFlush >= _options.CheckpointFlushIntervalBytes)
                {
                    // R09: MUST flush bytes to disk BEFORE recording durable checkpoint — NEVER swallow exceptions!
                    RandomAccess.FlushToDisk(handle);
                    string intervalSha = Convert.ToHexStringLower(intervalHasher.GetHashAndReset());
                    chunkHashes.Add(FormatChunkHashEntry(intervalStartOffset, bytesSinceFlush, intervalSha));
                    intervalStartOffset = currentOffset;
                    bytesSinceFlush = 0;

                    if (allowCheckpointing)
                    {
                        checkpointVersion++;
                        await PersistCheckpointStrictAsync(
                            request,
                            strongETag,
                            totalLength,
                            currentOffset,
                            chunkHashes,
                            checkpointVersion,
                            ct).ConfigureAwait(false);
                        onCheckpointPersisted();
                    }
                }
            }

            if (bytesSinceFlush > 0 || currentOffset == 0)
            {
                RandomAccess.FlushToDisk(handle);
                if (bytesSinceFlush > 0)
                {
                    string tailSha = Convert.ToHexStringLower(intervalHasher.GetHashAndReset());
                    chunkHashes.Add(FormatChunkHashEntry(intervalStartOffset, bytesSinceFlush, tailSha));
                    intervalStartOffset = currentOffset;
                    bytesSinceFlush = 0;
                }

                if (allowCheckpointing)
                {
                    checkpointVersion++;
                    await PersistCheckpointStrictAsync(
                        request,
                        strongETag,
                        totalLength ?? currentOffset,
                        currentOffset,
                        chunkHashes,
                        checkpointVersion,
                        ct).ConfigureAwait(false);
                    onCheckpointPersisted();
                }
            }

            return (bytesWritten, currentOffset, checkpointVersion);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async ValueTask PersistCheckpointStrictAsync(
        AssetDownloadRequest request,
        string? strongETag,
        long? totalLength,
        long flushedBytes,
        List<string> chunkHashes,
        long version,
        CancellationToken ct)
    {
        AssetDownloadCheckpoint checkpoint = new(
            request.AssetKey,
            request.TenantId,
            request.Request.RequestUri,
            request.Request.Target.AuthorizationScope,
            strongETag,
            totalLength,
            flushedBytes,
            chunkHashes.ToArray(),
            _options.TimeProvider.GetUtcNow(),
            version);

        bool saved = await _catalogStore.TrySaveCheckpointAsync(checkpoint, ct).ConfigureAwait(false);
        if (!saved)
        {
            throw new InvalidOperationException(
                $"Stale asset download checkpoint version conflict for '{request.TenantId.Value}/{request.AssetKey}' (version {version}).");
        }
    }

    internal static bool TryValidatePartialResponse(
        string? contentRangeHeader,
        long expectedStartOffset,
        long? expectedTotalLength,
        string? expectedStrongETag,
        string? responseETag,
        out long? parsedTotalLength) =>
        TryValidatePartialResponse(
            contentRangeHeader,
            expectedStartOffset,
            expectedTotalLength,
            expectedStrongETag,
            responseETag,
            responseContentLength: null,
            out parsedTotalLength);

    internal static bool TryValidatePartialResponse(
        string? contentRangeHeader,
        long expectedStartOffset,
        long? expectedTotalLength,
        string? expectedStrongETag,
        string? responseETag,
        long? responseContentLength,
        out long? parsedTotalLength)
    {
        parsedTotalLength = null;

        if (!string.IsNullOrWhiteSpace(expectedStrongETag))
        {
            if (string.IsNullOrWhiteSpace(responseETag) ||
                !IsStrongETag(responseETag) ||
                !string.Equals(expectedStrongETag.Trim(), responseETag.Trim(), StringComparison.Ordinal))
            {
                return false;
            }
        }

        if (!TryParseContentRange(contentRangeHeader, out long start, out long end, out long total) ||
            start != expectedStartOffset ||
            end != total - 1)
        {
            return false;
        }

        if (expectedTotalLength.HasValue && total != expectedTotalLength.Value)
        {
            return false;
        }

        if (responseContentLength.HasValue)
        {
            long expectedSliceLength = checked(end - start + 1);
            if (responseContentLength.Value != expectedSliceLength)
            {
                return false;
            }
        }

        parsedTotalLength = total;
        return true;
    }

    private static string FormatChunkHashEntry(long offset, long length, string sha256LowerHex) =>
        string.Create(CultureInfo.InvariantCulture, $"{offset}:{length}:{sha256LowerHex}");

    private static bool TryParseChunkHashEntry(string raw, out long offset, out long length, out string sha256Hex)
    {
        offset = 0;
        length = 0;
        sha256Hex = string.Empty;

        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        int firstColon = raw.IndexOf(':');
        if (firstColon <= 0)
        {
            return false;
        }

        int secondColon = raw.IndexOf(':', firstColon + 1);
        if (secondColon <= firstColon + 1 || secondColon == raw.Length - 1)
        {
            return false;
        }

        if (!long.TryParse(raw.AsSpan(0, firstColon), NumberStyles.None, CultureInfo.InvariantCulture, out offset) ||
            !long.TryParse(raw.AsSpan(firstColon + 1, secondColon - firstColon - 1), NumberStyles.None, CultureInfo.InvariantCulture, out length) ||
            length <= 0)
        {
            return false;
        }

        string digest = raw[(secondColon + 1)..].Trim();
        if (!AssetId.IsValidSha256LowerHex(digest))
        {
            return false;
        }

        sha256Hex = digest;
        return true;
    }

    private static bool FixedTimeEqualsAscii(string expected, string actual)
    {
        byte[] e = Encoding.ASCII.GetBytes(expected);
        byte[] a = Encoding.ASCII.GetBytes(actual);
        return e.Length == a.Length && CryptographicOperations.FixedTimeEquals(e, a);
    }

    private static bool HasNonIdentityContentEncoding(IReadOnlyDictionary<string, IReadOnlyList<string>> headers)
    {
        foreach ((string name, IReadOnlyList<string> values) in headers)
        {
            if (!name.Equals("Content-Encoding", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            for (int i = 0; i < values.Count; i++)
            {
                string val = values[i];
                if (string.IsNullOrWhiteSpace(val))
                {
                    continue;
                }

                foreach (string token in val.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                {
                    if (!token.Equals("identity", StringComparison.OrdinalIgnoreCase))
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }

    private static bool TryGetLocationHeaderValues(
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
        out List<string> locations)
    {
        locations = [];
        foreach ((string name, IReadOnlyList<string> values) in headers)
        {
            if (!name.Equals("Location", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            for (int i = 0; i < values.Count; i++)
            {
                if (!string.IsNullOrWhiteSpace(values[i]))
                {
                    locations.Add(values[i].Trim());
                }
            }
        }

        return locations.Count > 0;
    }

    private static Uri ResolveRedirectUri(Uri baseUri, string rawLocation)
    {
        string trimmed = rawLocation.Trim();
        if (trimmed.StartsWith("//", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"/\", StringComparison.Ordinal) ||
            trimmed.StartsWith(@"\/", StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException("Protocol-relative redirect Location header is blocked by SSRF policy.");
        }

        if (!trimmed.StartsWith('/') && Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? absolute))
        {
            return absolute;
        }

        if (Uri.TryCreate(baseUri, trimmed, out Uri? relative) && relative.IsAbsoluteUri)
        {
            return relative;
        }

        throw new UnauthorizedAccessException($"Malformed redirect Location '{trimmed}' is blocked by SSRF policy.");
    }

    private static IReadOnlyDictionary<string, IReadOnlyList<string>> StripSensitiveRedirectHeaders(
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers)
    {
        if (headers.Count == 0)
        {
            return headers;
        }

        Dictionary<string, IReadOnlyList<string>> filtered = new(StringComparer.OrdinalIgnoreCase);
        foreach ((string name, IReadOnlyList<string> values) in headers)
        {
            if (!SensitiveRedirectHeaders.Contains(name))
            {
                filtered[name] = values;
            }
        }

        return filtered;
    }

    private async ValueTask ValidateAssetUriSsrfAsync(
        Uri uri,
        Uri? authorizedInitialOrigin,
        CancellationToken ct)
    {
        if (!uri.IsAbsoluteUri)
        {
            throw new UnauthorizedAccessException($"Asset target URI '{uri}' must be absolute.");
        }

        if (!string.Equals(uri.Scheme, "http", StringComparison.OrdinalIgnoreCase) &&
            !string.Equals(uri.Scheme, "https", StringComparison.OrdinalIgnoreCase))
        {
            throw new UnauthorizedAccessException($"Asset URI scheme '{uri.Scheme}' is blocked by SSRF policy.");
        }

        if (!string.IsNullOrEmpty(uri.UserInfo))
        {
            throw new UnauthorizedAccessException("Embedded userinfo credentials in asset URI are blocked by SSRF policy.");
        }

        if (!_options.EnforceSsrfProtection)
        {
            return;
        }

        string host = uri.Host.Trim('[', ']');
        string authority = host.Contains(':', StringComparison.Ordinal) ? $"[{host}]:{uri.Port}" : $"{host}:{uri.Port}";
        bool isAllowlistedLoopback = _options.AllowedLoopbackAuthorities.Contains(authority);

        if (!isAllowlistedLoopback && authorizedInitialOrigin is not null && authorizedInitialOrigin.IsAbsoluteUri)
        {
            string initHost = authorizedInitialOrigin.Host.Trim('[', ']');
            string initAuth = initHost.Contains(':', StringComparison.Ordinal)
                ? $"[{initHost}]:{authorizedInitialOrigin.Port}"
                : $"{initHost}:{authorizedInitialOrigin.Port}";
            if (string.Equals(authority, initAuth, StringComparison.OrdinalIgnoreCase) &&
                string.Equals(uri.Scheme, authorizedInitialOrigin.Scheme, StringComparison.OrdinalIgnoreCase))
            {
                // Initial RequestTarget.AllowedOrigin already passes HttpTransport's EndpointSecurityValidator allowlist;
                // only loopback on the exact authorized initial authority is permitted without duplicating allowlists.
                isAllowlistedLoopback = true;
            }
        }

        if (IPAddress.TryParse(host, out IPAddress? literal))
        {
            ValidateIp(literal, uri.Port, host, isAllowlistedLoopback);
            return;
        }

        if (!isAllowlistedLoopback &&
            (host.Equals("localhost", StringComparison.OrdinalIgnoreCase) ||
             host.EndsWith(".localhost", StringComparison.OrdinalIgnoreCase)))
        {
            throw new UnauthorizedAccessException($"Loopback host '{host}' is blocked by SSRF policy.");
        }

        IPAddress[] addresses;
        try
        {
            addresses = _options.DnsResolver is not null
                ? await _options.DnsResolver(host, ct).ConfigureAwait(false)
                : await Dns.GetHostAddressesAsync(host, ct).ConfigureAwait(false);
        }
        catch (SocketException ex)
        {
            throw new UnauthorizedAccessException(
                $"DNS resolution failed for asset host '{host}'; blocked by SSRF fail-closed policy.",
                ex);
        }

        if (addresses.Length == 0)
        {
            throw new UnauthorizedAccessException(
                $"DNS resolution returned no addresses for asset host '{host}'; blocked by SSRF fail-closed policy.");
        }

        foreach (IPAddress address in addresses)
        {
            ValidateIp(address, uri.Port, host, isAllowlistedLoopback);
        }
    }

    private static void ValidateIp(IPAddress address, int port, string host, bool isAllowlistedLoopback)
    {
        IPAddress ip = address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
        if (ip.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> bytes = stackalloc byte[4];
            if (!ip.TryWriteBytes(bytes, out _))
            {
                throw new UnauthorizedAccessException("Unable to inspect IPv4 address.");
            }

            if (bytes[0] == 0 || bytes[0] >= 224)
            {
                throw new UnauthorizedAccessException($"Unspecified or multicast IPv4 '{ip}' is blocked by SSRF policy.");
            }

            if (bytes[0] == 127)
            {
                if (!isAllowlistedLoopback)
                {
                    throw new UnauthorizedAccessException($"Loopback IPv4 '{host}:{port}' is blocked by SSRF policy.");
                }

                return;
            }

            if (bytes[0] == 169 && bytes[1] == 254)
            {
                throw new UnauthorizedAccessException($"Metadata/link-local IPv4 '{ip}' is blocked by SSRF policy.");
            }

            if (bytes[0] == 10 ||
                (bytes[0] == 172 && bytes[1] >= 16 && bytes[1] <= 31) ||
                (bytes[0] == 192 && bytes[1] == 168) ||
                (bytes[0] == 100 && bytes[1] >= 64 && bytes[1] <= 127))
            {
                throw new UnauthorizedAccessException($"Private IPv4 '{ip}' is blocked by SSRF policy.");
            }

            return;
        }

        if (ip.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (IPAddress.IsLoopback(ip))
            {
                if (!isAllowlistedLoopback)
                {
                    throw new UnauthorizedAccessException($"Loopback IPv6 '[{ip}]:{port}' is blocked by SSRF policy.");
                }

                return;
            }

            if (ip.IsIPv6LinkLocal ||
                ip.IsIPv6SiteLocal ||
                ip.IsIPv6Multicast ||
                ip.Equals(IPAddress.IPv6Any) ||
                ip.Equals(IPAddress.IPv6None))
            {
                throw new UnauthorizedAccessException($"Restricted IPv6 address '{ip}' is blocked by SSRF policy.");
            }

            Span<byte> v6 = stackalloc byte[16];
            if (ip.TryWriteBytes(v6, out _) && (v6[0] & 0xFE) == 0xFC)
            {
                throw new UnauthorizedAccessException($"Private IPv6 ULA address '{ip}' is blocked by SSRF policy.");
            }
        }
    }

    private static string? TryGetHeader(IReadOnlyDictionary<string, IReadOnlyList<string>> headers, string name)
    {
        if (headers.TryGetValue(name, out IReadOnlyList<string>? values) && values.Count > 0)
        {
            return values[0];
        }

        foreach ((string k, IReadOnlyList<string> v) in headers)
        {
            if (k.Equals(name, StringComparison.OrdinalIgnoreCase) && v.Count > 0)
            {
                return v[0];
            }
        }

        return null;
    }

    private (string TenantDir, string KeyHash, string UniqueStagingPath) AllocateUniqueStagingFilePath(
        TenantId tenantId,
        string assetKey)
    {
        string tenantHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(tenantId.Value)))[..16];
        string keyHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(assetKey)));
        string tenantDir = Path.Combine(_options.StagingDirectory, tenantHash);
        string uniquePath = Path.Combine(tenantDir, $"{keyHash}.{Guid.NewGuid():N}.part");
        return (tenantDir, keyHash, uniquePath);
    }

    private static async ValueTask<(bool Restored, string? MatchedSourcePath, string? TamperedLegacyPath)> TryRestoreVerifiedCheckpointPrefixAsync(
        string tenantStagingDir,
        string keyHash,
        string targetAttemptPath,
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct)
    {
        List<string> candidates = [];
        string legacyPath = Path.Combine(tenantStagingDir, $"{keyHash}.part");
        if (File.Exists(legacyPath))
        {
            candidates.Add(legacyPath);
        }

        try
        {
            string[] attemptFiles = Directory.GetFiles(tenantStagingDir, $"{keyHash}.*.part", SearchOption.TopDirectoryOnly);
            Array.Sort(attemptFiles, static (a, b) => File.GetLastWriteTimeUtc(b).CompareTo(File.GetLastWriteTimeUtc(a)));
            foreach (string path in attemptFiles)
            {
                if (!string.Equals(path, targetAttemptPath, StringComparison.OrdinalIgnoreCase))
                {
                    candidates.Add(path);
                }
            }
        }
        catch (DirectoryNotFoundException)
        {
        }

        string? tamperedLegacyPath = null;
        for (int i = 0; i < candidates.Count; i++)
        {
            string candidate = candidates[i];
            try
            {
                using SafeFileHandle srcHandle = File.OpenHandle(
                    candidate,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.Read,
                    FileOptions.Asynchronous);

                if (RandomAccess.GetLength(srcHandle) < checkpoint.FlushedBytes)
                {
                    continue;
                }

                if (!await VerifyChunkHashesPrefixAsync(srcHandle, checkpoint, ct).ConfigureAwait(false))
                {
                    if (string.Equals(candidate, legacyPath, StringComparison.OrdinalIgnoreCase))
                    {
                        tamperedLegacyPath = legacyPath;
                    }

                    continue;
                }

                using SafeFileHandle dstHandle = File.OpenHandle(
                    targetAttemptPath,
                    FileMode.Create,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    FileOptions.Asynchronous | FileOptions.RandomAccess);

                byte[] buf = ArrayPool<byte>.Shared.Rent(64 * 1024);
                try
                {
                    long copied = 0;
                    while (copied < checkpoint.FlushedBytes)
                    {
                        int toRead = (int)Math.Min(buf.Length, checkpoint.FlushedBytes - copied);
                        int read = await RandomAccess.ReadAsync(srcHandle, buf.AsMemory(0, toRead), copied, ct).ConfigureAwait(false);
                        if (read == 0)
                        {
                            break;
                        }

                        await RandomAccess.WriteAsync(dstHandle, buf.AsMemory(0, read), copied, ct).ConfigureAwait(false);
                        copied += read;
                    }

                    if (copied == checkpoint.FlushedBytes)
                    {
                        RandomAccess.FlushToDisk(dstHandle);
                        return (true, candidate, null);
                    }
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buf);
                }

                TryDeleteFile(targetAttemptPath);
            }
            catch (IOException)
            {
                // Candidate is locked by an active concurrent attempt or was removed; skip cleanly.
                TryDeleteFile(targetAttemptPath);
            }
            catch (UnauthorizedAccessException)
            {
                TryDeleteFile(targetAttemptPath);
            }
        }

        return (false, null, tamperedLegacyPath);
    }

    private static async ValueTask<bool> VerifyChunkHashesPrefixAsync(
        SafeFileHandle handle,
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct)
    {
        if (checkpoint.FlushedBytes == 0)
        {
            return true;
        }

        if (checkpoint.PartialChunkHashes is null || checkpoint.PartialChunkHashes.Count == 0)
        {
            return false;
        }

        byte[] buf = ArrayPool<byte>.Shared.Rent(64 * 1024);
        try
        {
            long expectedOffset = 0;
            for (int i = 0; i < checkpoint.PartialChunkHashes.Count; i++)
            {
                if (!TryParseChunkHashEntry(checkpoint.PartialChunkHashes[i], out long offset, out long length, out string expectedSha) ||
                    offset != expectedOffset)
                {
                    return false;
                }

                using IncrementalHash hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
                long remaining = length;
                long pos = offset;
                while (remaining > 0)
                {
                    int toRead = (int)Math.Min(buf.Length, remaining);
                    int read = await RandomAccess.ReadAsync(handle, buf.AsMemory(0, toRead), pos, ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        return false;
                    }

                    hasher.AppendData(buf, 0, read);
                    pos += read;
                    remaining -= read;
                }

                string actualSha = Convert.ToHexStringLower(hasher.GetHashAndReset());
                if (!FixedTimeEqualsAscii(expectedSha, actualSha))
                {
                    return false;
                }

                expectedOffset += length;
            }

            return expectedOffset == checkpoint.FlushedBytes;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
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
