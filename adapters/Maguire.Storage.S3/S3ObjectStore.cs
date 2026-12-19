using System.Buffers;
using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using Amazon;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Storage.S3;

/// <summary>
/// S3-compatible <see cref="IObjectStore"/> backed by <see cref="IAmazonS3"/> (<c>AWSSDK.S3</c>),
/// enforcing explicit <see cref="S3StorageProfile"/> capability advertisement, <c>A12</c> owner-approval gates,
/// tenant-namespaced keys, incremental SHA-256 verification, post-put metadata verification, paginated staging
/// orphan discovery (<c>Delimiter="/"</c> + <c>ListMultipartUploads</c>), prefix listing, and structured
/// credential-safe <see cref="ObjectStoreException"/> mapping (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>A12</c>).
/// </summary>
public sealed class S3ObjectStore : IObjectStore, IDisposable
{
    private const string DigestMetadataHeader = "maguire-sha256";

    private readonly IAmazonS3 _client;
    private readonly S3StorageProfile _profile;
    private readonly bool _ownsClient;
    private readonly ConcurrentDictionary<string, AssetId> _partDigests = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="S3ObjectStore"/> wrapping an injectable <see cref="IAmazonS3"/> client.
    /// </summary>
    public S3ObjectStore(IAmazonS3 client, S3StorageProfile profile, bool ownsClient = false)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(profile);
        ValidateProfileApproval(profile);

        _client = client;
        _profile = profile;
        _ownsClient = ownsClient;
    }

    /// <summary>
    /// Initializes a new <see cref="S3ObjectStore"/> creating an <see cref="AmazonS3Client"/> from <paramref name="profile"/>.
    /// </summary>
    public S3ObjectStore(S3StorageProfile profile, AWSCredentials? credentials = null)
    {
        ArgumentNullException.ThrowIfNull(profile);
        ValidateProfileApproval(profile);

        AmazonS3Config config = new()
        {
            ForcePathStyle = profile.ForcePathStyle,
            MaxErrorRetry = profile.MaxErrorRetry,
            RequestChecksumCalculation = profile.UseChunkedPayloadSigning
                ? RequestChecksumCalculation.WHEN_SUPPORTED
                : RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = profile.UseChunkedPayloadSigning
                ? ResponseChecksumValidation.WHEN_SUPPORTED
                : ResponseChecksumValidation.WHEN_REQUIRED,
        };

        if (!string.IsNullOrWhiteSpace(profile.ServiceUrl))
        {
            config.ServiceURL = profile.ServiceUrl;
            config.AuthenticationRegion = profile.RegionSystemName;
            config.UseHttp = profile.ServiceUrl.StartsWith("http://", StringComparison.OrdinalIgnoreCase);
        }
        else
        {
            config.RegionEndpoint = RegionEndpoint.GetBySystemName(profile.RegionSystemName);
        }

        _client = credentials is null ? new AmazonS3Client(config) : new AmazonS3Client(credentials, config);
        _profile = profile;
        _ownsClient = true;
    }

    /// <inheritdoc />
    public ObjectStoreCapabilities Capabilities => _profile.Capabilities;

    /// <summary>
    /// Gets the active <see cref="S3StorageProfile"/>.
    /// </summary>
    public S3StorageProfile Profile => _profile;

    /// <inheritdoc />
    public ValueTask<ObjectMetadata> PutAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType = null,
        AssetId? expectedDigest = null,
        CancellationToken ct = default) =>
        PutCoreAsync(bucket, key, content, contentType, expectedDigest, ifNoneMatchStar: false, ct);

    /// <summary>
    /// Atomically creates an object only when it does not already exist (<c>If-None-Match: *</c>),
    /// requiring <see cref="ObjectStoreCapabilities.ConditionalCreate"/> on <see cref="Profile"/>.
    /// </summary>
    public ValueTask<ObjectMetadata> PutIfAbsentAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType = null,
        AssetId? expectedDigest = null,
        CancellationToken ct = default)
    {
        if (!_profile.Capabilities.HasFlag(ObjectStoreCapabilities.ConditionalCreate))
        {
            throw new NotSupportedException(
                $"Profile '{_profile.StoreId}' ({_profile.ProviderKind}) does not support ConditionalCreate.");
        }

        return PutCoreAsync(bucket, key, content, contentType, expectedDigest, ifNoneMatchStar: true, ct);
    }

    private async ValueTask<ObjectMetadata> PutCoreAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType,
        AssetId? expectedDigest,
        bool ifNoneMatchStar,
        CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(content);
        (string normalizedBucket, string normalizedKey) = NormalizeAndValidateTarget(bucket, key);

        (byte[] rawSha256, long lengthBytes, Stream uploadStream, bool disposeUploadStream) =
            await PrepareHashedStreamAsync(content, ct).ConfigureAwait(false);

        try
        {
            AssetId actualDigest = AssetId.FromHashBytes(rawSha256);
            if (expectedDigest.HasValue && actualDigest != expectedDigest.Value)
            {
                throw new InvalidDataException(
                    $"SHA-256 verification failed before S3 upload for '{normalizedBucket}/{normalizedKey}': expected {expectedDigest.Value}, got {actualDigest}.");
            }

            PutObjectRequest request = new()
            {
                BucketName = normalizedBucket,
                Key = normalizedKey,
                InputStream = uploadStream,
                AutoCloseStream = false,
                ContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType.Trim(),
                UseChunkEncoding = _profile.UseChunkedPayloadSigning,
                DisablePayloadSigning = false,
            };

            if (_profile.Capabilities.HasFlag(ObjectStoreCapabilities.ChecksumVerification) &&
                _profile.UseChunkedPayloadSigning)
            {
                request.ChecksumAlgorithm = ChecksumAlgorithm.SHA256;
                request.ChecksumSHA256 = Convert.ToBase64String(rawSha256);
            }

            if (ifNoneMatchStar)
            {
                request.IfNoneMatch = "*";
            }

            request.Metadata[DigestMetadataHeader] = actualDigest.Value;

            PutObjectResponse putResponse;
            try
            {
                putResponse = await _client.PutObjectAsync(request, ct).ConfigureAwait(false);
            }
            catch (AmazonS3Exception ex)
            {
                throw MapS3Exception(ex, $"PutObject '{normalizedKey}'");
            }

            ObjectMetadata verified = await VerifyUploadedObjectAsync(
                normalizedBucket,
                normalizedKey,
                lengthBytes,
                actualDigest,
                putResponse.ETag,
                putResponse.VersionId,
                request.ContentType,
                ct).ConfigureAwait(false);

            return verified;
        }
        finally
        {
            if (disposeUploadStream)
            {
                await uploadStream.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<Stream> OpenReadAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        (string normalizedBucket, string normalizedKey) = NormalizeAndValidateTarget(bucket, key);

        GetObjectRequest request = new()
        {
            BucketName = normalizedBucket,
            Key = normalizedKey,
        };

        try
        {
            GetObjectResponse response = await _client.GetObjectAsync(request, ct).ConfigureAwait(false);
            return new S3ResponseOwningStream(response);
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            throw new FileNotFoundException($"Object '{normalizedBucket}/{normalizedKey}' does not exist.", normalizedKey, ex);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"GetObject '{normalizedKey}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> GetRangeAsync(
        string bucket,
        string key,
        long offset,
        Memory<byte> destination,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        (string normalizedBucket, string normalizedKey) = NormalizeAndValidateTarget(bucket, key);

        if (destination.IsEmpty)
        {
            return 0;
        }

        GetObjectRequest request = new()
        {
            BucketName = normalizedBucket,
            Key = normalizedKey,
            ByteRange = new ByteRange(offset, offset + destination.Length - 1),
        };

        try
        {
            using GetObjectResponse response = await _client.GetObjectAsync(request, ct).ConfigureAwait(false);
            int totalRead = 0;
            while (totalRead < destination.Length)
            {
                int read = await response.ResponseStream.ReadAsync(destination[totalRead..], ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                totalRead += read;
            }

            return totalRead;
        }
        catch (AmazonS3Exception ex) when (
            ex.StatusCode == HttpStatusCode.RequestedRangeNotSatisfiable ||
            string.Equals(ex.ErrorCode, "InvalidRange", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentOutOfRangeException(
                nameof(offset),
                offset,
                $"Range request for '{normalizedKey}' was not satisfiable (HTTP 416).");
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"GetObject '{normalizedKey}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectMetadata?> HeadAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        (string normalizedBucket, string normalizedKey) = NormalizeAndValidateTarget(bucket, key);

        try
        {
            GetObjectMetadataResponse meta = await _client.GetObjectMetadataAsync(
                new GetObjectMetadataRequest
                {
                    BucketName = normalizedBucket,
                    Key = normalizedKey,
                },
                ct).ConfigureAwait(false);

            AssetId? digest = TryExtractDigest(meta);
            return new ObjectMetadata(
                normalizedBucket,
                normalizedKey,
                meta.ContentLength,
                digest,
                meta.ETag,
                meta.VersionId,
                meta.Headers.ContentType);
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            return null;
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"HeadObject '{normalizedKey}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        (string normalizedBucket, string normalizedKey) = NormalizeAndValidateTarget(bucket, key);

        ObjectMetadata? existing = await HeadAsync(normalizedBucket, normalizedKey, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return false;
        }

        try
        {
            await _client.DeleteObjectAsync(
                new DeleteObjectRequest
                {
                    BucketName = normalizedBucket,
                    Key = normalizedKey,
                },
                ct).ConfigureAwait(false);

            return true;
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            return false;
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"DeleteObject '{normalizedKey}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<MultipartUploadHandle> BeginMultipartAsync(
        string bucket,
        string key,
        string? contentType = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!_profile.Capabilities.HasFlag(ObjectStoreCapabilities.MultipartUpload))
        {
            throw new NotSupportedException(
                $"Profile '{_profile.StoreId}' ({_profile.ProviderKind}) does not support MultipartUpload.");
        }

        (string normalizedBucket, string normalizedKey) = NormalizeAndValidateTarget(bucket, key);
        InitiateMultipartUploadRequest request = new()
        {
            BucketName = normalizedBucket,
            Key = normalizedKey,
            ContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType.Trim(),
        };

        try
        {
            InitiateMultipartUploadResponse response = await _client.InitiateMultipartUploadAsync(request, ct).ConfigureAwait(false);
            return new MultipartUploadHandle(response.UploadId, normalizedBucket, normalizedKey);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"InitiateMultipartUpload '{normalizedKey}'");
        }
    }

    /// <inheritdoc />
    public async ValueTask<UploadedPart> UploadPartAsync(
        MultipartUploadHandle handle,
        int partNumber,
        Stream content,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(handle);
        ArgumentNullException.ThrowIfNull(content);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partNumber);

        (byte[] rawSha256, long lengthBytes, Stream uploadStream, bool disposeUploadStream) =
            await PrepareHashedStreamAsync(content, ct).ConfigureAwait(false);

        try
        {
            UploadPartRequest request = new()
            {
                BucketName = handle.Bucket,
                Key = handle.Key,
                UploadId = handle.UploadId,
                PartNumber = partNumber,
                PartSize = lengthBytes,
                InputStream = disposeUploadStream ? uploadStream : new NonClosingStream(uploadStream),
                UseChunkEncoding = _profile.UseChunkedPayloadSigning,
                DisablePayloadSigning = false,
            };

            if (_profile.Capabilities.HasFlag(ObjectStoreCapabilities.ChecksumVerification) &&
                _profile.UseChunkedPayloadSigning)
            {
                request.ChecksumAlgorithm = ChecksumAlgorithm.SHA256;
                request.ChecksumSHA256 = Convert.ToBase64String(rawSha256);
            }

            UploadPartResponse response;
            try
            {
                response = await _client.UploadPartAsync(request, ct).ConfigureAwait(false);
            }
            catch (AmazonS3Exception ex)
            {
                throw MapS3Exception(ex, $"UploadPart #{partNumber} '{handle.Key}'");
            }

            string etag = string.IsNullOrWhiteSpace(response.ETag)
                ? $"\"{Convert.ToHexStringLower(rawSha256)}\""
                : response.ETag;

            _partDigests[$"{handle.UploadId}:{partNumber}"] = AssetId.FromHashBytes(rawSha256);
            return new UploadedPart(partNumber, etag, lengthBytes);
        }
        finally
        {
            if (disposeUploadStream)
            {
                await uploadStream.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectMetadata> CompleteMultipartAsync(
        MultipartUploadHandle handle,
        IReadOnlyList<UploadedPart> parts,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(handle);
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
        {
            throw new ArgumentException("At least one part is required to complete multipart upload.", nameof(parts));
        }

        List<UploadedPart> ordered = [.. parts.OrderBy(static p => p.PartNumber)];
        CompleteMultipartUploadRequest request = new()
        {
            BucketName = handle.Bucket,
            Key = handle.Key,
            UploadId = handle.UploadId,
            PartETags = ordered.Select(static p => new PartETag(p.PartNumber, p.ETag)).ToList(),
        };

        CompleteMultipartUploadResponse response;
        try
        {
            response = await _client.CompleteMultipartUploadAsync(request, ct).ConfigureAwait(false);
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"CompleteMultipartUpload '{handle.Key}'");
        }

        long expectedTotal = ordered.Sum(static p => p.LengthBytes);
        ObjectMetadata verified = await VerifyUploadedObjectAsync(
            handle.Bucket,
            handle.Key,
            expectedTotal,
            expectedDigest: null,
            response.ETag,
            response.VersionId,
            contentType: null,
            ct).ConfigureAwait(false);

        RemoveUploadPartDigests(handle.UploadId);
        return verified;
    }

    /// <inheritdoc />
    public async ValueTask AbortMultipartAsync(
        MultipartUploadHandle handle,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(handle);

        try
        {
            await _client.AbortMultipartUploadAsync(
                new AbortMultipartUploadRequest
                {
                    BucketName = handle.Bucket,
                    Key = handle.Key,
                    UploadId = handle.UploadId,
                },
                ct).ConfigureAwait(false);
        }
        catch (AmazonS3Exception ex) when (IsNotFound(ex))
        {
            // Idempotent abort if upload already completed or aborted.
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"AbortMultipartUpload '{handle.Key}'");
        }
        finally
        {
            RemoveUploadPartDigests(handle.UploadId);
        }
    }

    /// <summary>
    /// Discovers stale uncommitted staging objects (using <c>Delimiter="/"</c> prefix pruning so committed
    /// <c>cas/</c> and <c>assets/</c> namespaces are never scanned) and stale incomplete multipart uploads
    /// via paginated <c>ListMultipartUploads</c> (<c>TECHNICAL-SPEC.md</c> §12.5.2).
    /// </summary>
    public async ValueTask<IReadOnlyList<StagedObjectInfo>> ListStagingOrphansAsync(
        string bucket,
        DateTimeOffset olderThanUtc,
        int limit = 100,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(bucket);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        string normalizedBucket = bucket.Trim();
        DateTimeOffset cutoffUtc = olderThanUtc.ToUniversalTime();
        List<StagedObjectInfo> results = [];

        try
        {
            // 1. Discover tenant prefixes: when BoundTenantId is configured, strictly scope to that single tenant!
            List<string> tenantPrefixes = [];
            if (_profile.BoundTenantId is TenantId boundTenant)
            {
                tenantPrefixes.Add($"tenants/{ObjectStoreKeyUtility.EscapeTenantSegment(boundTenant.Value)}/");
            }
            else
            {
                string? tenantContinuation = null;
                while (results.Count < limit)
                {
                    ListObjectsV2Request tenantListReq = new()
                    {
                        BucketName = normalizedBucket,
                        Prefix = "tenants/",
                        Delimiter = "/",
                        MaxKeys = 1000,
                        ContinuationToken = tenantContinuation,
                    };

                    ListObjectsV2Response tenantResp = await _client.ListObjectsV2Async(tenantListReq, ct).ConfigureAwait(false);
                    if (tenantResp.CommonPrefixes is { Count: > 0 })
                    {
                        for (int i = 0; i < tenantResp.CommonPrefixes.Count; i++)
                        {
                            string prefix = tenantResp.CommonPrefixes[i];
                            if (!string.IsNullOrWhiteSpace(prefix) && prefix.StartsWith("tenants/", StringComparison.Ordinal))
                            {
                                tenantPrefixes.Add(prefix);
                            }
                        }
                    }
                    else if (tenantResp.S3Objects is { Count: > 0 })
                    {
                        CollectStagingObjects(normalizedBucket, tenantResp.S3Objects, cutoffUtc, limit, results);
                    }

                    if (tenantResp.IsTruncated != true || string.IsNullOrEmpty(tenantResp.NextContinuationToken))
                    {
                        break;
                    }

                    tenantContinuation = tenantResp.NextContinuationToken;
                }
            }

            // 2. For each discovered tenant prefix, list ONLY tenants/<tenant>/staging/ keys.
            for (int t = 0; t < tenantPrefixes.Count && results.Count < limit; t++)
            {
                string stagingPrefix = tenantPrefixes[t].EndsWith('/')
                    ? $"{tenantPrefixes[t]}staging/"
                    : $"{tenantPrefixes[t]}/staging/";
                string? stagingContinuation = null;

                while (results.Count < limit)
                {
                    ListObjectsV2Request stagingReq = new()
                    {
                        BucketName = normalizedBucket,
                        Prefix = stagingPrefix,
                        MaxKeys = Math.Min(1000, Math.Max(limit - results.Count, 100)),
                        ContinuationToken = stagingContinuation,
                    };

                    ListObjectsV2Response stagingResp = await _client.ListObjectsV2Async(stagingReq, ct).ConfigureAwait(false);
                    if (stagingResp.S3Objects is not null)
                    {
                        CollectStagingObjects(normalizedBucket, stagingResp.S3Objects, cutoffUtc, limit, results);
                    }

                    if (stagingResp.IsTruncated != true || string.IsNullOrEmpty(stagingResp.NextContinuationToken))
                    {
                        break;
                    }

                    stagingContinuation = stagingResp.NextContinuationToken;
                }
            }

            // 3. Paginate ALL incomplete multipart uploads using KeyMarker & UploadIdMarker.
            if (results.Count < limit)
            {
                try
                {
                    string? keyMarker = null;
                    string? uploadIdMarker = null;

                    while (results.Count < limit)
                    {
                        ListMultipartUploadsRequest mpReq = new()
                        {
                            BucketName = normalizedBucket,
                            Prefix = _profile.BoundTenantId is TenantId bound
                                ? $"tenants/{ObjectStoreKeyUtility.EscapeTenantSegment(bound.Value)}/"
                                : "tenants/",
                            MaxUploads = 1000,
                            KeyMarker = keyMarker,
                            UploadIdMarker = uploadIdMarker,
                        };

                        ListMultipartUploadsResponse mpResp = await _client.ListMultipartUploadsAsync(mpReq, ct).ConfigureAwait(false);
                        if (mpResp.MultipartUploads is not null)
                        {
                            for (int i = 0; i < mpResp.MultipartUploads.Count && results.Count < limit; i++)
                            {
                                MultipartUpload u = mpResp.MultipartUploads[i];
                                if (string.IsNullOrEmpty(u.UploadId) || string.IsNullOrWhiteSpace(u.Key))
                                {
                                    continue;
                                }

                                DateTimeOffset initiatedUtc = NormalizeS3TimestampUtc(u.Initiated);
                                if (initiatedUtc >= cutoffUtc)
                                {
                                    continue;
                                }

                                results.Add(new StagedObjectInfo(
                                    _profile.StoreId,
                                    normalizedBucket,
                                    u.Key,
                                    LengthBytes: 0,
                                    LastModifiedUtc: initiatedUtc,
                                    UploadId: u.UploadId));
                            }
                        }

                        if (mpResp.IsTruncated != true ||
                            (string.IsNullOrEmpty(mpResp.NextKeyMarker) && string.IsNullOrEmpty(mpResp.NextUploadIdMarker)))
                        {
                            break;
                        }

                        keyMarker = mpResp.NextKeyMarker;
                        uploadIdMarker = mpResp.NextUploadIdMarker;
                    }
                }
                catch (AmazonS3Exception ex) when (ex.StatusCode is HttpStatusCode.NotImplemented or HttpStatusCode.MethodNotAllowed or HttpStatusCode.NotFound)
                {
                    // Some S3-compatible gateways omit ListMultipartUploads; keep staging object orphans.
                }
            }
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, "ListStagingOrphans");
        }

        return results;
    }

    /// <summary>
    /// Lists object keys under <paramref name="prefix"/> in <paramref name="bucket"/> with full
    /// <c>ListObjectsV2</c> continuation pagination and tenant-isolation enforcement.
    /// </summary>
    public async ValueTask<IReadOnlyList<string>> ListByPrefixAsync(
        string bucket,
        string prefix,
        int limit = 10_000,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(bucket);
        ArgumentNullException.ThrowIfNull(prefix);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        ct.ThrowIfCancellationRequested();

        string normalizedBucket = bucket.Trim();
        string normalizedPrefix = prefix.Trim().Replace('\\', '/').TrimStart('/');
        if (normalizedPrefix.Contains("..", StringComparison.Ordinal) || normalizedPrefix.IndexOf('\0') >= 0)
        {
            throw new UnauthorizedAccessException($"Unsafe prefix '{prefix}' is forbidden in ListByPrefixAsync.");
        }

        if (_profile.EnforceTenantNamespacing)
        {
            if (string.IsNullOrEmpty(normalizedPrefix))
            {
                throw new UnauthorizedAccessException("Prefix must include a tenant namespace when EnforceTenantNamespacing is enabled.");
            }

            if (_profile.BoundTenantId is TenantId boundTenant)
            {
                string escapedBound = ObjectStoreKeyUtility.EscapeTenantSegment(boundTenant.Value);
                bool matchesDirect = normalizedPrefix.StartsWith($"{boundTenant.Value}/", StringComparison.Ordinal) ||
                                     string.Equals(normalizedPrefix, boundTenant.Value, StringComparison.Ordinal);
                bool matchesTenantsLayout = normalizedPrefix.StartsWith($"tenants/{escapedBound}/", StringComparison.Ordinal) ||
                                            string.Equals(normalizedPrefix, $"tenants/{escapedBound}", StringComparison.Ordinal) ||
                                            normalizedPrefix.StartsWith($"tenants/{boundTenant.Value}/", StringComparison.Ordinal);
                if (!matchesDirect && !matchesTenantsLayout)
                {
                    throw new UnauthorizedAccessException(
                        $"Prefix '{normalizedPrefix}' violates bound tenant namespace '{boundTenant.Value}'.");
                }
            }
        }

        List<string> results = [];
        string? continuationToken = null;
        try
        {
            while (results.Count < limit)
            {
                ListObjectsV2Request req = new()
                {
                    BucketName = normalizedBucket,
                    Prefix = normalizedPrefix,
                    MaxKeys = Math.Min(1000, limit - results.Count),
                    ContinuationToken = continuationToken,
                };

                ListObjectsV2Response resp = await _client.ListObjectsV2Async(req, ct).ConfigureAwait(false);
                if (resp.S3Objects is not null)
                {
                    for (int i = 0; i < resp.S3Objects.Count && results.Count < limit; i++)
                    {
                        string objKey = resp.S3Objects[i].Key;
                        if (!string.IsNullOrEmpty(objKey) &&
                            objKey.StartsWith(normalizedPrefix, StringComparison.Ordinal))
                        {
                            results.Add(objKey);
                        }
                    }
                }

                if (resp.IsTruncated != true || string.IsNullOrEmpty(resp.NextContinuationToken))
                {
                    break;
                }

                continuationToken = resp.NextContinuationToken;
            }
        }
        catch (AmazonS3Exception ex)
        {
            throw MapS3Exception(ex, $"ListObjectsV2 prefix '{normalizedPrefix}'");
        }

        results.Sort(StringComparer.Ordinal);
        return results;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _partDigests.Clear();
        if (_ownsClient)
        {
            _client.Dispose();
        }
    }

    private void CollectStagingObjects(
        string bucket,
        List<S3Object> s3Objects,
        DateTimeOffset cutoffUtc,
        int limit,
        List<StagedObjectInfo> results)
    {
        for (int i = 0; i < s3Objects.Count && results.Count < limit; i++)
        {
            S3Object obj = s3Objects[i];
            if (string.IsNullOrWhiteSpace(obj.Key) || !IsStagingNamespaceKey(obj.Key))
            {
                continue;
            }

            DateTimeOffset lastModUtc = NormalizeS3TimestampUtc(obj.LastModified);
            if (lastModUtc >= cutoffUtc)
            {
                continue;
            }

            results.Add(new StagedObjectInfo(
                _profile.StoreId,
                bucket,
                obj.Key,
                obj.Size ?? 0,
                lastModUtc,
                UploadId: null));
        }
    }

    private static DateTimeOffset NormalizeS3TimestampUtc(DateTime? value)
    {
        if (!value.HasValue)
        {
            return DateTimeOffset.MinValue;
        }

        DateTime dt = value.Value;
        DateTime utc = dt.Kind switch
        {
            DateTimeKind.Utc => dt,
            DateTimeKind.Local => dt.ToUniversalTime(),
            _ => DateTime.SpecifyKind(dt, DateTimeKind.Utc),
        };
        return new DateTimeOffset(utc);
    }

    private static bool IsStagingNamespaceKey(string key)
    {
        string[] parts = key.Split('/', StringSplitOptions.RemoveEmptyEntries);
        return (parts.Length >= 4 && string.Equals(parts[0], "tenants", StringComparison.Ordinal) && string.Equals(parts[2], "staging", StringComparison.Ordinal)) ||
               (parts.Length >= 3 && string.Equals(parts[1], "staging", StringComparison.Ordinal));
    }

    private void RemoveUploadPartDigests(string uploadId)
    {
        string prefix = $"{uploadId}:";
        foreach (string key in _partDigests.Keys)
        {
            if (key.StartsWith(prefix, StringComparison.Ordinal))
            {
                _partDigests.TryRemove(key, out _);
            }
        }
    }

    private async ValueTask<ObjectMetadata> VerifyUploadedObjectAsync(
        string bucket,
        string key,
        long expectedLength,
        AssetId? expectedDigest,
        string? putETag,
        string? putVersionId,
        string? contentType,
        CancellationToken ct)
    {
        const int maxHeadRetries = 3;
        GetObjectMetadataResponse? meta = null;

        for (int attempt = 0; attempt < maxHeadRetries; attempt++)
        {
            try
            {
                meta = await _client.GetObjectMetadataAsync(
                    new GetObjectMetadataRequest
                    {
                        BucketName = bucket,
                        Key = key,
                    },
                    ct).ConfigureAwait(false);
                break;
            }
            catch (AmazonS3Exception ex) when (IsNotFound(ex) && attempt < maxHeadRetries - 1)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(25 * (attempt + 1)), ct).ConfigureAwait(false);
            }
            catch (AmazonS3Exception ex)
            {
                throw MapS3Exception(ex, $"PostPutHead '{key}'");
            }
        }

        if (meta is null)
        {
            throw new ObjectStoreException(
                ObjectStoreErrorKind.TransientIo,
                $"Post-put Head verification failed for '{bucket}/{key}': object not readable after upload.");
        }

        if (meta.ContentLength != expectedLength)
        {
            throw new InvalidDataException(
                $"Post-put length verification failed for '{bucket}/{key}': expected {expectedLength} bytes, got {meta.ContentLength}.");
        }

        AssetId? metaDigest = TryExtractDigest(meta) ?? expectedDigest;
        if (expectedDigest.HasValue && metaDigest.HasValue && metaDigest.Value != expectedDigest.Value)
        {
            throw new InvalidDataException(
                $"Post-put SHA-256 verification failed for '{bucket}/{key}': expected {expectedDigest.Value}, got {metaDigest.Value}.");
        }

        return new ObjectMetadata(
            bucket,
            key,
            meta.ContentLength,
            metaDigest,
            meta.ETag ?? putETag,
            meta.VersionId ?? putVersionId,
            meta.Headers.ContentType ?? contentType);
    }

    private (string Bucket, string Key) NormalizeAndValidateTarget(string bucket, string key)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bucket);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        if (bucket.IndexOf('\0') >= 0 || key.IndexOf('\0') >= 0)
        {
            throw new UnauthorizedAccessException("Null bytes are forbidden in S3 bucket or key.");
        }

        if (key.Contains("..", StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException($"Path traversal '..' is forbidden in S3 key '{key}'.");
        }

        string normalizedBucket = bucket.Trim();
        string normalizedKey = key.Trim().Replace('\\', '/').TrimStart('/');

        if (_profile.EnforceTenantNamespacing)
        {
            int slashIndex = normalizedKey.IndexOf('/', StringComparison.Ordinal);
            if (slashIndex <= 0)
            {
                throw new UnauthorizedAccessException(
                    $"S3 key '{normalizedKey}' must begin with a tenant namespace prefix '{{tenantId}}/...'.");
            }

            string firstSegment = normalizedKey[..slashIndex];
            string tenantSegment = firstSegment;
            if (string.Equals(firstSegment, "tenants", StringComparison.Ordinal))
            {
                int secondSlash = normalizedKey.IndexOf('/', slashIndex + 1);
                if (secondSlash <= slashIndex + 1)
                {
                    throw new UnauthorizedAccessException(
                        $"S3 key '{normalizedKey}' must begin with 'tenants/{{tenantId}}/...'.");
                }

                tenantSegment = normalizedKey[(slashIndex + 1)..secondSlash];
            }

            if (_profile.BoundTenantId is TenantId boundTenant)
            {
                string escapedBound = ObjectStoreKeyUtility.EscapeTenantSegment(boundTenant.Value);
                if (!string.Equals(tenantSegment, boundTenant.Value, StringComparison.Ordinal) &&
                    !string.Equals(tenantSegment, escapedBound, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException(
                        $"S3 key '{normalizedKey}' violates bound tenant namespace '{boundTenant.Value}'.");
                }
            }
        }

        return (normalizedBucket, normalizedKey);
    }

    private static bool IsNotFound(AmazonS3Exception ex) =>
        ex.StatusCode == HttpStatusCode.NotFound ||
        string.Equals(ex.ErrorCode, "NoSuchKey", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(ex.ErrorCode, "NoSuchUpload", StringComparison.OrdinalIgnoreCase) ||
        string.Equals(ex.ErrorCode, "NotFound", StringComparison.OrdinalIgnoreCase);

    private ObjectStoreException MapS3Exception(AmazonS3Exception ex, string operation)
    {
        int status = (int)ex.StatusCode;
        ObjectStoreErrorKind kind = ex.StatusCode switch
        {
            HttpStatusCode.NotFound => ObjectStoreErrorKind.NotFound,
            HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict => ObjectStoreErrorKind.AlreadyExists,
            HttpStatusCode.ServiceUnavailable or (HttpStatusCode)429 => ObjectStoreErrorKind.Throttled,
            _ when string.Equals(ex.ErrorCode, "ConditionalRequestConflict", StringComparison.OrdinalIgnoreCase) => ObjectStoreErrorKind.AlreadyExists,
            _ when string.Equals(ex.ErrorCode, "SlowDown", StringComparison.OrdinalIgnoreCase) ||
                   string.Equals(ex.ErrorCode, "RequestLimitExceeded", StringComparison.OrdinalIgnoreCase) => ObjectStoreErrorKind.Throttled,
            _ when string.Equals(ex.ErrorCode, "NoSuchKey", StringComparison.OrdinalIgnoreCase) ||
                   string.Equals(ex.ErrorCode, "NoSuchUpload", StringComparison.OrdinalIgnoreCase) => ObjectStoreErrorKind.NotFound,
            _ => ObjectStoreErrorKind.TransientIo,
        };

        // Never leak AccessKeyId, SecretAccessKey, or SessionToken in exception messages!
        return new ObjectStoreException(
            kind,
            string.Create(
                CultureInfo.InvariantCulture,
                $"S3 store '{_profile.StoreId}' operation {operation} failed with HTTP {status} ({ex.ErrorCode ?? "UnknownError"})."),
            statusCode: status > 0 ? status : null,
            innerException: ex);
    }

    private static void ValidateProfileApproval(S3StorageProfile profile)
    {
        if (profile.RequiresExplicitOwnerApproval && !profile.OwnerApprovalGranted)
        {
            throw new InvalidOperationException(
                $"S3 profile '{profile.StoreId}' ({profile.ProviderKind}) requires explicit owner approval under A12 (OwnerApprovalGranted=true) because MinIO upstream is archived/AGPLv3.");
        }
    }

    private static async ValueTask<(byte[] RawSha256, long LengthBytes, Stream UploadStream, bool DisposeStream)>
        PrepareHashedStreamAsync(Stream source, CancellationToken ct)
    {
        byte[] buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
        try
        {
            if (source.CanSeek)
            {
                long startPos = source.Position;
                long length = source.Length - startPos;
                using IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

                while (true)
                {
                    int read = await source.ReadAsync(buffer.AsMemory(0, 64 * 1024), ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    sha.AppendData(buffer.AsSpan(0, read));
                }

                source.Position = startPos;
                byte[] hash = new byte[32];
                sha.GetHashAndReset(hash);
                return (hash, length, source, false);
            }

            // Non-seekable stream: spool to a temporary delete-on-close FileStream so multi-MB payloads never blow RAM.
            string tempPath = Path.Combine(Path.GetTempPath(), $"maguire-s3-{Guid.NewGuid():N}.tmp");
            FileStream spool = new(
                tempPath,
                FileMode.CreateNew,
                FileAccess.ReadWrite,
                FileShare.None,
                64 * 1024,
                FileOptions.Asynchronous | FileOptions.DeleteOnClose);

            try
            {
                long length = 0;
                using IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

                while (true)
                {
                    int read = await source.ReadAsync(buffer.AsMemory(0, 64 * 1024), ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    length += read;
                    sha.AppendData(buffer.AsSpan(0, read));
                    await spool.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                }

                spool.Position = 0;
                byte[] hash = new byte[32];
                sha.GetHashAndReset(hash);
                return (hash, length, spool, true);
            }
            catch
            {
                await spool.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static AssetId? TryExtractDigest(GetObjectMetadataResponse meta)
    {
        if (!string.IsNullOrWhiteSpace(meta.ChecksumSHA256))
        {
            try
            {
                byte[] raw = Convert.FromBase64String(meta.ChecksumSHA256.Trim());
                if (raw.Length == 32)
                {
                    return AssetId.FromHashBytes(raw);
                }
            }
            catch (FormatException)
            {
            }
        }

        string? metaHex = meta.Metadata[DigestMetadataHeader] ?? meta.Metadata[$"x-amz-meta-{DigestMetadataHeader}"];
        if (!string.IsNullOrWhiteSpace(metaHex) && AssetId.IsValidSha256LowerHex(metaHex.Trim()))
        {
            return new AssetId(metaHex.Trim());
        }

        return null;
    }

    private sealed class S3ResponseOwningStream(GetObjectResponse response) : Stream
    {
        private readonly Stream _inner = response.ResponseStream;
        private int _disposed;

        public override bool CanRead => _inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => response.ContentLength;
        public override long Position
        {
            get => _inner.Position;
            set => throw new NotSupportedException();
        }

        public override void Flush() => _inner.Flush();
        public override int Read(byte[] buffer, int offset, int count) => _inner.Read(buffer, offset, count);
        public override int Read(Span<byte> buffer) => _inner.Read(buffer);
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            _inner.ReadAsync(buffer, cancellationToken);
        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            _inner.ReadAsync(buffer, offset, count, cancellationToken);
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing && Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                _inner.Dispose();
                response.Dispose();
            }

            base.Dispose(disposing);
        }

        public override async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                await _inner.DisposeAsync().ConfigureAwait(false);
                response.Dispose();
            }

            await base.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class NonClosingStream(Stream inner) : Stream
    {
        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => inner.CanSeek;
        public override bool CanWrite => inner.CanWrite;
        public override long Length => inner.Length;
        public override long Position { get => inner.Position; set => inner.Position = value; }
        public override void Flush() => inner.Flush();
        public override int Read(byte[] buffer, int offset, int count) => inner.Read(buffer, offset, count);
        public override int Read(Span<byte> buffer) => inner.Read(buffer);
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) => inner.ReadAsync(buffer, cancellationToken);
        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) => inner.ReadAsync(buffer, offset, count, cancellationToken);
        public override long Seek(long offset, SeekOrigin origin) => inner.Seek(offset, origin);
        public override void SetLength(long value) => inner.SetLength(value);
        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);
        protected override void Dispose(bool disposing) { }
        public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
