using System.Buffers;
using System.Collections.Concurrent;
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
/// tenant-namespaced keys, incremental SHA-256 verification, and post-put metadata verification
/// (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>A12</c>).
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
        };

        if (!string.IsNullOrWhiteSpace(profile.ServiceUrl))
        {
            config.ServiceURL = profile.ServiceUrl;
            config.AuthenticationRegion = profile.RegionSystemName;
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
            };

            if (_profile.Capabilities.HasFlag(ObjectStoreCapabilities.ChecksumVerification))
            {
                request.ChecksumAlgorithm = ChecksumAlgorithm.SHA256;
                request.ChecksumSHA256 = Convert.ToBase64String(rawSha256);
            }

            if (ifNoneMatchStar)
            {
                request.IfNoneMatch = "*";
            }

            request.Metadata[DigestMetadataHeader] = actualDigest.Value;

            PutObjectResponse putResponse = await _client.PutObjectAsync(request, ct).ConfigureAwait(false);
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
        catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            return null;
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

        await _client.DeleteObjectAsync(
            new DeleteObjectRequest
            {
                BucketName = normalizedBucket,
                Key = normalizedKey,
            },
            ct).ConfigureAwait(false);

        return true;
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

        InitiateMultipartUploadResponse response = await _client.InitiateMultipartUploadAsync(request, ct).ConfigureAwait(false);
        return new MultipartUploadHandle(response.UploadId, normalizedBucket, normalizedKey);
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
            };

            if (_profile.Capabilities.HasFlag(ObjectStoreCapabilities.ChecksumVerification))
            {
                request.ChecksumAlgorithm = ChecksumAlgorithm.SHA256;
                request.ChecksumSHA256 = Convert.ToBase64String(rawSha256);
            }

            UploadPartResponse response = await _client.UploadPartAsync(request, ct).ConfigureAwait(false);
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

        CompleteMultipartUploadResponse response = await _client.CompleteMultipartUploadAsync(request, ct).ConfigureAwait(false);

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
        finally
        {
            RemoveUploadPartDigests(handle.UploadId);
        }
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
            catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound && attempt < maxHeadRetries - 1)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(25 * (attempt + 1)), ct).ConfigureAwait(false);
            }
        }

        if (meta is null)
        {
            throw new IOException($"Post-put Head verification failed for '{bucket}/{key}': object not readable after upload.");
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

            string tenantSegment = normalizedKey[..slashIndex];
            if (_profile.BoundTenantId is TenantId boundTenant &&
                !string.Equals(tenantSegment, boundTenant.Value, StringComparison.Ordinal))
            {
                throw new UnauthorizedAccessException(
                    $"S3 key '{normalizedKey}' violates bound tenant namespace '{boundTenant.Value}'.");
            }
        }

        return (normalizedBucket, normalizedKey);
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

        string? metaHex = meta.Metadata[DigestMetadataHeader];
        if (!string.IsNullOrWhiteSpace(metaHex) && AssetId.IsValidSha256LowerHex(metaHex.Trim()))
        {
            return new AssetId(metaHex.Trim());
        }

        return null;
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
