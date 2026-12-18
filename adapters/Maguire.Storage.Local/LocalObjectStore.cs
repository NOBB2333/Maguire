using System.Buffers;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Storage.Local;

/// <summary>
/// Configuration options for <see cref="LocalObjectStore"/>.
/// </summary>
public sealed class LocalObjectStoreOptions
{
    /// <summary>
    /// Gets the authoritative root directory jail path. All buckets and keys must resolve strictly inside this directory.
    /// </summary>
    public required string RootDirectory { get; init; }

    /// <summary>
    /// Gets an optional maximum total disk usage ceiling in bytes enforced across committed and staged files.
    /// </summary>
    public long? MaxDiskUsageBytes { get; init; }

    /// <summary>
    /// Gets an optional minimum free disk space floor in bytes required before staging writes proceed.
    /// </summary>
    public long? MinFreeSpaceBytes { get; init; }

    /// <summary>
    /// Gets an optional provider returning available free bytes (used in deterministic disk-full tests).
    /// </summary>
    public Func<long>? AvailableFreeSpaceProvider { get; init; }

    /// <summary>
    /// Gets the pooled stream copy buffer size in bytes (defaults to 64 KiB).
    /// </summary>
    public int StreamBufferSizeBytes { get; init; } = 64 * 1024;

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps and orphan staging grace periods.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Hardened local filesystem <see cref="IObjectStore"/> enforcing a strict root directory jail,
/// incremental SHA-256 verification, <c>Flush(flushToDisk: true)</c> durability, atomic staging-to-target rename,
/// <see cref="RandomAccess"/> range reads, multipart staging, disk-ceiling backpressure, and orphan staging GC
/// (<c>TECHNICAL-SPEC.md</c> §7.3, §11.2, §12.5.2, §13.3, §15.7).
/// </summary>
public sealed class LocalObjectStore : IObjectStore
{
    private const string StagingFolderName = ".staging";
    private const string SidecarSuffix = ".maguire.meta.json";

    private readonly LocalObjectStoreOptions _options;
    private readonly string _rootPath;
    private readonly string _stagingPath;
    private readonly string _stagingPathWithSeparator;
    private readonly ConcurrentDictionary<string, MultipartSession> _activeMultiparts = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _quotaGate = new(1, 1);
    private readonly SemaphoreSlim[] _keyLocks = Enumerable.Range(0, 64).Select(static _ => new SemaphoreSlim(1, 1)).ToArray();
    private long _reservedInFlightBytes;

    internal Action<string>? BeforeMetadataPublishHook { get; set; }

    /// <summary>
    /// Initializes a new <see cref="LocalObjectStore"/> inside <see cref="LocalObjectStoreOptions.RootDirectory"/>.
    /// </summary>
    public LocalObjectStore(LocalObjectStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.RootDirectory);
        if (options.StreamBufferSizeBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "StreamBufferSizeBytes must be positive.");
        }

        if (options.MaxDiskUsageBytes is < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxDiskUsageBytes cannot be negative.");
        }

        if (options.MinFreeSpaceBytes is < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MinFreeSpaceBytes cannot be negative.");
        }

        _options = options;
        _rootPath = EnsureTrailingSeparator(Path.GetFullPath(options.RootDirectory));
        _stagingPath = Path.GetFullPath(Path.Combine(_rootPath, StagingFolderName));
        _stagingPathWithSeparator = EnsureTrailingSeparator(_stagingPath);

        Directory.CreateDirectory(_rootPath);
        Directory.CreateDirectory(_stagingPath);
    }

    /// <inheritdoc />
    public ObjectStoreCapabilities Capabilities =>
        ObjectStoreCapabilities.ConditionalCreate |
        ObjectStoreCapabilities.ChecksumVerification |
        ObjectStoreCapabilities.RangeRead |
        ObjectStoreCapabilities.MultipartUpload |
        ObjectStoreCapabilities.ExplicitDurabilityClass;

    /// <summary>
    /// Gets the resolved full root jail path.
    /// </summary>
    public string RootPath => _rootPath;

    /// <inheritdoc />
    public ValueTask<ObjectMetadata> PutAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType = null,
        AssetId? expectedDigest = null,
        CancellationToken ct = default) =>
        PutCoreAsync(bucket, key, content, contentType, expectedDigest, overwrite: true, ct);

    /// <summary>
    /// Atomically writes an object only if the target key does not already exist (<see cref="ObjectStoreCapabilities.ConditionalCreate"/>).
    /// </summary>
    public ValueTask<ObjectMetadata> PutIfAbsentAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType = null,
        AssetId? expectedDigest = null,
        CancellationToken ct = default) =>
        PutCoreAsync(bucket, key, content, contentType, expectedDigest, overwrite: false, ct);

    private async ValueTask<ObjectMetadata> PutCoreAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType,
        AssetId? expectedDigest,
        bool overwrite,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(content);
        (string normalizedBucket, string normalizedKey, string finalPath) = ResolveSafeObjectPath(bucket, key);

        if (!overwrite)
        {
            SemaphoreSlim preLock = GetKeyLock(normalizedBucket, normalizedKey);
            await preLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (TryResolveLiveObjectLocked(finalPath, out string? existingBlob, out _))
                {
                    throw new IOException($"Object '{normalizedBucket}/{normalizedKey}' already exists (ConditionalCreate failed: '{existingBlob}').");
                }
            }
            finally
            {
                preLock.Release();
            }
        }

        long initialHint = content.CanSeek ? Math.Max(0, content.Length - content.Position) : 0;
        long reservedBytes = 0;

        string stagingFile = Path.Combine(_stagingPath, $"{Guid.NewGuid():N}.part");
        byte[] buffer = ArrayPool<byte>.Shared.Rent(_options.StreamBufferSizeBytes);

        try
        {
            if (initialHint > 0)
            {
                reservedBytes += await ReserveWriteCapacityAsync(initialHint, excludePath: null, ct).ConfigureAwait(false);
            }

            long totalBytes = 0;
            AssetId actualDigest;

            await using (FileStream fs = new(
                stagingFile,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                _options.StreamBufferSizeBytes,
                FileOptions.Asynchronous))
            using (IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            {
                while (true)
                {
                    int read = await content.ReadAsync(buffer.AsMemory(0, _options.StreamBufferSizeBytes), ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    totalBytes += read;
                    if (totalBytes > reservedBytes)
                    {
                        reservedBytes += await ReserveWriteCapacityAsync(totalBytes - reservedBytes, excludePath: null, ct).ConfigureAwait(false);
                    }

                    sha.AppendData(buffer.AsSpan(0, read));
                    await fs.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                }

                fs.Flush(flushToDisk: true);

                Span<byte> hashBytes = stackalloc byte[32];
                sha.GetHashAndReset(hashBytes);
                actualDigest = AssetId.FromHashBytes(hashBytes);
            }

            if (expectedDigest.HasValue && actualDigest != expectedDigest.Value)
            {
                throw new InvalidDataException(
                    $"SHA-256 verification failed for '{normalizedBucket}/{normalizedKey}': expected {expectedDigest.Value}, got {actualDigest}.");
            }

            return await PublishStagedFileAsync(
                stagingFile,
                finalPath,
                normalizedBucket,
                normalizedKey,
                totalBytes,
                actualDigest,
                contentType,
                overwrite,
                () => ReleaseWriteCapacity(ref reservedBytes),
                ct).ConfigureAwait(false);
        }
        finally
        {
            ReleaseWriteCapacity(ref reservedBytes);
            ArrayPool<byte>.Shared.Return(buffer);
            TryDeleteFile(stagingFile);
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
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        (string normalizedBucket, string normalizedKey, string finalPath) = ResolveSafeObjectPath(bucket, key);

        Microsoft.Win32.SafeHandles.SafeFileHandle? handle = null;
        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!TryResolveLiveObjectLocked(finalPath, out string? blobPath, out _) || blobPath is null)
            {
                throw new FileNotFoundException($"Object '{bucket}/{key}' does not exist.", finalPath);
            }

            if (destination.IsEmpty)
            {
                return 0;
            }

            handle = File.OpenHandle(
                blobPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read,
                FileOptions.RandomAccess);
        }
        finally
        {
            keyLock.Release();
        }

        using (handle)
        {
            long fileLength = RandomAccess.GetLength(handle);
            if (offset >= fileLength)
            {
                return 0;
            }

            int totalRead = 0;
            while (totalRead < destination.Length)
            {
                int read = await RandomAccess.ReadAsync(
                    handle,
                    destination[totalRead..],
                    offset + totalRead,
                    ct).ConfigureAwait(false);
                if (read == 0)
                {
                    break;
                }

                totalRead += read;
            }

            return totalRead;
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectMetadata?> HeadAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        (string normalizedBucket, string normalizedKey, string finalPath) = ResolveSafeObjectPath(bucket, key);
        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!TryResolveLiveObjectLocked(finalPath, out string? blobPath, out SidecarMetadataDto? dto) ||
                blobPath is null)
            {
                return null;
            }

            if (dto is not null)
            {
                AssetId? digest = string.IsNullOrWhiteSpace(dto.Digest) ? null : new AssetId(dto.Digest);
                return new ObjectMetadata(
                    normalizedBucket,
                    normalizedKey,
                    dto.LengthBytes,
                    digest,
                    dto.ETag,
                    dto.VersionId,
                    dto.ContentType);
            }

            FileInfo fi = new(blobPath);
            AssetId computed = await ComputeFileDigestAsync(blobPath, ct).ConfigureAwait(false);
            return new ObjectMetadata(normalizedBucket, normalizedKey, fi.Length, computed, $"\"{computed.Value}\"");
        }
        finally
        {
            keyLock.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        (string normalizedBucket, string normalizedKey, string finalPath) = ResolveSafeObjectPath(bucket, key);
        string sidecarPath = finalPath + SidecarSuffix;

        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            bool existed = TryResolveLiveObjectLocked(finalPath, out string? blobPath, out _);
            bool sidecarExisted = File.Exists(sidecarPath);
            TryDeleteFile(sidecarPath);
            if (blobPath is not null)
            {
                TryDeleteFile(blobPath);
            }

            if (File.Exists(finalPath))
            {
                TryDeleteFile(finalPath);
                existed = true;
            }

            return existed || sidecarExisted;
        }
        finally
        {
            keyLock.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask<MultipartUploadHandle> BeginMultipartAsync(
        string bucket,
        string key,
        string? contentType = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        (string normalizedBucket, string normalizedKey, _) = ResolveSafeObjectPath(bucket, key);

        string uploadId = Guid.NewGuid().ToString("N");
        string sessionDir = ResolveUploadStagingDir(uploadId);
        Directory.CreateDirectory(sessionDir);

        MultipartSession session = new(uploadId, normalizedBucket, normalizedKey, contentType, sessionDir);
        _activeMultiparts[uploadId] = session;

        return ValueTask.FromResult(new MultipartUploadHandle(uploadId, normalizedBucket, normalizedKey));
    }

    /// <inheritdoc />
    public async ValueTask<UploadedPart> UploadPartAsync(
        MultipartUploadHandle handle,
        int partNumber,
        Stream content,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handle);
        ArgumentNullException.ThrowIfNull(content);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partNumber);

        _ = ResolveUploadStagingDir(handle.UploadId);
        MultipartSession session = ResolveMultipartSession(handle);
        long hint = content.CanSeek ? Math.Max(0, content.Length - content.Position) : 0;
        long reservedBytes = 0;

        string partFile = Path.Combine(session.DirectoryPath, $"part-{partNumber:D8}.part");
        string tmpPartFile = $"{partFile}.{Guid.NewGuid():N}.tmp";
        byte[] buffer = ArrayPool<byte>.Shared.Rent(_options.StreamBufferSizeBytes);

        try
        {
            if (hint > 0)
            {
                reservedBytes += await ReserveWriteCapacityAsync(hint, excludePath: null, ct).ConfigureAwait(false);
            }

            long length = 0;
            AssetId partDigest;

            await using (FileStream fs = new(
                tmpPartFile,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                _options.StreamBufferSizeBytes,
                FileOptions.Asynchronous))
            using (IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            {
                while (true)
                {
                    int read = await content.ReadAsync(buffer.AsMemory(0, _options.StreamBufferSizeBytes), ct).ConfigureAwait(false);
                    if (read == 0)
                    {
                        break;
                    }

                    length += read;
                    if (length > reservedBytes)
                    {
                        reservedBytes += await ReserveWriteCapacityAsync(length - reservedBytes, excludePath: null, ct).ConfigureAwait(false);
                    }

                    sha.AppendData(buffer.AsSpan(0, read));
                    await fs.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                }

                fs.Flush(flushToDisk: true);
                Span<byte> hash = stackalloc byte[32];
                sha.GetHashAndReset(hash);
                partDigest = AssetId.FromHashBytes(hash);
            }

            File.Move(tmpPartFile, partFile, overwrite: true);
            ReleaseWriteCapacity(ref reservedBytes);
            string etag = $"\"{partDigest.Value}\"";
            UploadedPart uploaded = new(partNumber, etag, length);
            session.Parts[partNumber] = (partFile, etag, length);
            return uploaded;
        }
        finally
        {
            ReleaseWriteCapacity(ref reservedBytes);
            ArrayPool<byte>.Shared.Return(buffer);
            TryDeleteFile(tmpPartFile);
        }
    }

    /// <inheritdoc />
    public async ValueTask<ObjectMetadata> CompleteMultipartAsync(
        MultipartUploadHandle handle,
        IReadOnlyList<UploadedPart> parts,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handle);
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
        {
            throw new ArgumentException("At least one part is required to complete a multipart upload.", nameof(parts));
        }

        _ = ResolveUploadStagingDir(handle.UploadId);
        MultipartSession session = ResolveMultipartSession(handle);
        (_, _, string finalPath) = ResolveSafeObjectPath(session.Bucket, session.Key);

        List<UploadedPart> ordered = [.. parts.OrderBy(static p => p.PartNumber)];
        long expectedTotal = ordered.Sum(static p => p.LengthBytes);
        long reservedBytes = 0;

        string stagingFile = Path.Combine(_stagingPath, $"{Guid.NewGuid():N}.part");
        byte[] buffer = ArrayPool<byte>.Shared.Rent(_options.StreamBufferSizeBytes);

        try
        {
            if (expectedTotal > 0)
            {
                reservedBytes += await ReserveWriteCapacityAsync(expectedTotal, excludePath: session.DirectoryPath, ct).ConfigureAwait(false);
            }

            long actualTotal = 0;
            AssetId fullDigest;

            await using (FileStream outStream = new(
                stagingFile,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                _options.StreamBufferSizeBytes,
                FileOptions.Asynchronous))
            using (IncrementalHash sha = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            {
                foreach (UploadedPart expectedPart in ordered)
                {
                    if (!session.Parts.TryGetValue(expectedPart.PartNumber, out var recorded) ||
                        !string.Equals(recorded.ETag, expectedPart.ETag, StringComparison.Ordinal) ||
                        recorded.Length != expectedPart.LengthBytes ||
                        !File.Exists(recorded.FilePath))
                    {
                        throw new InvalidOperationException(
                            $"Multipart part {expectedPart.PartNumber} missing or ETag/length mismatch for upload '{handle.UploadId}'.");
                    }

                    await using FileStream partStream = new(
                        recorded.FilePath,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.Read,
                        _options.StreamBufferSizeBytes,
                        FileOptions.Asynchronous);

                    while (true)
                    {
                        int read = await partStream.ReadAsync(buffer.AsMemory(0, _options.StreamBufferSizeBytes), ct).ConfigureAwait(false);
                        if (read == 0)
                        {
                            break;
                        }

                        actualTotal += read;
                        if (actualTotal > reservedBytes)
                        {
                            reservedBytes += await ReserveWriteCapacityAsync(actualTotal - reservedBytes, excludePath: session.DirectoryPath, ct).ConfigureAwait(false);
                        }

                        sha.AppendData(buffer.AsSpan(0, read));
                        await outStream.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                    }
                }

                outStream.Flush(flushToDisk: true);
                Span<byte> hash = stackalloc byte[32];
                sha.GetHashAndReset(hash);
                fullDigest = AssetId.FromHashBytes(hash);
            }

            ObjectMetadata metadata = await PublishStagedFileAsync(
                stagingFile,
                finalPath,
                session.Bucket,
                session.Key,
                actualTotal,
                fullDigest,
                session.ContentType,
                overwrite: true,
                () => ReleaseWriteCapacity(ref reservedBytes),
                ct).ConfigureAwait(false);

            _activeMultiparts.TryRemove(handle.UploadId, out _);
            TryDeleteDirectory(session.DirectoryPath);
            return metadata;
        }
        finally
        {
            ReleaseWriteCapacity(ref reservedBytes);
            ArrayPool<byte>.Shared.Return(buffer);
            TryDeleteFile(stagingFile);
        }
    }

    /// <inheritdoc />
    public ValueTask AbortMultipartAsync(
        MultipartUploadHandle handle,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handle);
        ct.ThrowIfCancellationRequested();

        string canonicalDir = ResolveUploadStagingDir(handle.UploadId);
        if (_activeMultiparts.TryRemove(handle.UploadId, out MultipartSession? session))
        {
            TryDeleteDirectory(session.DirectoryPath);
        }
        else
        {
            TryDeleteDirectory(canonicalDir);
        }

        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Deletes expired uncommitted staging files and multipart staging directories older than <paramref name="gracePeriod"/>.
    /// </summary>
    public ValueTask<int> CleanupOrphanStagingAsync(
        TimeSpan gracePeriod,
        CancellationToken ct = default)
    {
        if (gracePeriod < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(gracePeriod), "Grace period cannot be negative.");
        }

        ct.ThrowIfCancellationRequested();

        if (!Directory.Exists(_stagingPath))
        {
            return ValueTask.FromResult(0);
        }

        DateTimeOffset cutoff = _options.TimeProvider.GetUtcNow() - gracePeriod;
        int removed = 0;

        foreach (string file in Directory.EnumerateFiles(_stagingPath))
        {
            ct.ThrowIfCancellationRequested();
            FileInfo info = new(file);
            if (info.LastWriteTimeUtc <= cutoff.UtcDateTime)
            {
                TryDeleteFile(file);
                removed++;
            }
        }

        foreach (string dir in Directory.EnumerateDirectories(_stagingPath))
        {
            ct.ThrowIfCancellationRequested();
            string name = Path.GetFileName(dir);
            if (name.StartsWith("mp-", StringComparison.Ordinal))
            {
                string uploadId = name[3..];
                if (_activeMultiparts.ContainsKey(uploadId))
                {
                    continue;
                }
            }

            DirectoryInfo info = new(dir);
            if (info.LastWriteTimeUtc <= cutoff.UtcDateTime)
            {
                TryDeleteDirectory(dir);
                removed++;
            }
        }

        return ValueTask.FromResult(removed);
    }

    /// <summary>
    /// Resolves and validates a bucket/key pair strictly inside <see cref="RootPath"/>.
    /// Rejects path traversal (<c>..</c>), null bytes, rooted paths, and directory escapes.
    /// </summary>
    public string ResolveSafePath(string bucket, string key) => ResolveSafeObjectPath(bucket, key).FinalPath;

    private async ValueTask<ObjectMetadata> PublishStagedFileAsync(
        string stagingFile,
        string finalPath,
        string bucket,
        string key,
        long lengthBytes,
        AssetId digest,
        string? contentType,
        bool overwrite,
        Action? onCommitted,
        CancellationToken ct)
    {
        string parentDir = Path.GetDirectoryName(finalPath)
            ?? throw new InvalidOperationException($"Target path '{finalPath}' has no parent directory.");
        Directory.CreateDirectory(parentDir);

        string baseName = Path.GetFileName(finalPath);
        string versionToken = Guid.NewGuid().ToString("N");
        string blobFileName = $"{baseName}.v.{versionToken}.blob";
        string newBlobPath = Path.Combine(parentDir, blobFileName);
        string metaPath = finalPath + SidecarSuffix;
        string metaTempPath = $"{metaPath}.{versionToken}.tmp";

        string etag = $"\"{digest.Value}\"";
        string versionId = $"v1-{digest.Value[..16]}";
        SidecarMetadataDto dto = new(lengthBytes, digest.Value, etag, versionId, contentType, blobFileName);
        byte[] metaJson = JsonSerializer.SerializeToUtf8Bytes(dto);

        try
        {
            await using (FileStream metaStream = new(
                metaTempPath,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                4096,
                FileOptions.Asynchronous))
            {
                await metaStream.WriteAsync(metaJson, ct).ConfigureAwait(false);
                metaStream.Flush(flushToDisk: true);
            }

            File.Move(stagingFile, newBlobPath, overwrite: false);

            SemaphoreSlim keyLock = GetKeyLock(bucket, key);
            await keyLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                bool existed = TryResolveLiveObjectLocked(finalPath, out string? oldBlobPath, out _);
                if (!overwrite && existed)
                {
                    throw new IOException($"Object '{bucket}/{key}' already exists (ConditionalCreate failed).");
                }

                BeforeMetadataPublishHook?.Invoke(metaPath);

                // SINGLE ATOMIC COMMIT: update the metadata pointer to the new immutable versioned blob.
                File.Move(metaTempPath, metaPath, overwrite: true);

                if (!string.IsNullOrEmpty(oldBlobPath) &&
                    !string.Equals(oldBlobPath, newBlobPath, StringComparison.Ordinal))
                {
                    TryDeleteFile(oldBlobPath);
                }

                if (File.Exists(finalPath) &&
                    !string.Equals(finalPath, newBlobPath, StringComparison.Ordinal))
                {
                    TryDeleteFile(finalPath);
                }

                onCommitted?.Invoke();
            }
            finally
            {
                keyLock.Release();
            }

            return new ObjectMetadata(bucket, key, lengthBytes, digest, etag, versionId, contentType);
        }
        catch
        {
            TryDeleteFile(metaTempPath);
            TryDeleteFile(newBlobPath);
            throw;
        }
    }

    private bool TryResolveLiveObjectLocked(
        string finalPath,
        out string? blobPath,
        out SidecarMetadataDto? sidecar)
    {
        string sidecarPath = finalPath + SidecarSuffix;
        if (File.Exists(sidecarPath))
        {
            try
            {
                byte[] jsonBytes = File.ReadAllBytes(sidecarPath);
                SidecarMetadataDto? dto = JsonSerializer.Deserialize<SidecarMetadataDto>(jsonBytes);
                if (dto is not null)
                {
                    if (!string.IsNullOrWhiteSpace(dto.BlobFileName))
                    {
                        string parentDir = Path.GetDirectoryName(finalPath)!;
                        string candidate = Path.GetFullPath(Path.Combine(parentDir, dto.BlobFileName));
                        if (IsPathInsideRoot(candidate) && File.Exists(candidate))
                        {
                            blobPath = candidate;
                            sidecar = dto;
                            return true;
                        }

                        blobPath = null;
                        sidecar = null;
                        return false;
                    }

                    if (File.Exists(finalPath))
                    {
                        blobPath = finalPath;
                        sidecar = dto;
                        return true;
                    }
                }
            }
            catch (JsonException)
            {
            }
        }

        if (File.Exists(finalPath))
        {
            blobPath = finalPath;
            sidecar = null;
            return true;
        }

        blobPath = null;
        sidecar = null;
        return false;
    }

    private async ValueTask<long> ReserveWriteCapacityAsync(long additionalBytes, string? excludePath, CancellationToken ct)
    {
        if (additionalBytes <= 0 || (_options.MaxDiskUsageBytes is null && _options.MinFreeSpaceBytes is null))
        {
            return 0;
        }

        await _quotaGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            long inFlight = _reservedInFlightBytes;
            if (_options.MinFreeSpaceBytes is long minFree)
            {
                long freeBytes = _options.AvailableFreeSpaceProvider?.Invoke()
                    ?? new DriveInfo(Path.GetPathRoot(_rootPath) ?? _rootPath).AvailableFreeSpace;

                if (freeBytes - (inFlight + additionalBytes) < minFree)
                {
                    throw new IOException(
                        $"Insufficient free disk space under '{_rootPath}': free={freeBytes}, reserved={inFlight}, required_after_write={additionalBytes + minFree}.");
                }
            }

            if (_options.MaxDiskUsageBytes is long maxUsage)
            {
                long currentUsage = ComputeDirectoryUsageBytes(_rootPath, excludePath);
                if (currentUsage + inFlight + additionalBytes > maxUsage)
                {
                    throw new IOException(
                        $"LocalObjectStore disk ceiling exceeded under '{_rootPath}': current={currentUsage}, reserved={inFlight}, requested={additionalBytes}, ceiling={maxUsage}.");
                }
            }

            _reservedInFlightBytes = inFlight + additionalBytes;
            return additionalBytes;
        }
        finally
        {
            _quotaGate.Release();
        }
    }

    private void ReleaseWriteCapacity(ref long reservedBytes)
    {
        long toRelease = reservedBytes;
        if (toRelease <= 0)
        {
            return;
        }

        reservedBytes = 0;
        _quotaGate.Wait();
        try
        {
            _reservedInFlightBytes = Math.Max(0, _reservedInFlightBytes - toRelease);
        }
        finally
        {
            _quotaGate.Release();
        }
    }

    private long ComputeDirectoryUsageBytes(string dirPath, string? excludePath)
    {
        if (!Directory.Exists(dirPath))
        {
            return 0;
        }

        string? normalizedExclude = string.IsNullOrEmpty(excludePath) ? null : Path.GetFullPath(excludePath);
        string? normalizedExcludeDir = normalizedExclude is null ? null : EnsureTrailingSeparator(normalizedExclude);
        StringComparison comparison = OperatingSystem.IsWindows()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;

        long total = 0;
        foreach (string file in Directory.EnumerateFiles(dirPath, "*", SearchOption.AllDirectories))
        {
            if (file.EndsWith(SidecarSuffix, StringComparison.Ordinal) ||
                file.EndsWith(".meta.part", StringComparison.Ordinal) ||
                file.EndsWith(".tmp", StringComparison.Ordinal))
            {
                continue;
            }

            // Active top-level staging .part files are accounted via _reservedInFlightBytes.
            if (file.StartsWith(_stagingPathWithSeparator, comparison))
            {
                string rel = file[_stagingPathWithSeparator.Length..];
                if (!rel.Contains(Path.DirectorySeparatorChar) &&
                    !rel.Contains(Path.AltDirectorySeparatorChar) &&
                    rel.EndsWith(".part", StringComparison.Ordinal))
                {
                    continue;
                }
            }
            else if (TryGetVersionedBlobOwnerSidecar(file, out string? ownerSidecar) &&
                     !IsLiveReferencedBlob(file, ownerSidecar!))
            {
                // Ignore uncommitted or orphan versioned blobs not pointed to by the live sidecar.
                continue;
            }

            if (normalizedExclude is not null &&
                (string.Equals(file, normalizedExclude, comparison) ||
                 file.StartsWith(normalizedExcludeDir!, comparison)))
            {
                continue;
            }

            try
            {
                total += new FileInfo(file).Length;
            }
            catch (FileNotFoundException)
            {
            }
        }

        return total;
    }

    private static bool TryGetVersionedBlobOwnerSidecar(string filePath, out string? sidecarPath)
    {
        string fileName = Path.GetFileName(filePath);
        const string marker = ".v.";
        const string suffix = ".blob";
        if (fileName.EndsWith(suffix, StringComparison.Ordinal))
        {
            int markerIdx = fileName.LastIndexOf(marker, StringComparison.Ordinal);
            if (markerIdx > 0 && fileName.Length - (markerIdx + marker.Length + suffix.Length) == 32)
            {
                string baseName = fileName[..markerIdx];
                sidecarPath = Path.Combine(Path.GetDirectoryName(filePath)!, baseName + SidecarSuffix);
                return true;
            }
        }

        sidecarPath = null;
        return false;
    }

    private static bool IsLiveReferencedBlob(string blobFilePath, string sidecarPath)
    {
        if (!File.Exists(sidecarPath))
        {
            return false;
        }

        try
        {
            byte[] bytes = File.ReadAllBytes(sidecarPath);
            SidecarMetadataDto? dto = JsonSerializer.Deserialize<SidecarMetadataDto>(bytes);
            return dto is not null &&
                   !string.IsNullOrWhiteSpace(dto.BlobFileName) &&
                   string.Equals(Path.GetFileName(blobFilePath), dto.BlobFileName, StringComparison.Ordinal);
        }
        catch
        {
            return false;
        }
    }

    private MultipartSession ResolveMultipartSession(MultipartUploadHandle handle)
    {
        if (!_activeMultiparts.TryGetValue(handle.UploadId, out MultipartSession? session))
        {
            throw new InvalidOperationException($"Multipart upload '{handle.UploadId}' is not active.");
        }

        return session;
    }

    private (string Bucket, string Key, string FinalPath) ResolveSafeObjectPath(string bucket, string key)
    {
        ValidateSegmentToken(bucket, nameof(bucket), allowSlash: false);
        ValidateSegmentToken(key, nameof(key), allowSlash: true);

        string normalizedBucket = bucket.Trim();
        string normalizedKey = key.Trim().Replace('\\', '/').TrimStart('/');

        string[] keySegments = normalizedKey.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (keySegments.Length == 0)
        {
            throw new ArgumentException("Object key cannot be empty.", nameof(key));
        }

        foreach (string seg in keySegments)
        {
            if (seg is "." or ".." || seg.Contains(':', StringComparison.Ordinal))
            {
                throw new UnauthorizedAccessException($"Unsafe path segment '{seg}' in object key '{key}'.");
            }
        }

        string candidate = Path.GetFullPath(Path.Combine(_rootPath, normalizedBucket, Path.Combine(keySegments)));
        if (!IsPathInsideRoot(candidate))
        {
            throw new UnauthorizedAccessException($"Resolved path for '{bucket}/{key}' escapes LocalObjectStore jail '{_rootPath}'.");
        }

        return (normalizedBucket, string.Join('/', keySegments), candidate);
    }

    private SemaphoreSlim GetKeyLock(string bucket, string key)
    {
        int hash = HashCode.Combine(
            StringComparer.Ordinal.GetHashCode(bucket),
            StringComparer.Ordinal.GetHashCode(key));
        return _keyLocks[hash & 63];
    }

    private string ResolveUploadStagingDir(string uploadId)
    {
        ValidateSegmentToken(uploadId, nameof(uploadId), allowSlash: false);
        string canonical = Path.GetFullPath(Path.Combine(_stagingPath, $"mp-{uploadId.Trim()}"));
        StringComparison comparison = OperatingSystem.IsWindows()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;
        if (!canonical.StartsWith(_stagingPathWithSeparator, comparison))
        {
            throw new UnauthorizedAccessException($"Multipart upload '{uploadId}' escapes staging jail '{_stagingPath}'.");
        }

        return canonical;
    }

    private bool IsPathInsideRoot(string candidatePath)
    {
        string canonical = Path.GetFullPath(candidatePath);
        StringComparison comparison = OperatingSystem.IsWindows()
            ? StringComparison.OrdinalIgnoreCase
            : StringComparison.Ordinal;
        return canonical.StartsWith(_rootPath, comparison);
    }

    private static void ValidateSegmentToken(string value, string paramName, bool allowSlash)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);
        if (value.IndexOf('\0') >= 0)
        {
            throw new UnauthorizedAccessException($"Null byte detected in {paramName}.");
        }

        if (Path.IsPathRooted(value))
        {
            throw new UnauthorizedAccessException($"Rooted path '{value}' is forbidden in {paramName}.");
        }

        if (value.Contains("..", StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException($"Path traversal '..' is forbidden in {paramName}.");
        }

        if (!allowSlash && (value.Contains('/', StringComparison.Ordinal) || value.Contains('\\', StringComparison.Ordinal)))
        {
            throw new UnauthorizedAccessException($"Directory separators are forbidden in bucket name '{value}'.");
        }

        if (string.Equals(value.Trim(), StagingFolderName, StringComparison.OrdinalIgnoreCase))
        {
            throw new UnauthorizedAccessException($"Reserved bucket name '{StagingFolderName}' cannot be used.");
        }
    }

    private static async ValueTask<AssetId> ComputeFileDigestAsync(string path, CancellationToken ct)
    {
        await using FileStream fs = new(path, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024, FileOptions.Asynchronous);
        byte[] hash = await SHA256.HashDataAsync(fs, ct).ConfigureAwait(false);
        return AssetId.FromHashBytes(hash);
    }

    private static string EnsureTrailingSeparator(string path) =>
        path.EndsWith(Path.DirectorySeparatorChar) ? path : path + Path.DirectorySeparatorChar;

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

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }

    private sealed class MultipartSession(
        string uploadId,
        string bucket,
        string key,
        string? contentType,
        string directoryPath)
    {
        public string UploadId { get; } = uploadId;
        public string Bucket { get; } = bucket;
        public string Key { get; } = key;
        public string? ContentType { get; } = contentType;
        public string DirectoryPath { get; } = directoryPath;
        public ConcurrentDictionary<int, (string FilePath, string ETag, long Length)> Parts { get; } = new();
    }

    private sealed record SidecarMetadataDto(
        long LengthBytes,
        string Digest,
        string? ETag,
        string? VersionId,
        string? ContentType,
        string? BlobFileName = null);
}
