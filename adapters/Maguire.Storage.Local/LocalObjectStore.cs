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
/// symlink/NTFS-junction reparse-point rejection across every directory segment, Windows reserved device-name
/// rejection, bijective collision-free segment escaping, O(1) incremental quota accounting,
/// incremental SHA-256 verification, <c>Flush(flushToDisk: true)</c> durability, immutable versioned blobs with
/// atomic sidecar pointer publication, <see cref="RandomAccess"/> range reads, multipart staging, disk-ceiling
/// backpressure, and orphan staging GC (<c>TECHNICAL-SPEC.md</c> §7.3, §11.2, §12.5.2, §13.3, §15.7).
/// </summary>
public sealed class LocalObjectStore : IObjectStore
{
    private const string StagingFolderName = ".staging";
    private const string SidecarSuffix = ".maguire.meta.json";

    private static readonly SearchValues<char> ForbiddenSegmentChars = SearchValues.Create("\0:*?\"<>|");

    private static readonly StringComparison PathComparison = OperatingSystem.IsWindows()
        ? StringComparison.OrdinalIgnoreCase
        : StringComparison.Ordinal;

    private readonly LocalObjectStoreOptions _options;
    private readonly string _rootDirTrimmed;
    private readonly string _rootPath;
    private readonly string _stagingPath;
    private readonly string _stagingPathWithSeparator;
    private readonly ConcurrentDictionary<string, MultipartSession> _activeMultiparts = new(StringComparer.Ordinal);
    private readonly Lock _quotaLock = new();
    private readonly SemaphoreSlim[] _keyLocks = Enumerable.Range(0, 64).Select(static _ => new SemaphoreSlim(1, 1)).ToArray();
    private long _reservedInFlightBytes;
    private long _trackedCommittedBytes;
    private int _directoryUsageWalks;

    internal Action<string>? BeforeMetadataPublishHook { get; set; }

    internal int DirectoryUsageWalkCount => Volatile.Read(ref _directoryUsageWalks);

    internal long TrackedCommittedBytes => Volatile.Read(ref _trackedCommittedBytes);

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
        _rootDirTrimmed = Path.GetFullPath(options.RootDirectory).TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        if (Directory.Exists(_rootDirTrimmed) && IsReparsePoint(_rootDirTrimmed))
        {
            throw new UnauthorizedAccessException(
                $"LocalObjectStore RootDirectory '{_rootDirTrimmed}' must not be a symbolic link or NTFS junction reparse point.");
        }

        _rootPath = EnsureTrailingSeparator(_rootDirTrimmed);
        _stagingPath = Path.GetFullPath(Path.Combine(_rootPath, StagingFolderName));
        _stagingPathWithSeparator = EnsureTrailingSeparator(_stagingPath);

        Directory.CreateDirectory(_rootPath);
        if (IsReparsePoint(_rootDirTrimmed))
        {
            throw new UnauthorizedAccessException(
                $"LocalObjectStore RootDirectory '{_rootDirTrimmed}' must not be a symbolic link or NTFS junction reparse point.");
        }

        if (Directory.Exists(_stagingPath) && IsReparsePoint(_stagingPath))
        {
            throw new UnauthorizedAccessException(
                $"LocalObjectStore staging directory '{_stagingPath}' must not be a symbolic link or NTFS junction reparse point.");
        }

        Directory.CreateDirectory(_stagingPath);
        _trackedCommittedBytes = ComputeInitialDirectoryUsageBytes(_rootPath);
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

    /// <summary>
    /// Bijectively escapes a <see cref="TenantId"/> into a collision-free filesystem-safe path segment.
    /// </summary>
    public static string EscapeTenantKey(TenantId tenantId)
    {
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        return ObjectStoreKeyUtility.EscapeTenantSegment(tenantId.Value);
    }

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
        EnsureExistingPathChainSafe(finalPath);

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
                reservedBytes += await ReserveWriteCapacityAsync(initialHint, excludedBytes: 0, ct).ConfigureAwait(false);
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
                        reservedBytes += await ReserveWriteCapacityAsync(totalBytes - reservedBytes, excludedBytes: 0, ct).ConfigureAwait(false);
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
                oldLengthBytes => CommitWriteCapacity(ref reservedBytes, totalBytes - oldLengthBytes),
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
    public async ValueTask<Stream> OpenReadAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        (string normalizedBucket, string normalizedKey, string finalPath) = ResolveSafeObjectPath(bucket, key);
        EnsureExistingPathChainSafe(finalPath);

        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!TryResolveLiveObjectLocked(finalPath, out string? blobPath, out _) || blobPath is null)
            {
                throw new FileNotFoundException($"Object '{bucket}/{key}' does not exist.", finalPath);
            }

            EnsureExistingPathChainSafe(blobPath);
            return new FileStream(
                blobPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read | FileShare.Delete,
                _options.StreamBufferSizeBytes,
                FileOptions.Asynchronous | FileOptions.SequentialScan);
        }
        finally
        {
            keyLock.Release();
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
        EnsureExistingPathChainSafe(finalPath);

        Microsoft.Win32.SafeHandles.SafeFileHandle? handle = null;
        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!TryResolveLiveObjectLocked(finalPath, out string? blobPath, out _) || blobPath is null)
            {
                throw new FileNotFoundException($"Object '{bucket}/{key}' does not exist.", finalPath);
            }

            EnsureExistingPathChainSafe(blobPath);

            if (destination.IsEmpty)
            {
                return 0;
            }

            handle = File.OpenHandle(
                blobPath,
                FileMode.Open,
                FileAccess.Read,
                FileShare.Read | FileShare.Delete,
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
        EnsureExistingPathChainSafe(finalPath);

        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (!TryResolveLiveObjectLocked(finalPath, out string? blobPath, out SidecarMetadataDto? dto) ||
                blobPath is null)
            {
                return null;
            }

            EnsureExistingPathChainSafe(blobPath);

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
        EnsureExistingPathChainSafe(finalPath);
        string sidecarPath = finalPath + SidecarSuffix;

        SemaphoreSlim keyLock = GetKeyLock(normalizedBucket, normalizedKey);
        await keyLock.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            bool existed = TryResolveLiveObjectLocked(finalPath, out string? blobPath, out SidecarMetadataDto? sidecar);
            long removedBytes = 0;
            if (existed)
            {
                removedBytes = GetBlobSizeSafe(blobPath, sidecar);
            }

            bool sidecarExisted = File.Exists(sidecarPath);
            TryDeleteFile(sidecarPath);
            if (blobPath is not null)
            {
                TryDeleteFile(blobPath);
            }

            if (File.Exists(finalPath))
            {
                if (!existed)
                {
                    removedBytes += GetFileLengthSafe(finalPath);
                }

                TryDeleteFile(finalPath);
                existed = true;
            }

            if (removedBytes > 0)
            {
                AdjustTrackedCommittedBytes(-removedBytes);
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
        (string normalizedBucket, string normalizedKey, string finalPath) = ResolveSafeObjectPath(bucket, key);
        EnsureExistingPathChainSafe(finalPath);

        string uploadId = Guid.NewGuid().ToString("N");
        string sessionDir = ResolveUploadStagingDir(uploadId);
        EnsureDirectoryChainSafe(sessionDir);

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
        lock (session.StateLock)
        {
            if (session.State != MultipartSessionState.Uploading)
            {
                throw new InvalidOperationException(
                    $"Multipart upload '{handle.UploadId}' is no longer accepting parts (state={session.State}).");
            }

            session.ActiveUploads++;
        }

        long hint = content.CanSeek ? Math.Max(0, content.Length - content.Position) : 0;
        long reservedBytes = 0;

        string partFile = Path.Combine(session.DirectoryPath, $"part-{partNumber:D8}.part");
        string tmpPartFile = $"{partFile}.{Guid.NewGuid():N}.tmp";
        byte[] buffer = ArrayPool<byte>.Shared.Rent(_options.StreamBufferSizeBytes);

        try
        {
            if (hint > 0)
            {
                reservedBytes += await ReserveWriteCapacityAsync(hint, excludedBytes: 0, ct).ConfigureAwait(false);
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
                        reservedBytes += await ReserveWriteCapacityAsync(length - reservedBytes, excludedBytes: 0, ct).ConfigureAwait(false);
                    }

                    sha.AppendData(buffer.AsSpan(0, read));
                    await fs.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
                }

                fs.Flush(flushToDisk: true);
                Span<byte> hash = stackalloc byte[32];
                sha.GetHashAndReset(hash);
                partDigest = AssetId.FromHashBytes(hash);
            }

            string etag = $"\"{partDigest.Value}\"";
            lock (session.StateLock)
            {
                if (session.State != MultipartSessionState.Uploading)
                {
                    throw new InvalidOperationException(
                        $"Multipart upload '{handle.UploadId}' transitioned to {session.State} while uploading part {partNumber}.");
                }

                long previousPartLength = session.Parts.TryGetValue(partNumber, out var existingPart) ? existingPart.Length : 0;
                File.Move(tmpPartFile, partFile, overwrite: true);
                long delta = length - previousPartLength;
                session.Parts[partNumber] = (partFile, etag, length);
                session.TrackedPartsBytes = Math.Max(0, session.TrackedPartsBytes + delta);
                CommitWriteCapacity(ref reservedBytes, delta);
            }

            return new UploadedPart(partNumber, etag, length);
        }
        finally
        {
            lock (session.StateLock)
            {
                session.ActiveUploads = Math.Max(0, session.ActiveUploads - 1);
            }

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
        EnsureExistingPathChainSafe(finalPath);

        List<UploadedPart> ordered = [.. parts.OrderBy(static p => p.PartNumber)];
        long expectedTotal = ordered.Sum(static p => p.LengthBytes);
        long sessionPartsBytes;
        Dictionary<int, (string FilePath, string ETag, long Length)> partsSnapshot;
        lock (session.StateLock)
        {
            if (session.State != MultipartSessionState.Uploading)
            {
                throw new InvalidOperationException(
                    $"Multipart upload '{handle.UploadId}' cannot be completed in state {session.State}.");
            }

            if (session.ActiveUploads > 0)
            {
                throw new InvalidOperationException(
                    $"Multipart upload '{handle.UploadId}' still has {session.ActiveUploads} active part upload(s) in flight.");
            }

            session.State = MultipartSessionState.Completing;
            sessionPartsBytes = session.TrackedPartsBytes;
            partsSnapshot = new Dictionary<int, (string FilePath, string ETag, long Length)>(session.Parts);
        }

        long reservedBytes = 0;
        bool committed = false;

        string stagingFile = Path.Combine(_stagingPath, $"{Guid.NewGuid():N}.part");
        byte[] buffer = ArrayPool<byte>.Shared.Rent(_options.StreamBufferSizeBytes);

        try
        {
            if (expectedTotal > 0)
            {
                reservedBytes += await ReserveWriteCapacityAsync(expectedTotal, excludedBytes: sessionPartsBytes, ct).ConfigureAwait(false);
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
                    if (!partsSnapshot.TryGetValue(expectedPart.PartNumber, out var recorded) ||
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
                            reservedBytes += await ReserveWriteCapacityAsync(actualTotal - reservedBytes, excludedBytes: sessionPartsBytes, ct).ConfigureAwait(false);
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
                oldLengthBytes =>
                {
                    CommitWriteCapacity(ref reservedBytes, actualTotal - oldLengthBytes - sessionPartsBytes);
                    committed = true;
                },
                ct).ConfigureAwait(false);

            lock (session.StateLock)
            {
                session.State = MultipartSessionState.Completed;
                session.TrackedPartsBytes = 0;
            }

            _activeMultiparts.TryRemove(handle.UploadId, out _);
            TryDeleteDirectory(session.DirectoryPath);
            return metadata;
        }
        finally
        {
            if (!committed)
            {
                lock (session.StateLock)
                {
                    if (session.State == MultipartSessionState.Completing)
                    {
                        session.State = MultipartSessionState.Uploading;
                    }
                }
            }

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
        if (_activeMultiparts.TryGetValue(handle.UploadId, out MultipartSession? session))
        {
            long sessionBytes = 0;
            bool shouldCleanup = false;
            lock (session.StateLock)
            {
                if (session.State == MultipartSessionState.Uploading)
                {
                    session.State = MultipartSessionState.Aborted;
                    sessionBytes = session.TrackedPartsBytes;
                    session.TrackedPartsBytes = 0;
                    shouldCleanup = true;
                }
                else if (session.State == MultipartSessionState.Completing)
                {
                    throw new InvalidOperationException(
                        $"Cannot abort multipart upload '{handle.UploadId}' while completion is in progress.");
                }
            }

            if (shouldCleanup)
            {
                _activeMultiparts.TryRemove(handle.UploadId, out _);
                TryDeleteDirectory(session.DirectoryPath);
                if (sessionBytes > 0)
                {
                    AdjustTrackedCommittedBytes(-sessionBytes);
                }
            }
        }
        else
        {
            long dirBytes = SumDirectoryFileBytesSafe(canonicalDir);
            TryDeleteDirectory(canonicalDir);
            if (dirBytes > 0)
            {
                AdjustTrackedCommittedBytes(-dirBytes);
            }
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

        if (!Directory.Exists(_stagingPath) || IsReparsePoint(_stagingPath))
        {
            return ValueTask.FromResult(0);
        }

        DateTimeOffset cutoff = _options.TimeProvider.GetUtcNow() - gracePeriod;
        int removed = 0;

        foreach (string file in Directory.EnumerateFiles(_stagingPath))
        {
            ct.ThrowIfCancellationRequested();
            if (IsReparsePoint(file))
            {
                continue;
            }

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
            if (IsReparsePoint(dir))
            {
                continue;
            }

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
                long orphanDirBytes = SumDirectoryFileBytesSafe(dir);
                TryDeleteDirectory(dir);
                if (orphanDirBytes > 0)
                {
                    AdjustTrackedCommittedBytes(-orphanDirBytes);
                }

                removed++;
            }
        }

        return ValueTask.FromResult(removed);
    }

    /// <summary>
    /// Resolves and validates a bucket/key pair strictly inside <see cref="RootPath"/>.
    /// Rejects path traversal (<c>..</c>), null bytes, rooted paths, Windows reserved device names,
    /// symlink/junction reparse points, and directory escapes, with bijective collision-free segment escaping.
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
        Action<long>? onCommittedWithOldLength,
        CancellationToken ct)
    {
        string parentDir = Path.GetDirectoryName(finalPath)
            ?? throw new InvalidOperationException($"Target path '{finalPath}' has no parent directory.");
        EnsureDirectoryChainSafe(parentDir);

        string baseName = Path.GetFileName(finalPath);
        string versionToken = Guid.NewGuid().ToString("N");
        string blobFileName = $"{baseName}.v.{versionToken}.blob";
        string newBlobPath = Path.Combine(parentDir, blobFileName);
        string metaPath = finalPath + SidecarSuffix;
        string metaTempPath = $"{metaPath}.{versionToken}.tmp";

        if (Path.Exists(metaPath) && IsReparsePoint(metaPath))
        {
            throw new UnauthorizedAccessException($"Metadata sidecar path '{metaPath}' is a forbidden reparse point.");
        }

        if (Path.Exists(finalPath) && IsReparsePoint(finalPath))
        {
            throw new UnauthorizedAccessException($"Target object path '{finalPath}' is a forbidden reparse point.");
        }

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
                bool existed = TryResolveLiveObjectLocked(finalPath, out string? oldBlobPath, out SidecarMetadataDto? oldSidecar);
                if (!overwrite && existed)
                {
                    throw new IOException($"Object '{bucket}/{key}' already exists (ConditionalCreate failed).");
                }

                long oldLengthBytes = existed ? GetBlobSizeSafe(oldBlobPath, oldSidecar) : 0;

                BeforeMetadataPublishHook?.Invoke(metaPath);

                // On Windows, File.Move onto an existing directory throws UnauthorizedAccessException instead of POSIX IOException.
                if (Directory.Exists(metaPath) || Directory.Exists(finalPath))
                {
                    throw new IOException(
                        $"Cannot publish object '{bucket}/{key}': destination path conflicts with an existing directory.");
                }

                // SINGLE ATOMIC COMMIT: update the metadata pointer to the new immutable versioned blob.
                MoveFileOverwriteWithWindowsRetry(metaTempPath, metaPath, finalPath, bucket, key);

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

                onCommittedWithOldLength?.Invoke(oldLengthBytes);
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
        if (File.Exists(sidecarPath) && !IsReparsePoint(sidecarPath))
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
                        if (IsPathInsideRoot(candidate) && File.Exists(candidate) && !IsReparsePoint(candidate))
                        {
                            blobPath = candidate;
                            sidecar = dto;
                            return true;
                        }

                        blobPath = null;
                        sidecar = null;
                        return false;
                    }

                    if (File.Exists(finalPath) && !IsReparsePoint(finalPath))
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

        if (File.Exists(finalPath) && !IsReparsePoint(finalPath))
        {
            blobPath = finalPath;
            sidecar = null;
            return true;
        }

        blobPath = null;
        sidecar = null;
        return false;
    }

    private ValueTask<long> ReserveWriteCapacityAsync(long additionalBytes, long excludedBytes, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        if (additionalBytes <= 0 || (_options.MaxDiskUsageBytes is null && _options.MinFreeSpaceBytes is null))
        {
            return ValueTask.FromResult(0L);
        }

        lock (_quotaLock)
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
                // O(1) incremental byte tracking — zero SearchOption.AllDirectories walk inside _quotaLock!
                long currentUsage = Math.Max(0, _trackedCommittedBytes - Math.Max(0, excludedBytes));
                if (currentUsage + inFlight + additionalBytes > maxUsage)
                {
                    throw new IOException(
                        $"LocalObjectStore disk ceiling exceeded under '{_rootPath}': current={currentUsage}, reserved={inFlight}, requested={additionalBytes}, ceiling={maxUsage}.");
                }
            }

            _reservedInFlightBytes = inFlight + additionalBytes;
            return ValueTask.FromResult(additionalBytes);
        }
    }

    private void CommitWriteCapacity(ref long reservedBytes, long committedDeltaBytes)
    {
        long toRelease = reservedBytes;
        reservedBytes = 0;

        lock (_quotaLock)
        {
            if (committedDeltaBytes != 0)
            {
                _trackedCommittedBytes = Math.Max(0, _trackedCommittedBytes + committedDeltaBytes);
            }

            if (toRelease > 0)
            {
                _reservedInFlightBytes = Math.Max(0, _reservedInFlightBytes - toRelease);
            }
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
        lock (_quotaLock)
        {
            _reservedInFlightBytes = Math.Max(0, _reservedInFlightBytes - toRelease);
        }
    }

    private void AdjustTrackedCommittedBytes(long deltaBytes)
    {
        if (deltaBytes == 0)
        {
            return;
        }

        lock (_quotaLock)
        {
            _trackedCommittedBytes = Math.Max(0, _trackedCommittedBytes + deltaBytes);
        }
    }

    private long ComputeInitialDirectoryUsageBytes(string dirPath)
    {
        Interlocked.Increment(ref _directoryUsageWalks);
        if (!Directory.Exists(dirPath))
        {
            return 0;
        }

        long total = 0;
        Stack<string> pending = new();
        pending.Push(dirPath.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar));

        while (pending.Count > 0)
        {
            string current = pending.Pop();
            IEnumerable<string> subDirs;
            IEnumerable<string> files;
            try
            {
                subDirs = Directory.EnumerateDirectories(current, "*", SearchOption.TopDirectoryOnly);
                files = Directory.EnumerateFiles(current, "*", SearchOption.TopDirectoryOnly);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                continue;
            }

            foreach (string subDir in subDirs)
            {
                if (!IsReparsePoint(subDir))
                {
                    pending.Push(subDir);
                }
            }

            foreach (string file in files)
            {
                if (IsReparsePoint(file) ||
                    file.EndsWith(SidecarSuffix, StringComparison.Ordinal) ||
                    file.EndsWith(".meta.part", StringComparison.Ordinal) ||
                    file.EndsWith(".tmp", StringComparison.Ordinal))
                {
                    continue;
                }

                // Active top-level staging .part files are ephemeral in-flight buffers.
                if (file.StartsWith(_stagingPathWithSeparator, PathComparison))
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
                    continue;
                }

                total += GetFileLengthSafe(file);
            }
        }

        return total;
    }

    private static long SumDirectoryFileBytesSafe(string dirPath)
    {
        if (!Directory.Exists(dirPath) || IsReparsePoint(dirPath))
        {
            return 0;
        }

        long total = 0;
        try
        {
            foreach (string file in Directory.EnumerateFiles(dirPath, "*", SearchOption.TopDirectoryOnly))
            {
                if (!IsReparsePoint(file) && !file.EndsWith(".tmp", StringComparison.Ordinal))
                {
                    total += GetFileLengthSafe(file);
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
        }

        return total;
    }

    private static long GetBlobSizeSafe(string? blobPath, SidecarMetadataDto? sidecar)
    {
        if (sidecar is not null && sidecar.LengthBytes >= 0)
        {
            return sidecar.LengthBytes;
        }

        return blobPath is null ? 0 : GetFileLengthSafe(blobPath);
    }

    private static long GetFileLengthSafe(string filePath)
    {
        try
        {
            FileInfo info = new(filePath);
            return info.Exists ? info.Length : 0;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return 0;
        }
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
        if (!File.Exists(sidecarPath) || IsReparsePoint(sidecarPath))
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
        ValidateSingleSegmentStrict(normalizedBucket, nameof(bucket));

        string normalizedKey = key.Trim().Replace('\\', '/').TrimStart('/');
        string[] keySegments = normalizedKey.Split('/', StringSplitOptions.RemoveEmptyEntries);
        if (keySegments.Length == 0)
        {
            throw new ArgumentException("Object key cannot be empty.", nameof(key));
        }

        string[] escapedFsSegments = new string[keySegments.Length];
        for (int i = 0; i < keySegments.Length; i++)
        {
            string seg = keySegments[i];
            ValidateSingleSegmentStrict(seg, nameof(key));
            escapedFsSegments[i] = ObjectStoreKeyUtility.EscapeFilesystemSegmentBijective(seg);
        }

        string escapedBucket = ObjectStoreKeyUtility.EscapeFilesystemSegmentBijective(normalizedBucket);
        string candidate = Path.GetFullPath(Path.Combine(_rootPath, escapedBucket, Path.Combine(escapedFsSegments)));
        if (!IsPathInsideRoot(candidate))
        {
            throw new UnauthorizedAccessException($"Resolved path for '{bucket}/{key}' escapes LocalObjectStore jail '{_rootPath}'.");
        }

        return (normalizedBucket, string.Join('/', keySegments), candidate);
    }

    private void EnsureDirectoryChainSafe(string targetDirectory)
    {
        string fullDir = Path.GetFullPath(targetDirectory);
        if (!fullDir.StartsWith(_rootPath, PathComparison) &&
            !string.Equals(fullDir, _rootDirTrimmed, PathComparison))
        {
            throw new UnauthorizedAccessException($"Directory '{targetDirectory}' escapes LocalObjectStore jail '{_rootPath}'.");
        }

        if (IsReparsePoint(_rootDirTrimmed))
        {
            throw new UnauthorizedAccessException($"LocalObjectStore RootDirectory '{_rootDirTrimmed}' is a forbidden reparse point.");
        }

        string relative = Path.GetRelativePath(_rootDirTrimmed, fullDir);
        if (relative == ".")
        {
            return;
        }

        string current = _rootDirTrimmed;
        foreach (string segment in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            if (ObjectStoreKeyUtility.IsWindowsReservedSegment(segment))
            {
                throw new UnauthorizedAccessException($"Windows reserved device name '{segment}' is forbidden.");
            }

            current = Path.Combine(current, segment);
            if (IsReparsePoint(current))
            {
                throw new UnauthorizedAccessException(
                    $"Forbidden symlink or NTFS junction reparse point detected at segment '{segment}'.");
            }

            if (!Path.Exists(current))
            {
                Directory.CreateDirectory(current);
            }
        }
    }

    private void EnsureExistingPathChainSafe(string fullTargetPath)
    {
        if (IsReparsePoint(_rootDirTrimmed))
        {
            throw new UnauthorizedAccessException($"LocalObjectStore RootDirectory '{_rootDirTrimmed}' is a forbidden reparse point.");
        }

        string canonical = Path.GetFullPath(fullTargetPath);
        if (!canonical.StartsWith(_rootPath, PathComparison))
        {
            throw new UnauthorizedAccessException($"Path '{fullTargetPath}' escapes LocalObjectStore jail '{_rootPath}'.");
        }

        string relative = Path.GetRelativePath(_rootDirTrimmed, canonical);
        string current = _rootDirTrimmed;
        foreach (string segment in relative.Split([Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar], StringSplitOptions.RemoveEmptyEntries))
        {
            current = Path.Combine(current, segment);
            if (IsReparsePoint(current))
            {
                throw new UnauthorizedAccessException(
                    $"Forbidden symlink or NTFS junction reparse point detected along path segment '{segment}'.");
            }

            if (!Path.Exists(current))
            {
                break;
            }
        }
    }

    private static void MoveFileOverwriteWithWindowsRetry(
        string sourcePath,
        string destPath,
        string finalPath,
        string bucket,
        string key)
    {
        const int maxAttempts = 8;
        for (int attempt = 1; attempt <= maxAttempts; attempt++)
        {
            try
            {
                File.Move(sourcePath, destPath, overwrite: true);
                return;
            }
            catch (UnauthorizedAccessException ex)
            {
                if (Directory.Exists(destPath) || Directory.Exists(finalPath))
                {
                    throw new IOException(
                        $"Cannot publish object '{bucket}/{key}': destination path conflicts with an existing directory.",
                        ex);
                }

                if (!OperatingSystem.IsWindows() || attempt == maxAttempts)
                {
                    throw;
                }

                Thread.Sleep(attempt * 5);
            }
            catch (IOException) when (OperatingSystem.IsWindows() && attempt < maxAttempts && !Directory.Exists(destPath) && !Directory.Exists(finalPath))
            {
                Thread.Sleep(attempt * 5);
            }
        }
    }

    private static bool IsReparsePoint(string path)
    {
        try
        {
            return (File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0;
        }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            // On Unix, GetAttributes/stat fails with ENOENT on dangling symlinks; check LinkTarget (lstat).
            if (!OperatingSystem.IsWindows())
            {
                try
                {
                    if (new FileInfo(path).LinkTarget is not null || new DirectoryInfo(path).LinkTarget is not null)
                    {
                        return true;
                    }
                }
                catch (Exception linkEx) when (linkEx is FileNotFoundException or DirectoryNotFoundException or IOException or UnauthorizedAccessException)
                {
                }
            }

            return false;
        }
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
        string trimmed = uploadId.Trim();
        ValidateSingleSegmentStrict(trimmed, nameof(uploadId));

        if (IsReparsePoint(_stagingPath))
        {
            throw new UnauthorizedAccessException("LocalObjectStore staging root is a forbidden reparse point.");
        }

        string canonical = Path.GetFullPath(Path.Combine(_stagingPath, $"mp-{trimmed}"));
        if (!canonical.StartsWith(_stagingPathWithSeparator, PathComparison))
        {
            throw new UnauthorizedAccessException($"Multipart upload '{uploadId}' escapes staging jail '{_stagingPath}'.");
        }

        if (IsReparsePoint(canonical))
        {
            throw new UnauthorizedAccessException($"Multipart upload directory for '{uploadId}' is a forbidden reparse point.");
        }

        return canonical;
    }

    private bool IsPathInsideRoot(string candidatePath)
    {
        string canonical = Path.GetFullPath(candidatePath);
        return canonical.StartsWith(_rootPath, PathComparison);
    }

    private static void ValidateSingleSegmentStrict(string seg, string paramName)
    {
        if (seg is "." or "..")
        {
            throw new UnauthorizedAccessException($"Unsafe path traversal segment '{seg}' in {paramName}.");
        }

        if (seg.AsSpan().IndexOfAny(ForbiddenSegmentChars) >= 0)
        {
            throw new UnauthorizedAccessException($"Forbidden character in segment '{seg}' of {paramName}.");
        }

        for (int i = 0; i < seg.Length; i++)
        {
            if (char.IsControl(seg[i]))
            {
                throw new UnauthorizedAccessException($"Control character detected in segment of {paramName}.");
            }
        }

        if (seg.EndsWith('.') || seg.EndsWith(' '))
        {
            throw new UnauthorizedAccessException($"Segment '{seg}' in {paramName} must not end with a dot or space.");
        }

        if (ObjectStoreKeyUtility.IsWindowsReservedSegment(seg))
        {
            throw new UnauthorizedAccessException($"Windows reserved device name '{seg}' is forbidden in {paramName}.");
        }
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
            throw new UnauthorizedAccessException($"Directory separators are forbidden in {paramName} '{value}'.");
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

    private enum MultipartSessionState
    {
        Uploading = 0,
        Completing = 1,
        Completed = 2,
        Aborted = 3,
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
        public Lock StateLock { get; } = new();
        public MultipartSessionState State { get; set; } = MultipartSessionState.Uploading;
        public int ActiveUploads { get; set; }
        public long TrackedPartsBytes { get; set; }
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
