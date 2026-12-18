using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Storage.Local;

/// <summary>
/// Configuration options for <see cref="LocalSegmentStore"/>.
/// </summary>
public sealed class LocalSegmentStoreOptions
{
    /// <summary>
    /// Gets the root directory storing sealed segments, staging files, and atomic manifests.
    /// </summary>
    public required string RootDirectory { get; init; }

    /// <summary>
    /// Gets an optional maximum total disk usage ceiling in bytes across committed and staging segments.
    /// </summary>
    public long? MaxDiskUsageBytes { get; init; }

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps and orphan cleanup grace periods.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Hardened local NVMe/filesystem <see cref="ISegmentStore"/> managing staging <c>.seg.tmp</c> append files,
/// <c>Flush(flushToDisk: true)</c> + SHA-256 verification on seal to immutable <c>.seg</c>,
/// <see cref="RandomAccess"/> range reads, and atomic temp-rename <c>.manifest.json</c> publication
/// (<c>TECHNICAL-SPEC.md</c> §7.3, <c>R11</c>, <c>R16</c>).
/// </summary>
public sealed class LocalSegmentStore : ISegmentStore, IDisposable
{
    private readonly LocalSegmentStoreOptions _options;
    private readonly string _rootPath;
    private readonly string _stagingDir;
    private readonly string _segmentsDir;
    private readonly string _manifestsDir;
    private readonly SemaphoreSlim[] _segmentLockStripes = Enumerable.Range(0, 64).Select(static _ => new SemaphoreSlim(1, 1)).ToArray();
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="LocalSegmentStore"/>.
    /// </summary>
    public LocalSegmentStore(LocalSegmentStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.RootDirectory);

        _options = options;
        _rootPath = Path.GetFullPath(options.RootDirectory);
        _stagingDir = Path.Combine(_rootPath, ".staging");
        _segmentsDir = Path.Combine(_rootPath, "segments");
        _manifestsDir = Path.Combine(_rootPath, "manifests");

        Directory.CreateDirectory(_rootPath);
        Directory.CreateDirectory(_stagingDir);
        Directory.CreateDirectory(_segmentsDir);
        Directory.CreateDirectory(_manifestsDir);
    }

    /// <summary>
    /// Gets the root directory path.
    /// </summary>
    public string RootPath => _rootPath;

    /// <summary>
    /// Returns the object/file key relative to <see cref="RootPath"/> for a sealed segment.
    /// </summary>
    public static string GetSegmentObjectKey(SegmentId segmentId) =>
        $"segments/seg-{segmentId.Value.ToString(CultureInfo.InvariantCulture)}.seg";

    /// <inheritdoc />
    public async ValueTask<long> AppendAsync(
        SegmentId segmentId,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ct.ThrowIfCancellationRequested();

        SemaphoreSlim gate = GetSegmentLock(segmentId);
        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_options.MaxDiskUsageBytes is long maxBytes)
            {
                long used = ComputeDirectoryBytes(_rootPath);
                if (used + payload.Length > maxBytes)
                {
                    throw new IOException(
                        $"LocalSegmentStore disk ceiling exceeded: current={used}, append={payload.Length}, ceiling={maxBytes}.");
                }
            }

            string tmpPath = GetStagingSegmentPath(segmentId);
            await using FileStream fs = new(
                tmpPath,
                FileMode.OpenOrCreate,
                FileAccess.Write,
                FileShare.None,
                64 * 1024,
                FileOptions.Asynchronous);

            long offset = fs.Length;
            fs.Seek(offset, SeekOrigin.Begin);
            await fs.WriteAsync(payload, ct).ConfigureAwait(false);
            fs.Flush(flushToDisk: true);
            return offset;
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifest> SealAsync(
        SegmentId segmentId,
        long recordCount,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(recordCount);

        SemaphoreSlim gate = GetSegmentLock(segmentId);
        await gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            string tmpPath = GetStagingSegmentPath(segmentId);
            string sealedPath = GetSealedSegmentPath(segmentId);

            if (!File.Exists(tmpPath))
            {
                throw new FileNotFoundException($"Staging segment '{segmentId}' does not exist.", tmpPath);
            }

            long byteLength;
            AssetId checksum;
            await using (FileStream fs = new(
                tmpPath,
                FileMode.Open,
                FileAccess.ReadWrite,
                FileShare.None,
                64 * 1024,
                FileOptions.Asynchronous))
            {
                fs.Flush(flushToDisk: true);
                byteLength = fs.Length;
                fs.Seek(0, SeekOrigin.Begin);
                byte[] hash = await SHA256.HashDataAsync(fs, ct).ConfigureAwait(false);
                checksum = AssetId.FromHashBytes(hash);
            }

            File.Move(tmpPath, sealedPath, overwrite: true);

            return new SegmentManifest(
                segmentId,
                Version: 1,
                RecordCount: recordCount,
                ByteLength: byteLength,
                Checksum: checksum,
                SealedAtUtc: _options.TimeProvider.GetUtcNow());
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> ReadRangeAsync(
        SegmentId segmentId,
        long offset,
        Memory<byte> destination,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);

        string sealedPath = GetSealedSegmentPath(segmentId);
        if (!File.Exists(sealedPath))
        {
            throw new FileNotFoundException($"Sealed segment '{segmentId}' does not exist.", sealedPath);
        }

        if (destination.IsEmpty)
        {
            return 0;
        }

        using var handle = File.OpenHandle(
            sealedPath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            FileOptions.RandomAccess);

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

    /// <inheritdoc />
    public async ValueTask PublishManifestAsync(
        SegmentManifest manifest,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(manifest);

        string sealedPath = GetSealedSegmentPath(manifest.SegmentId);
        if (!File.Exists(sealedPath))
        {
            throw new FileNotFoundException(
                $"Cannot publish manifest before sealed segment '{manifest.SegmentId}' exists.",
                sealedPath);
        }

        string tmpManifestPath = Path.Combine(
            _stagingDir,
            $"seg-{manifest.SegmentId.Value.ToString(CultureInfo.InvariantCulture)}.{Guid.NewGuid():N}.manifest.tmp");
        string finalManifestPath = GetManifestPath(manifest.SegmentId);

        ManifestDto dto = new(
            manifest.SegmentId.Value,
            manifest.Version,
            manifest.RecordCount,
            manifest.ByteLength,
            manifest.Checksum.Value,
            manifest.SealedAtUtc);

        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(dto);
        try
        {
            await using (FileStream fs = new(
                tmpManifestPath,
                FileMode.CreateNew,
                FileAccess.Write,
                FileShare.None,
                4096,
                FileOptions.Asynchronous))
            {
                await fs.WriteAsync(bytes, ct).ConfigureAwait(false);
                fs.Flush(flushToDisk: true);
            }

            File.Move(tmpManifestPath, finalManifestPath, overwrite: true);
        }
        finally
        {
            if (File.Exists(tmpManifestPath))
            {
                File.Delete(tmpManifestPath);
            }
        }
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifest?> RecoverManifestAsync(
        SegmentId segmentId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        string manifestPath = GetManifestPath(segmentId);
        if (!File.Exists(manifestPath))
        {
            return null;
        }

        byte[] bytes = await File.ReadAllBytesAsync(manifestPath, ct).ConfigureAwait(false);
        ManifestDto? dto = JsonSerializer.Deserialize<ManifestDto>(bytes);
        if (dto is null)
        {
            return null;
        }

        return new SegmentManifest(
            new SegmentId(dto.SegmentId),
            dto.Version,
            dto.RecordCount,
            dto.ByteLength,
            new AssetId(dto.Checksum),
            dto.SealedAtUtc);
    }

    /// <summary>
    /// Deletes a retired segment file and its manifest after active readers drain (<c>R16</c>).
    /// </summary>
    public ValueTask<bool> DeleteSegmentAsync(SegmentId segmentId, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ct.ThrowIfCancellationRequested();

        bool deleted = false;
        string sealedPath = GetSealedSegmentPath(segmentId);
        if (File.Exists(sealedPath))
        {
            File.Delete(sealedPath);
            deleted = true;
        }

        string manifestPath = GetManifestPath(segmentId);
        if (File.Exists(manifestPath))
        {
            File.Delete(manifestPath);
            deleted = true;
        }

        return ValueTask.FromResult(deleted);
    }

    /// <summary>
    /// Sweeps expired unsealed <c>.seg.tmp</c> or orphan sealed segments without committed manifests.
    /// </summary>
    public ValueTask<int> CleanupOrphanStagingAsync(
        TimeSpan gracePeriod,
        IReadOnlySet<SegmentId>? committedSegments = null,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (gracePeriod < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(gracePeriod), "Grace period cannot be negative.");
        }

        ct.ThrowIfCancellationRequested();

        DateTimeOffset cutoff = _options.TimeProvider.GetUtcNow() - gracePeriod;
        int removed = 0;

        foreach (string file in Directory.EnumerateFiles(_stagingDir))
        {
            ct.ThrowIfCancellationRequested();
            FileInfo info = new(file);
            if (info.LastWriteTimeUtc <= cutoff.UtcDateTime)
            {
                File.Delete(file);
                removed++;
            }
        }

        if (committedSegments is not null)
        {
            foreach (string file in Directory.EnumerateFiles(_segmentsDir, "seg-*.seg"))
            {
                ct.ThrowIfCancellationRequested();
                string name = Path.GetFileNameWithoutExtension(file);
                if (name.StartsWith("seg-", StringComparison.Ordinal) &&
                    long.TryParse(name[4..], NumberStyles.None, CultureInfo.InvariantCulture, out long rawId) &&
                    rawId > 0)
                {
                    SegmentId segId = new(rawId);
                    if (!committedSegments.Contains(segId))
                    {
                        FileInfo info = new(file);
                        if (info.LastWriteTimeUtc <= cutoff.UtcDateTime)
                        {
                            File.Delete(file);
                            string manifestPath = GetManifestPath(segId);
                            if (File.Exists(manifestPath))
                            {
                                File.Delete(manifestPath);
                            }

                            removed++;
                        }
                    }
                }
            }
        }

        return ValueTask.FromResult(removed);
    }

    /// <summary>
    /// Computes the full-file SHA-256 checksum of an existing sealed segment.
    /// </summary>
    public async ValueTask<AssetId> VerifySegmentChecksumAsync(SegmentId segmentId, CancellationToken ct = default)
    {
        string sealedPath = GetSealedSegmentPath(segmentId);
        await using FileStream fs = new(sealedPath, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024, FileOptions.Asynchronous);
        byte[] hash = await SHA256.HashDataAsync(fs, ct).ConfigureAwait(false);
        return AssetId.FromHashBytes(hash);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (SemaphoreSlim gate in _segmentLockStripes)
        {
            gate.Dispose();
        }
    }

    private SemaphoreSlim GetSegmentLock(SegmentId segmentId) =>
        _segmentLockStripes[(int)((ulong)segmentId.Value & 63)];

    private string GetStagingSegmentPath(SegmentId segmentId) =>
        Path.Combine(_stagingDir, $"seg-{segmentId.Value.ToString(CultureInfo.InvariantCulture)}.seg.tmp");

    private string GetSealedSegmentPath(SegmentId segmentId) =>
        Path.Combine(_segmentsDir, $"seg-{segmentId.Value.ToString(CultureInfo.InvariantCulture)}.seg");

    private string GetManifestPath(SegmentId segmentId) =>
        Path.Combine(_manifestsDir, $"seg-{segmentId.Value.ToString(CultureInfo.InvariantCulture)}.manifest.json");

    private static long ComputeDirectoryBytes(string root)
    {
        long total = 0;
        foreach (string file in Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories))
        {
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

    private sealed record ManifestDto(
        long SegmentId,
        int Version,
        long RecordCount,
        long ByteLength,
        string Checksum,
        DateTimeOffset SealedAtUtc);
}
