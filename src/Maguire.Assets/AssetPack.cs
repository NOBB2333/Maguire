using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.Security.Cryptography;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Assets;

/// <summary>
/// Per-item compression codec used inside an immutable small-object asset pack (<c>TECHNICAL-SPEC.md</c> §12.5.1).
/// </summary>
public enum AssetPackCodec : byte
{
    /// <summary>
    /// Uncompressed raw item bytes.
    /// </summary>
    Raw = 0,

    /// <summary>
    /// Per-item Brotli compressed bytes (randomly readable via <c>IObjectStore.GetRangeAsync</c> without decompressing the pack).
    /// </summary>
    Brotli = 1,
}

/// <summary>
/// Exact byte-offset descriptor for a single immutable item stored inside a sealed asset pack.
/// </summary>
/// <param name="KeyId">Caller-assigned item key identifier within the pack.</param>
/// <param name="PackBucket">Object store bucket holding the sealed pack.</param>
/// <param name="PackKey">Tenant-namespaced object key of the sealed pack.</param>
/// <param name="Offset">Exact byte offset inside the pack object.</param>
/// <param name="StoredLength">Stored (possibly compressed) byte length to read via Range GET.</param>
/// <param name="UncompressedLength">Original uncompressed item byte length.</param>
/// <param name="Digest">SHA-256 digest of the uncompressed item bytes.</param>
/// <param name="Codec">Compression codec applied to this single item.</param>
public sealed record AssetPackItemEntry(
    string KeyId,
    string PackBucket,
    string PackKey,
    long Offset,
    int StoredLength,
    int UncompressedLength,
    AssetId Digest,
    AssetPackCodec Codec);

/// <summary>
/// Immutable manifest produced when sealing an <see cref="AssetPackWriter"/>.
/// </summary>
/// <param name="PackId">Unique pack identifier.</param>
/// <param name="Bucket">Target bucket.</param>
/// <param name="PackKey">Tenant-namespaced pack object key.</param>
/// <param name="PackMetadata">Committed object metadata returned by <see cref="IObjectStore"/>.</param>
/// <param name="Entries">Ordered item entries with exact offsets and digests.</param>
public sealed record AssetPackManifest(
    string PackId,
    string Bucket,
    string PackKey,
    ObjectMetadata PackMetadata,
    IReadOnlyList<AssetPackItemEntry> Entries);

/// <summary>
/// Append-only writer packing multiple small immutable assets into a bounded pack (<c>64–256 MiB</c> configurable ceiling)
/// where every item is stored independently for zero-full-pack-decompression random Range reads (<c>TECHNICAL-SPEC.md</c> §12.5.1).
/// </summary>
public sealed class AssetPackWriter : IAsyncDisposable
{
    private const uint PackMagic = 0x4B50474D; // "MGPK"
    private const ushort PackVersion = 1;
    private const int HeaderSize = 16;

    private readonly IObjectStore _objectStore;
    private readonly TenantId _tenantId;
    private readonly string _bucket;
    private readonly string _packId;
    private readonly string _packKey;
    private readonly long _packCeilingBytes;
    private readonly string _tempFilePath;
    private readonly FileStream _stream;
    private readonly List<AssetPackItemEntry> _entries = [];
    private long _currentOffset;
    private bool _sealed;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="AssetPackWriter"/>.
    /// </summary>
    public AssetPackWriter(
        IObjectStore objectStore,
        TenantId tenantId,
        string bucket,
        string packId,
        long packCeilingBytes = 64L * 1024 * 1024)
    {
        ArgumentNullException.ThrowIfNull(objectStore);
        if (!tenantId.IsValid)
        {
            throw new ArgumentException("TenantId must be valid.", nameof(tenantId));
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(bucket);
        ArgumentException.ThrowIfNullOrWhiteSpace(packId);
        ArgumentOutOfRangeException.ThrowIfLessThan(packCeilingBytes, 1024);

        _objectStore = objectStore;
        _tenantId = tenantId;
        _bucket = bucket.Trim();
        _packId = packId.Trim();
        _packKey = $"{tenantId.Value}/packs/{_packId}.mgpk";
        _packCeilingBytes = packCeilingBytes;

        _tempFilePath = Path.Combine(Path.GetTempPath(), $"maguire-pack-{Guid.NewGuid():N}.tmp");
        _stream = new FileStream(
            _tempFilePath,
            FileMode.CreateNew,
            FileAccess.ReadWrite,
            FileShare.None,
            64 * 1024,
            FileOptions.Asynchronous);

        Span<byte> header = stackalloc byte[HeaderSize];
        BinaryPrimitives.WriteUInt32LittleEndian(header[0..4], PackMagic);
        BinaryPrimitives.WriteUInt16LittleEndian(header[4..6], PackVersion);
        header[6] = 0;
        header[7] = 0;
        BinaryPrimitives.WriteInt64LittleEndian(header[8..16], 0);
        _stream.Write(header);
        _currentOffset = HeaderSize;
    }

    /// <summary>
    /// Gets the current byte length accumulated in the pack.
    /// </summary>
    public long CurrentBytes => _currentOffset;

    /// <summary>
    /// Gets the number of items appended so far.
    /// </summary>
    public int ItemCount => _entries.Count;

    /// <summary>
    /// Appends an immutable small item to the pack, optionally compressing only that single item with Brotli.
    /// Returns <see langword="false"/> if adding this item would exceed <c>packCeilingBytes</c> (caller should seal and start a new pack).
    /// </summary>
    public async ValueTask<(bool Added, AssetPackItemEntry? Entry)> TryAddAsync(
        string keyId,
        ReadOnlyMemory<byte> rawPayload,
        bool compressWithBrotli = true,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_sealed)
        {
            throw new InvalidOperationException("Cannot add items to an already sealed AssetPackWriter.");
        }

        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        ct.ThrowIfCancellationRequested();

        AssetId digest = AssetId.FromContent(rawPayload.Span);
        AssetPackCodec codec = AssetPackCodec.Raw;
        ReadOnlyMemory<byte> storedSlice = rawPayload;
        byte[]? rentedCompressed = null;

        try
        {
            if (compressWithBrotli && rawPayload.Length >= 64)
            {
                int maxCompressed = BrotliEncoder.GetMaxCompressedLength(rawPayload.Length);
                rentedCompressed = ArrayPool<byte>.Shared.Rent(maxCompressed);
                if (BrotliEncoder.TryCompress(rawPayload.Span, rentedCompressed, out int written, quality: 5, window: 22) &&
                    written < rawPayload.Length)
                {
                    codec = AssetPackCodec.Brotli;
                    storedSlice = rentedCompressed.AsMemory(0, written);
                }
            }

            if (_currentOffset + storedSlice.Length > _packCeilingBytes)
            {
                return (false, null);
            }

            long itemOffset = _currentOffset;
            await _stream.WriteAsync(storedSlice, ct).ConfigureAwait(false);
            _currentOffset += storedSlice.Length;

            AssetPackItemEntry entry = new(
                keyId.Trim(),
                _bucket,
                _packKey,
                itemOffset,
                storedSlice.Length,
                rawPayload.Length,
                digest,
                codec);

            _entries.Add(entry);
            return (true, entry);
        }
        finally
        {
            if (rentedCompressed is not null)
            {
                ArrayPool<byte>.Shared.Return(rentedCompressed);
            }
        }
    }

    /// <summary>
    /// Flushes, computes full-pack SHA-256, uploads the immutable pack to <see cref="IObjectStore"/>, and returns its manifest.
    /// </summary>
    public async ValueTask<AssetPackManifest> SealAndUploadAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_sealed)
        {
            throw new InvalidOperationException("AssetPackWriter has already been sealed.");
        }

        _sealed = true;
        _stream.Seek(8, SeekOrigin.Begin);
        Span<byte> countBuf = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(countBuf, _entries.Count);
        _stream.Write(countBuf);
        _stream.Flush(flushToDisk: true);

        _stream.Seek(0, SeekOrigin.Begin);
        byte[] packHash = await SHA256.HashDataAsync(_stream, ct).ConfigureAwait(false);
        AssetId packDigest = AssetId.FromHashBytes(packHash);

        _stream.Seek(0, SeekOrigin.Begin);
        ObjectMetadata meta = await _objectStore.PutAsync(
            _bucket,
            _packKey,
            _stream,
            "application/vnd.maguire.assetpack",
            expectedDigest: packDigest,
            ct).ConfigureAwait(false);

        return new AssetPackManifest(_packId, _bucket, _packKey, meta, _entries.ToArray());
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        await _stream.DisposeAsync().ConfigureAwait(false);
        try
        {
            if (File.Exists(_tempFilePath))
            {
                File.Delete(_tempFilePath);
            }
        }
        catch
        {
        }
    }
}

/// <summary>
/// Random-access reader retrieving individual items from a sealed asset pack via <see cref="IObjectStore.GetRangeAsync"/>
/// without reading or decompressing the surrounding pack (<c>TECHNICAL-SPEC.md</c> §12.5.1).
/// </summary>
public sealed class AssetPackReader
{
    private readonly IObjectStore _objectStore;

    /// <summary>
    /// Initializes a new <see cref="AssetPackReader"/>.
    /// </summary>
    public AssetPackReader(IObjectStore objectStore)
    {
        ArgumentNullException.ThrowIfNull(objectStore);
        _objectStore = objectStore;
    }

    /// <summary>
    /// Reads, optionally decompresses, and SHA-256 verifies a single item using its exact byte range.
    /// </summary>
    public async ValueTask<byte[]> ReadItemAsync(AssetPackItemEntry entry, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ArgumentOutOfRangeException.ThrowIfNegative(entry.Offset);
        ArgumentOutOfRangeException.ThrowIfNegative(entry.StoredLength);
        ArgumentOutOfRangeException.ThrowIfNegative(entry.UncompressedLength);

        byte[] storedBytes = new byte[entry.StoredLength];
        int read = await _objectStore.GetRangeAsync(
            entry.PackBucket,
            entry.PackKey,
            entry.Offset,
            storedBytes,
            ct).ConfigureAwait(false);

        if (read != entry.StoredLength)
        {
            throw new IOException(
                $"Short read on AssetPack item '{entry.KeyId}': expected {entry.StoredLength} bytes, got {read}.");
        }

        byte[] payload;
        if (entry.Codec == AssetPackCodec.Raw)
        {
            payload = storedBytes;
        }
        else if (entry.Codec == AssetPackCodec.Brotli)
        {
            payload = new byte[entry.UncompressedLength];
            if (!BrotliDecoder.TryDecompress(storedBytes, payload, out int decodedBytes) ||
                decodedBytes != entry.UncompressedLength)
            {
                throw new InvalidDataException(
                    $"Brotli decompression failed for AssetPack item '{entry.KeyId}': expected {entry.UncompressedLength} bytes, decoded {decodedBytes}.");
            }
        }
        else
        {
            throw new NotSupportedException($"Unsupported AssetPackCodec '{entry.Codec}'.");
        }

        AssetId actualDigest = AssetId.FromContent(payload);
        if (actualDigest != entry.Digest)
        {
            throw new InvalidDataException(
                $"SHA-256 verification failed for AssetPack item '{entry.KeyId}': expected {entry.Digest}, got {actualDigest}.");
        }

        return payload;
    }
}
