using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Capability flags advertised by an <see cref="IObjectStore"/> provider (<c>TECHNICAL-SPEC.md</c> §12.5.2).
/// </summary>
[Flags]
public enum ObjectStoreCapabilities
{
    /// <summary>
    /// Baseline put/get/head/delete only.
    /// </summary>
    None = 0,

    /// <summary>
    /// Supports atomic conditional creation (e.g., <c>If-None-Match: *</c>).
    /// </summary>
    ConditionalCreate = 1 << 0,

    /// <summary>
    /// Supports end-to-end SHA-256 or CRC checksum verification.
    /// </summary>
    ChecksumVerification = 1 << 1,

    /// <summary>
    /// Supports immutable object versioning.
    /// </summary>
    Versioning = 1 << 2,

    /// <summary>
    /// Supports byte-range reads.
    /// </summary>
    RangeRead = 1 << 3,

    /// <summary>
    /// Supports multipart staged uploads.
    /// </summary>
    MultipartUpload = 1 << 4,

    /// <summary>
    /// Supports explicit durability class confirmation.
    /// </summary>
    ExplicitDurabilityClass = 1 << 5,
}

/// <summary>
/// Metadata describing a committed or staged object in <see cref="IObjectStore"/>.
/// </summary>
/// <param name="Bucket">Bucket or container name.</param>
/// <param name="Key">Object key.</param>
/// <param name="LengthBytes">Object byte length.</param>
/// <param name="Digest">Optional SHA-256 digest.</param>
/// <param name="ETag">Optional provider ETag.</param>
/// <param name="VersionId">Optional provider version ID.</param>
/// <param name="ContentType">Optional MIME content type.</param>
public sealed record ObjectMetadata(
    string Bucket,
    string Key,
    long LengthBytes,
    AssetId? Digest,
    string? ETag = null,
    string? VersionId = null,
    string? ContentType = null);

/// <summary>
/// Handle identifying an in-progress multipart upload.
/// </summary>
/// <param name="UploadId">Provider upload identifier.</param>
/// <param name="Bucket">Target bucket.</param>
/// <param name="Key">Target object key.</param>
public sealed record MultipartUploadHandle(string UploadId, string Bucket, string Key);

/// <summary>
/// Receipt for an uploaded multipart chunk.
/// </summary>
/// <param name="PartNumber">1-based part number.</param>
/// <param name="ETag">Provider part ETag.</param>
/// <param name="LengthBytes">Part byte length.</param>
public sealed record UploadedPart(int PartNumber, string ETag, long LengthBytes);

/// <summary>
/// Pluggable binary object storage port (<c>TECHNICAL-SPEC.md</c> §12.5.2).
/// </summary>
public interface IObjectStore
{
    /// <summary>
    /// Gets the capability flags supported by this object store provider.
    /// </summary>
    ObjectStoreCapabilities Capabilities { get; }

    /// <summary>
    /// Uploads an object stream and returns its committed <see cref="ObjectMetadata"/>.
    /// </summary>
    ValueTask<ObjectMetadata> PutAsync(
        string bucket,
        string key,
        Stream content,
        string? contentType = null,
        AssetId? expectedDigest = null,
        CancellationToken ct = default);

    /// <summary>
    /// Reads a byte range from an object into <paramref name="destination"/>.
    /// </summary>
    ValueTask<int> GetRangeAsync(
        string bucket,
        string key,
        long offset,
        Memory<byte> destination,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves metadata for an object if it exists.
    /// </summary>
    ValueTask<ObjectMetadata?> HeadAsync(
        string bucket,
        string key,
        CancellationToken ct = default);

    /// <summary>
    /// Deletes an object if present.
    /// </summary>
    ValueTask<bool> DeleteAsync(
        string bucket,
        string key,
        CancellationToken ct = default);

    /// <summary>
    /// Initiates a staged multipart upload.
    /// </summary>
    ValueTask<MultipartUploadHandle> BeginMultipartAsync(
        string bucket,
        string key,
        string? contentType = null,
        CancellationToken ct = default);

    /// <summary>
    /// Uploads a single part of an active multipart upload.
    /// </summary>
    ValueTask<UploadedPart> UploadPartAsync(
        MultipartUploadHandle handle,
        int partNumber,
        Stream content,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically commits a multipart upload from its uploaded parts.
    /// </summary>
    ValueTask<ObjectMetadata> CompleteMultipartAsync(
        MultipartUploadHandle handle,
        IReadOnlyList<UploadedPart> parts,
        CancellationToken ct = default);

    /// <summary>
    /// Aborts and cleans up an uncommitted multipart upload.
    /// </summary>
    ValueTask AbortMultipartAsync(
        MultipartUploadHandle handle,
        CancellationToken ct = default);
}
