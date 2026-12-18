using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Immutable reference to a committed object in an object store.
/// </summary>
public sealed record StoredObjectRef
{
    /// <summary>
    /// Initializes a new <see cref="StoredObjectRef"/>.
    /// </summary>
    /// <param name="storeId">Logical store identifier.</param>
    /// <param name="bucket">Target bucket or container.</param>
    /// <param name="key">Object key within the bucket.</param>
    /// <param name="digest">Optional SHA-256 content digest.</param>
    /// <param name="lengthBytes">Non-negative object length in bytes.</param>
    /// <param name="contentType">Optional MIME content type.</param>
    /// <param name="versionId">Optional provider object version identifier.</param>
    public StoredObjectRef(
        string storeId,
        string bucket,
        string key,
        AssetId? digest,
        long lengthBytes,
        string? contentType = null,
        string? versionId = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(storeId);
        ArgumentException.ThrowIfNullOrWhiteSpace(bucket);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentOutOfRangeException.ThrowIfNegative(lengthBytes);

        StoreId = storeId.Trim();
        Bucket = bucket.Trim();
        Key = key.Trim();
        Digest = digest;
        LengthBytes = lengthBytes;
        ContentType = string.IsNullOrWhiteSpace(contentType) ? null : contentType.Trim();
        VersionId = string.IsNullOrWhiteSpace(versionId) ? null : versionId.Trim();
    }

    /// <summary>
    /// Gets the logical store identifier.
    /// </summary>
    public string StoreId { get; }

    /// <summary>
    /// Gets the bucket or container name.
    /// </summary>
    public string Bucket { get; }

    /// <summary>
    /// Gets the object key.
    /// </summary>
    public string Key { get; }

    /// <summary>
    /// Gets the optional SHA-256 content digest.
    /// </summary>
    public AssetId? Digest { get; }

    /// <summary>
    /// Gets the object byte length.
    /// </summary>
    public long LengthBytes { get; }

    /// <summary>
    /// Gets the optional MIME content type.
    /// </summary>
    public string? ContentType { get; }

    /// <summary>
    /// Gets the optional provider version identifier.
    /// </summary>
    public string? VersionId { get; }
}
