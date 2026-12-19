using System.Globalization;
using System.Text;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Normalized failure classification for <see cref="ObjectStoreException"/> (<c>TECHNICAL-SPEC.md</c> §12.5.2, <c>R12</c>).
/// </summary>
public enum ObjectStoreErrorKind
{
    /// <summary>Requested object or multipart upload session does not exist.</summary>
    NotFound = 0,

    /// <summary>Conditional creation failed because an object already exists at the target key.</summary>
    AlreadyExists = 1,

    /// <summary>Computed SHA-256 digest did not match the expected digest.</summary>
    ChecksumMismatch = 2,

    /// <summary>Payload exceeded configured maximum byte limit.</summary>
    SizeLimitExceeded = 3,

    /// <summary>Underlying filesystem or staging quota is full (<c>R12</c> backpressure).</summary>
    DiskFull = 4,

    /// <summary>Path traversal, symlink/junction reparse point, or reserved filename violation.</summary>
    PathViolation = 5,

    /// <summary>Storage backend throttled the request (e.g., HTTP 503 SlowDown / 429).</summary>
    Throttled = 6,

    /// <summary>Transient storage network or I/O error.</summary>
    TransientIo = 7,

    /// <summary>Requested capability is not supported by this storage backend.</summary>
    UnsupportedOperation = 8,
}

/// <summary>
/// Structured exception thrown by <see cref="IObjectStore"/> providers without leaking credentials.
/// </summary>
public sealed class ObjectStoreException : IOException
{
    /// <summary>
    /// Initializes a new <see cref="ObjectStoreException"/>.
    /// </summary>
    public ObjectStoreException(
        ObjectStoreErrorKind errorKind,
        string message,
        int? statusCode = null,
        TimeSpan? retryAfter = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        ErrorKind = errorKind;
        StatusCode = statusCode;
        RetryAfter = retryAfter;
    }

    /// <summary>
    /// Gets the normalized object-store error classification.
    /// </summary>
    public ObjectStoreErrorKind ErrorKind { get; }

    /// <summary>
    /// Gets the optional upstream HTTP status code.
    /// </summary>
    public int? StatusCode { get; }

    /// <summary>
    /// Gets the optional upstream retry-after backoff hint.
    /// </summary>
    public TimeSpan? RetryAfter { get; }
}

/// <summary>
/// Descriptor for an uncommitted orphan staging object or incomplete multipart upload returned by orphan scans.
/// </summary>
/// <param name="StoreId">Logical object store identifier.</param>
/// <param name="Bucket">Bucket or container name.</param>
/// <param name="Key">Object key.</param>
/// <param name="LengthBytes">Observed byte length (0 for incomplete multipart uploads when unreported).</param>
/// <param name="LastModifiedUtc">Last observed UTC modification or initiation timestamp.</param>
/// <param name="UploadId">Optional incomplete multipart upload identifier.</param>
public sealed record StagedObjectInfo(
    string StoreId,
    string Bucket,
    string Key,
    long LengthBytes,
    DateTimeOffset LastModifiedUtc,
    string? UploadId = null);

/// <summary>
/// Bijective collision-free tenant/segment escaping and Windows reserved device name guards for object storage keys.
/// </summary>
public static class ObjectStoreKeyUtility
{
    private static readonly HashSet<string> WindowsReservedDeviceNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "CON", "PRN", "AUX", "NUL",
        "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
        "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    };

    private static readonly Encoding StrictUtf8 = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="segment"/> matches a Windows reserved device name
    /// (with or without extension or trailing dots/spaces).
    /// </summary>
    public static bool IsWindowsReservedSegment(string segment)
    {
        if (string.IsNullOrEmpty(segment))
        {
            return false;
        }

        string trimmed = segment.TrimEnd(' ', '.');
        if (trimmed.Length == 0)
        {
            return true;
        }

        int dotIndex = trimmed.IndexOf('.');
        string stem = (dotIndex >= 0 ? trimmed[..dotIndex] : trimmed).TrimEnd(' ');
        return WindowsReservedDeviceNames.Contains(stem);
    }

    /// <summary>
    /// Bijectively encodes a <see cref="TenantId"/> value into a single collision-free lowercase ASCII path segment
    /// (<c>[a-z0-9-_~]</c>) that is safe across case-insensitive filesystems (Windows/macOS) and S3,
    /// without slashes, dots, control characters, or Windows reserved device names.
    /// </summary>
    public static string EscapeTenantSegment(string tenantValue)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantValue);

        StringBuilder sb = new(tenantValue.Length + 8);
        byte[] utf8 = Encoding.UTF8.GetBytes(tenantValue);
        for (int i = 0; i < utf8.Length; i++)
        {
            byte b = utf8[i];
            if ((b is >= (byte)'a' and <= (byte)'z') ||
                (b is >= (byte)'0' and <= (byte)'9') ||
                b == (byte)'-' ||
                b == (byte)'_')
            {
                sb.Append((char)b);
            }
            else
            {
                sb.Append('~');
                sb.Append(b.ToString("x2", CultureInfo.InvariantCulture));
            }
        }

        string encoded = sb.ToString();
        if (IsWindowsReservedSegment(encoded))
        {
            byte firstByte = (byte)encoded[0];
            encoded = string.Concat("~", firstByte.ToString("x2", CultureInfo.InvariantCulture), encoded[1..]);
        }

        return encoded;
    }

    /// <summary>
    /// Decodes a tenant segment previously encoded via <see cref="EscapeTenantSegment"/>.
    /// </summary>
    public static bool TryUnescapeTenantSegment(string escapedSegment, out string tenantValue)
    {
        tenantValue = string.Empty;
        if (string.IsNullOrEmpty(escapedSegment))
        {
            return false;
        }

        List<byte> bytes = new(escapedSegment.Length);
        for (int i = 0; i < escapedSegment.Length; i++)
        {
            char ch = escapedSegment[i];
            if (ch == '~')
            {
                if (i + 2 >= escapedSegment.Length ||
                    !byte.TryParse(
                        escapedSegment.AsSpan(i + 1, 2),
                        NumberStyles.AllowHexSpecifier,
                        CultureInfo.InvariantCulture,
                        out byte decoded))
                {
                    return false;
                }

                bytes.Add(decoded);
                i += 2;
            }
            else if (ch <= 0x7F &&
                     (char.IsAsciiLetterLower(ch) || char.IsAsciiDigit(ch) || ch == '-' || ch == '_'))
            {
                bytes.Add((byte)ch);
            }
            else
            {
                return false;
            }
        }

        try
        {
            tenantValue = StrictUtf8.GetString(bytes.ToArray());
            return !string.IsNullOrWhiteSpace(tenantValue);
        }
        catch (DecoderFallbackException)
        {
            return false;
        }
    }

    /// <summary>
    /// Bijectively encodes a single validated path segment for case-insensitive local filesystems:
    /// lowercase ASCII <c>[a-z0-9._-]</c> stays verbatim while <c>~</c>, uppercase letters, and non-ASCII bytes
    /// are encoded as <c>~xx</c>, preventing case-folding or escape-token collisions across distinct keys.
    /// </summary>
    public static string EscapeFilesystemSegmentBijective(string segment)
    {
        ArgumentException.ThrowIfNullOrEmpty(segment);

        bool needsEscape = false;
        for (int i = 0; i < segment.Length; i++)
        {
            char c = segment[i];
            if (!((c is >= 'a' and <= 'z') || (c is >= '0' and <= '9') || c is '.' or '-' or '_'))
            {
                needsEscape = true;
                break;
            }
        }

        if (!needsEscape)
        {
            return segment;
        }

        byte[] utf8 = Encoding.UTF8.GetBytes(segment);
        StringBuilder sb = new(utf8.Length + 8);
        for (int i = 0; i < utf8.Length; i++)
        {
            byte b = utf8[i];
            if ((b is >= (byte)'a' and <= (byte)'z') ||
                (b is >= (byte)'0' and <= (byte)'9') ||
                b is (byte)'.' or (byte)'-' or (byte)'_')
            {
                sb.Append((char)b);
            }
            else
            {
                sb.Append('~');
                sb.Append(b.ToString("x2", CultureInfo.InvariantCulture));
            }
        }

        return sb.ToString();
    }
}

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
    /// Opens a forward-only streaming read handle for the entire object so callers do not need to loop over
    /// small byte-range requests (<c>WP09</c>). Providers override this with a single sequential read (e.g., single S3 <c>GetObject</c> or local <c>FileStream</c>).
    /// </summary>
    async ValueTask<Stream> OpenReadAsync(
        string bucket,
        string key,
        CancellationToken ct = default)
    {
        ObjectMetadata? head = await HeadAsync(bucket, key, ct).ConfigureAwait(false)
            ?? throw new FileNotFoundException($"Object '{bucket}/{key}' does not exist.");
        return new FallbackRangeReadStream(this, bucket, key, Math.Max(0L, head.LengthBytes));
    }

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

internal sealed class FallbackRangeReadStream(
    IObjectStore objectStore,
    string bucket,
    string key,
    long totalLength) : Stream
{
    private long _position;

    public override bool CanRead => true;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => totalLength;
    public override long Position
    {
        get => _position;
        set => throw new NotSupportedException();
    }

    public override void Flush() { }

    public override int Read(byte[] buffer, int offset, int count) =>
        ReadAsync(buffer.AsMemory(offset, count), CancellationToken.None).AsTask().GetAwaiter().GetResult();

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        if (_position >= totalLength || buffer.IsEmpty)
        {
            return 0;
        }

        long remaining = totalLength - _position;
        int maxChunk = (int)Math.Min(Math.Min(buffer.Length, 256 * 1024), remaining);
        int read = await objectStore
            .GetRangeAsync(bucket, key, _position, buffer[..maxChunk], cancellationToken)
            .ConfigureAwait(false);
        _position += read;
        return read;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
