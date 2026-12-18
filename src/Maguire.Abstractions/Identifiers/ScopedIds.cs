using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Maguire.Abstractions.Identifiers;

internal static class ScopedStringIdHelper
{
    internal static string ValidateAndTrim(string value, string paramName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value, paramName);
        return value.Trim();
    }
}

/// <summary>
/// Contract for validated trimmed string identifiers.
/// </summary>
/// <typeparam name="TSelf">The concrete string identifier type.</typeparam>
public interface IScopedStringId<TSelf>
    where TSelf : struct, IScopedStringId<TSelf>
{
    /// <summary>
    /// Gets the validated non-whitespace identifier string.
    /// </summary>
    string Value { get; }

    /// <summary>
    /// Creates an instance from a validated string value.
    /// </summary>
    /// <param name="value">The raw string value.</param>
    /// <returns>The constructed identifier.</returns>
    static abstract TSelf Create(string value);
}

/// <summary>
/// Serializes validated string identifiers as JSON string tokens.
/// </summary>
/// <typeparam name="TId">The scoped string identifier type.</typeparam>
public sealed class ScopedStringIdJsonConverter<TId> : JsonConverter<TId>
    where TId : struct, IScopedStringId<TId>
{
    /// <inheritdoc />
    public override TId Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw new JsonException($"Expected string token for {typeof(TId).Name}.");
        }

        string? raw = reader.GetString();
        if (string.IsNullOrWhiteSpace(raw))
        {
            throw new JsonException($"Empty or whitespace value is invalid for {typeof(TId).Name}.");
        }

        try
        {
            return TId.Create(raw);
        }
        catch (ArgumentException ex)
        {
            throw new JsonException($"Invalid {typeof(TId).Name} value '{raw}'.", ex);
        }
    }

    /// <inheritdoc />
    public override void Write(Utf8JsonWriter writer, TId value, JsonSerializerOptions options)
    {
        if (string.IsNullOrWhiteSpace(value.Value))
        {
            throw new JsonException($"Cannot serialize empty {typeof(TId).Name}.");
        }

        writer.WriteStringValue(value.Value);
    }
}

/// <summary>
/// Scoped tenant identifier.
/// </summary>
[JsonConverter(typeof(ScopedStringIdJsonConverter<TenantId>))]
public readonly record struct TenantId : IScopedStringId<TenantId>
{
    /// <summary>
    /// Initializes a new <see cref="TenantId"/>.
    /// </summary>
    /// <param name="value">Non-whitespace tenant identifier.</param>
    public TenantId(string value) => Value = ScopedStringIdHelper.ValidateAndTrim(value, nameof(value));

    /// <inheritdoc />
    public string Value { get; }

    /// <summary>
    /// Gets a value indicating whether this identifier is initialized.
    /// </summary>
    public bool IsValid => !string.IsNullOrWhiteSpace(Value);

    /// <inheritdoc />
    public static TenantId Create(string value) => new(value);

    /// <inheritdoc />
    public override string ToString() => Value ?? string.Empty;
}

/// <summary>
/// Scoped business solution identifier.
/// </summary>
[JsonConverter(typeof(ScopedStringIdJsonConverter<SolutionId>))]
public readonly record struct SolutionId : IScopedStringId<SolutionId>
{
    /// <summary>
    /// Initializes a new <see cref="SolutionId"/>.
    /// </summary>
    /// <param name="value">Non-whitespace solution identifier.</param>
    public SolutionId(string value) => Value = ScopedStringIdHelper.ValidateAndTrim(value, nameof(value));

    /// <inheritdoc />
    public string Value { get; }

    /// <summary>
    /// Gets a value indicating whether this identifier is initialized.
    /// </summary>
    public bool IsValid => !string.IsNullOrWhiteSpace(Value);

    /// <inheritdoc />
    public static SolutionId Create(string value) => new(value);

    /// <inheritdoc />
    public override string ToString() => Value ?? string.Empty;
}

/// <summary>
/// Stable logical spider identifier.
/// </summary>
[JsonConverter(typeof(ScopedStringIdJsonConverter<SpiderId>))]
public readonly record struct SpiderId : IScopedStringId<SpiderId>
{
    /// <summary>
    /// Initializes a new <see cref="SpiderId"/>.
    /// </summary>
    /// <param name="value">Non-whitespace spider identifier.</param>
    public SpiderId(string value) => Value = ScopedStringIdHelper.ValidateAndTrim(value, nameof(value));

    /// <inheritdoc />
    public string Value { get; }

    /// <summary>
    /// Gets a value indicating whether this identifier is initialized.
    /// </summary>
    public bool IsValid => !string.IsNullOrWhiteSpace(Value);

    /// <inheritdoc />
    public static SpiderId Create(string value) => new(value);

    /// <inheritdoc />
    public override string ToString() => Value ?? string.Empty;
}

/// <summary>
/// Logical cluster worker identifier.
/// </summary>
[JsonConverter(typeof(ScopedStringIdJsonConverter<WorkerId>))]
public readonly record struct WorkerId : IScopedStringId<WorkerId>
{
    /// <summary>
    /// Initializes a new <see cref="WorkerId"/>.
    /// </summary>
    /// <param name="value">Non-whitespace worker identifier.</param>
    public WorkerId(string value) => Value = ScopedStringIdHelper.ValidateAndTrim(value, nameof(value));

    /// <inheritdoc />
    public string Value { get; }

    /// <summary>
    /// Gets a value indicating whether this identifier is initialized.
    /// </summary>
    public bool IsValid => !string.IsNullOrWhiteSpace(Value);

    /// <inheritdoc />
    public static WorkerId Create(string value) => new(value);

    /// <inheritdoc />
    public override string ToString() => Value ?? string.Empty;
}

/// <summary>
/// Immutable pinned spider package version identity.
/// </summary>
public sealed record SpiderVersionId
{
    /// <summary>
    /// Initializes a new <see cref="SpiderVersionId"/>.
    /// </summary>
    /// <param name="packageId">Non-whitespace package identifier.</param>
    /// <param name="version">Non-whitespace semantic or build version.</param>
    /// <param name="contentHash">Non-whitespace artifact content hash.</param>
    public SpiderVersionId(string packageId, string version, string contentHash)
    {
        PackageId = ScopedStringIdHelper.ValidateAndTrim(packageId, nameof(packageId));
        Version = ScopedStringIdHelper.ValidateAndTrim(version, nameof(version));
        ContentHash = ScopedStringIdHelper.ValidateAndTrim(contentHash, nameof(contentHash));
    }

    /// <summary>
    /// Gets the spider package identifier.
    /// </summary>
    public string PackageId { get; }

    /// <summary>
    /// Gets the spider package version string.
    /// </summary>
    public string Version { get; }

    /// <summary>
    /// Gets the immutable content hash of the spider artifact.
    /// </summary>
    public string ContentHash { get; }

    /// <inheritdoc />
    public override string ToString() => $"{PackageId}@{Version}#{ContentHash}";
}

/// <summary>
/// Worker identity combining stable logical <see cref="WorkerId"/> with process incarnation epoch.
/// </summary>
public readonly record struct WorkerIdentity
{
    /// <summary>
    /// Initializes a new <see cref="WorkerIdentity"/>.
    /// </summary>
    /// <param name="workerId">The logical worker identifier.</param>
    /// <param name="incarnation">Positive process incarnation number (<c>&gt;= 1</c>).</param>
    public WorkerIdentity(WorkerId workerId, long incarnation)
    {
        if (!workerId.IsValid)
        {
            throw new ArgumentException("WorkerId must be valid.", nameof(workerId));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(incarnation);
        WorkerId = workerId;
        Incarnation = incarnation;
    }

    /// <summary>
    /// Gets the logical worker identifier.
    /// </summary>
    public WorkerId WorkerId { get; }

    /// <summary>
    /// Gets the monotonic worker incarnation.
    /// </summary>
    public long Incarnation { get; }

    /// <inheritdoc />
    public override string ToString() => $"{WorkerId.Value}:{Incarnation.ToString(CultureInfo.InvariantCulture)}";
}

/// <summary>
/// Content-addressed asset identifier validated as a 64-character lowercase hexadecimal SHA-256 digest.
/// </summary>
[JsonConverter(typeof(ScopedStringIdJsonConverter<AssetId>))]
public readonly record struct AssetId : IScopedStringId<AssetId>
{
    /// <summary>
    /// Required length of a lowercase hexadecimal SHA-256 digest string.
    /// </summary>
    public const int Sha256HexLength = 64;

    /// <summary>
    /// Initializes a new <see cref="AssetId"/> from a validated 64-character lowercase hex SHA-256 digest.
    /// </summary>
    /// <param name="value">The 64-character lowercase hexadecimal SHA-256 digest.</param>
    public AssetId(string value)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(value);
        string trimmed = value.Trim();
        if (!IsValidSha256LowerHex(trimmed))
        {
            throw new ArgumentException(
                "AssetId must be a 64-character lowercase hexadecimal SHA-256 digest.",
                nameof(value));
        }

        Value = trimmed;
    }

    /// <inheritdoc />
    public string Value { get; }

    /// <summary>
    /// Gets a value indicating whether this instance contains a valid SHA-256 digest.
    /// </summary>
    public bool IsValid => Value is not null && IsValidSha256LowerHex(Value);

    /// <summary>
    /// Checks whether <paramref name="candidate"/> is a 64-character lowercase hex SHA-256 digest.
    /// </summary>
    /// <param name="candidate">The string to validate.</param>
    /// <returns><see langword="true"/> if valid; otherwise <see langword="false"/>.</returns>
    public static bool IsValidSha256LowerHex(ReadOnlySpan<char> candidate)
    {
        if (candidate.Length != Sha256HexLength)
        {
            return false;
        }

        for (int i = 0; i < candidate.Length; i++)
        {
            char c = candidate[i];
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Computes an <see cref="AssetId"/> by hashing raw content bytes with SHA-256.
    /// </summary>
    /// <param name="content">The raw binary content.</param>
    /// <returns>The content-addressed <see cref="AssetId"/>.</returns>
    public static AssetId FromContent(ReadOnlySpan<byte> content)
    {
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(content, hash);
        return FromHashBytes(hash);
    }

    /// <summary>
    /// Creates an <see cref="AssetId"/> from a 32-byte raw SHA-256 digest.
    /// </summary>
    /// <param name="sha256Bytes">32-byte SHA-256 digest.</param>
    /// <returns>The <see cref="AssetId"/>.</returns>
    public static AssetId FromHashBytes(ReadOnlySpan<byte> sha256Bytes)
    {
        if (sha256Bytes.Length != 32)
        {
            throw new ArgumentException("SHA-256 digest must be exactly 32 bytes.", nameof(sha256Bytes));
        }

        return new AssetId(Convert.ToHexStringLower(sha256Bytes));
    }

    /// <inheritdoc />
    public static AssetId Create(string value) => new(value);

    /// <inheritdoc />
    public override string ToString() => Value ?? string.Empty;
}
