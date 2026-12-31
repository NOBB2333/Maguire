using System.Text.Json;
using System.Text.Json.Serialization;

namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// Exception thrown when a Spider package fails manifest, security, integrity, or registration verification (<c>D05</c>).
/// </summary>
public sealed class SpiderPackageValidationException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="SpiderPackageValidationException"/>.
    /// </summary>
    public SpiderPackageValidationException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Compiled operation metadata entry persisted in <c>spider.json</c> and <c>runtime.plugin_version</c> (<c>Schema V9</c>, <c>P0-2</c>).
/// </summary>
/// <param name="OperationId">Logical operation identifier.</param>
/// <param name="IsOpenApi">Whether the operation is exposed via OpenControl / external scheduling.</param>
/// <param name="IsRetryable">Whether failed attempts may be automatically retried.</param>
/// <param name="SpiderId">Owning spider identifier when multiple spiders coexist in one package.</param>
public sealed record SpiderOperationManifestEntry(
    [property: JsonPropertyName("operationId")] string OperationId,
    [property: JsonPropertyName("isOpenApi")] bool IsOpenApi,
    [property: JsonPropertyName("isRetryable")] bool IsRetryable,
    [property: JsonPropertyName("spiderId")] string? SpiderId = null);

/// <summary>
/// Spider metadata entry declared in <c>spider.json</c> (<c>05-SPIDER-PACKAGE.md</c> §2).
/// </summary>
/// <param name="Id">Declared logical spider identifier.</param>
/// <param name="Operations">Declared operation identifiers.</param>
/// <param name="Handlers">Optional declared handler identifiers.</param>
public sealed record SpiderManifestEntry(
    [property: JsonPropertyName("id")] string Id,
    [property: JsonPropertyName("operations")] IReadOnlyList<string> Operations,
    [property: JsonPropertyName("handlers")] IReadOnlyList<string>? Handlers = null);

/// <summary>
/// Optional embedded documentation metadata declared in <c>spider.json</c>.
/// </summary>
/// <param name="Root">Relative root directory containing documentation files (defaults to <c>"docs"</c>).</param>
/// <param name="Entry">Optional relative entry file path inside <paramref name="Root"/> (e.g., <c>"docs/README.md"</c>).</param>
public sealed record SpiderDocumentationManifest(
    [property: JsonPropertyName("root")] string Root = "docs",
    [property: JsonPropertyName("entry")] string? Entry = null);

/// <summary>
/// Strongly typed <c>spider.json</c> manifest model (<c>05-SPIDER-PACKAGE.md</c> §2).
/// </summary>
public sealed record SpiderPackageManifest
{
    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>
    /// Gets the manifest schema version (must be <c>1</c>).
    /// </summary>
    [JsonPropertyName("manifestVersion")]
    public int ManifestVersion { get; init; } = 1;

    /// <summary>
    /// Gets the package identifier (e.g., <c>product.catalog</c>).
    /// </summary>
    [JsonPropertyName("packageId")]
    public required string PackageId { get; init; }

    /// <summary>
    /// Gets the package version string (e.g., <c>1.1.0</c> or <c>dev.s1.1</c>).
    /// </summary>
    [JsonPropertyName("version")]
    public required string Version { get; init; }

    /// <summary>
    /// Gets the target Maguire SDK version string (e.g., <c>1.0.0</c>).
    /// </summary>
    [JsonPropertyName("sdkVersion")]
    public required string SdkVersion { get; init; }

    /// <summary>
    /// Gets the declared runtime kind (must be <c>"managed"</c>).
    /// </summary>
    [JsonPropertyName("runtime")]
    public string Runtime { get; init; } = "managed";

    /// <summary>
    /// Gets the relative path to the entry Spider assembly (e.g., <c>Product.Spider.dll</c>).
    /// </summary>
    [JsonPropertyName("entryAssembly")]
    public required string EntryAssembly { get; init; }

    /// <summary>
    /// Gets the full type name of the generated <c>ISpiderPackageRegistration</c> entry type.
    /// </summary>
    [JsonPropertyName("entryType")]
    public required string EntryType { get; init; }

    /// <summary>
    /// Gets the list of spiders and operations declared in this package.
    /// </summary>
    [JsonPropertyName("spiders")]
    public required IReadOnlyList<SpiderManifestEntry> Spiders { get; init; }

    /// <summary>
    /// Gets optional declared capabilities (informational only; not an authorization grant).
    /// </summary>
    [JsonPropertyName("capabilities")]
    public IReadOnlyList<string>? Capabilities { get; init; }

    /// <summary>
    /// Gets optional relative path to a JSON configuration schema file inside the package.
    /// </summary>
    [JsonPropertyName("configurationSchema")]
    public string? ConfigurationSchema { get; init; }

    /// <summary>
    /// Gets optional embedded documentation configuration (root folder and entry markdown path) inside the package.
    /// </summary>
    [JsonPropertyName("documentation")]
    public SpiderDocumentationManifest? Documentation { get; init; }

    /// <summary>
    /// Gets optional relative path to a JSON dataset field dictionary file (e.g., <c>"schemas/datasets.json"</c>) inside the package.
    /// </summary>
    [JsonPropertyName("datasetSchema")]
    public string? DatasetSchema { get; init; }

    /// <summary>
    /// Gets compiled operation metadata (<c>OperationId</c>, <c>IsOpenApi</c>, <c>IsRetryable</c>) verified against the entry assembly (<c>Schema V9</c>, <c>P0-2</c>).
    /// </summary>
    [JsonPropertyName("operationMetadata")]
    public IReadOnlyList<SpiderOperationManifestEntry>? OperationMetadata { get; init; }

    /// <summary>
    /// Serializes <paramref name="entries"/> to canonical UTF-8 JSON for <c>operations_metadata_json</c>.
    /// </summary>
    public static string SerializeOperationMetadata(IReadOnlyList<SpiderOperationManifestEntry> entries) =>
        JsonSerializer.Serialize(entries, SerializerOptions);

    /// <summary>
    /// Serializes this manifest to canonical UTF-8 JSON.
    /// </summary>
    public string ToJson() => JsonSerializer.Serialize(this, SerializerOptions);

    /// <summary>
    /// Parses and structurally validates a <c>spider.json</c> payload.
    /// </summary>
    public static SpiderPackageManifest ParseAndValidate(ReadOnlySpan<byte> utf8Json)
    {
        if (utf8Json.Length >= 3 && utf8Json[0] == 0xEF && utf8Json[1] == 0xBB && utf8Json[2] == 0xBF)
        {
            utf8Json = utf8Json[3..];
        }

        SpiderPackageManifest? manifest;
        try
        {
            manifest = JsonSerializer.Deserialize<SpiderPackageManifest>(utf8Json, SerializerOptions);
        }
        catch (JsonException ex)
        {
            throw new SpiderPackageValidationException($"Corrupt spider.json manifest: {ex.Message}", ex);
        }

        if (manifest is null)
        {
            throw new SpiderPackageValidationException("spider.json deserialized to null.");
        }

        manifest.ValidateStructure();
        return manifest;
    }

    /// <summary>
    /// Validates required manifest fields and invariants.
    /// </summary>
    public void ValidateStructure()
    {
        if (ManifestVersion != 1)
        {
            throw new SpiderPackageValidationException($"Unsupported manifestVersion {ManifestVersion}; expected 1.");
        }

        if (string.IsNullOrWhiteSpace(PackageId))
        {
            throw new SpiderPackageValidationException("manifest.packageId is required.");
        }

        if (string.IsNullOrWhiteSpace(Version))
        {
            throw new SpiderPackageValidationException("manifest.version is required.");
        }

        if (string.IsNullOrWhiteSpace(SdkVersion))
        {
            throw new SpiderPackageValidationException("manifest.sdkVersion is required.");
        }

        if (!string.Equals(Runtime, "managed", StringComparison.OrdinalIgnoreCase))
        {
            throw new SpiderPackageValidationException($"Unsupported manifest.runtime '{Runtime}'; expected 'managed'.");
        }

        if (string.IsNullOrWhiteSpace(EntryAssembly))
        {
            throw new SpiderPackageValidationException("manifest.entryAssembly is required.");
        }

        if (string.IsNullOrWhiteSpace(EntryType))
        {
            throw new SpiderPackageValidationException("manifest.entryType is required.");
        }

        if (Spiders is null || Spiders.Count == 0)
        {
            throw new SpiderPackageValidationException("manifest.spiders must contain at least one spider declaration.");
        }

        foreach (SpiderManifestEntry spider in Spiders)
        {
            if (string.IsNullOrWhiteSpace(spider.Id))
            {
                throw new SpiderPackageValidationException("manifest.spiders[].id must be non-empty.");
            }
        }
    }
}
