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
/// <param name="DisplayName">Optional human-readable display name shown in control planes.</param>
public sealed record SpiderManifestEntry(
    [property: JsonPropertyName("id")] string Id,
    [property: JsonPropertyName("operations")] IReadOnlyList<string> Operations,
    [property: JsonPropertyName("handlers")] IReadOnlyList<string>? Handlers = null,
    [property: JsonPropertyName("displayName")] string? DisplayName = null);

/// <summary>
/// Optional embedded documentation metadata declared in <c>spider.json</c>.
/// </summary>
/// <param name="Root">Relative root directory containing documentation files (defaults to <c>"docs"</c>).</param>
/// <param name="Entry">Optional relative entry file path inside <paramref name="Root"/> (e.g., <c>"docs/README.md"</c>).</param>
public sealed record SpiderDocumentationManifest(
    [property: JsonPropertyName("root")] string Root = "docs",
    [property: JsonPropertyName("entry")] string? Entry = null);

/// <summary>
/// Optional JavaScript bundle declaration inside a <c>manifestVersion: 2</c> <c>spider.json</c> (<c>ADR-0018</c>).
/// </summary>
/// <param name="Id">Logical bundle identifier passed to <c>context.Js.EvaluateAsync</c>.</param>
/// <param name="Root">Relative directory root containing the bundle files (e.g., <c>"js/sign"</c>).</param>
/// <param name="Entry">Relative entry script path inside <paramref name="Root"/> (e.g., <c>"js/sign/sign.js"</c>).</param>
/// <param name="Export">Exported sync or async function name (or <c>"default"</c>).</param>
/// <param name="Format">Module format: <c>"commonjs"</c> or <c>"esm"</c>.</param>
/// <param name="EnvProfile">Required sandbox profile (defaults to <c>"js.node.v1"</c>).</param>
/// <param name="TimeoutMs">Declared execution timeout in milliseconds (clamped by Host max).</param>
/// <param name="MemoryLimitMb">Declared V8 old-space heap cap in MiB (clamped by Host max).</param>
/// <param name="Sha256">Canonical digest computed over <paramref name="Root"/> by the packer.</param>
public sealed record SpiderJsBundleManifest(
    [property: JsonPropertyName("id")] string Id,
    [property: JsonPropertyName("root")] string Root,
    [property: JsonPropertyName("entry")] string Entry,
    [property: JsonPropertyName("export")] string Export,
    [property: JsonPropertyName("format")] string Format = "commonjs",
    [property: JsonPropertyName("envProfile")] string EnvProfile = "js.node.v1",
    [property: JsonPropertyName("timeoutMs")] int TimeoutMs = 500,
    [property: JsonPropertyName("memoryLimitMb")] int MemoryLimitMb = 128,
    [property: JsonPropertyName("sha256")] string? Sha256 = null);

/// <summary>
/// Strongly typed <c>spider.json</c> manifest model (<c>05-SPIDER-PACKAGE.md</c> §2, <c>ADR-0018</c>).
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
    /// Gets optional declared capabilities (informational on V1; authoritative execution requirement on V2).
    /// </summary>
    [JsonPropertyName("capabilities")]
    public IReadOnlyList<string>? Capabilities { get; init; }

    /// <summary>
    /// Gets authoritative runtime capabilities required to execute this package (<c>manifestVersion: 2</c>, e.g., <c>"js.node.v1"</c>).
    /// </summary>
    [JsonPropertyName("requiredCapabilities")]
    public IReadOnlyList<string>? RequiredCapabilities { get; init; }

    /// <summary>
    /// Gets optional JS bundle definitions packaged under <c>js/</c> (<c>manifestVersion: 2</c>, <c>ADR-0018</c>).
    /// </summary>
    [JsonPropertyName("jsBundles")]
    public IReadOnlyList<SpiderJsBundleManifest>? JsBundles { get; init; }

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
        if (ManifestVersion is not (1 or 2))
        {
            throw new SpiderPackageValidationException($"Unsupported manifestVersion {ManifestVersion}; expected 1 or 2.");
        }

        if (ManifestVersion == 1 && ((RequiredCapabilities is { Count: > 0 }) || (JsBundles is { Count: > 0 })))
        {
            throw new SpiderPackageValidationException(
                "Packages declaring requiredCapabilities or jsBundles must use manifestVersion 2 so older Hosts reject them safely.");
        }

        if (RequiredCapabilities is { Count: > 0 })
        {
            foreach (string? cap in RequiredCapabilities)
            {
                if (string.IsNullOrWhiteSpace(cap))
                {
                    throw new SpiderPackageValidationException("manifest.requiredCapabilities must not contain null or whitespace entries.");
                }
            }
        }

        if (JsBundles is { Count: > 0 })
        {
            HashSet<string> seenIds = new(StringComparer.Ordinal);
            HashSet<string> declaredCaps = RequiredCapabilities is { Count: > 0 }
                ? RequiredCapabilities.Select(static c => c.Trim()).ToHashSet(StringComparer.Ordinal)
                : new HashSet<string>(StringComparer.Ordinal);

            foreach (SpiderJsBundleManifest? bundle in JsBundles)
            {
                if (bundle is null)
                {
                    throw new SpiderPackageValidationException("jsBundles[] must not contain null entries.");
                }

                if (string.IsNullOrWhiteSpace(bundle.Id) || !seenIds.Add(bundle.Id.Trim()))
                {
                    throw new SpiderPackageValidationException($"Duplicate or empty jsBundles[].id '{bundle.Id}'.");
                }

                if (string.IsNullOrWhiteSpace(bundle.Root) || string.IsNullOrWhiteSpace(bundle.Entry) || string.IsNullOrWhiteSpace(bundle.Export))
                {
                    throw new SpiderPackageValidationException($"jsBundles['{bundle.Id}'] must declare root, entry, and export.");
                }

                if (bundle.Format is not ("commonjs" or "esm"))
                {
                    throw new SpiderPackageValidationException($"jsBundles['{bundle.Id}'].format '{bundle.Format}' must be 'commonjs' or 'esm'.");
                }

                if (bundle.TimeoutMs is < 50 or > 60_000 || bundle.MemoryLimitMb is < 32 or > 4096)
                {
                    throw new SpiderPackageValidationException($"jsBundles['{bundle.Id}'] timeoutMs ({bundle.TimeoutMs}) must be 50..60000 and memoryLimitMb ({bundle.MemoryLimitMb}) must be 32..4096.");
                }

                string normRoot = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(bundle.Root);
                if (!string.Equals(normRoot, "js", StringComparison.Ordinal) &&
                    !normRoot.StartsWith("js/", StringComparison.Ordinal))
                {
                    throw new SpiderPackageValidationException($"jsBundles['{bundle.Id}'].root '{bundle.Root}' must reside under 'js/'.");
                }

                string normEntry = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(bundle.Entry);
                if (!normEntry.StartsWith(normRoot + "/", StringComparison.Ordinal))
                {
                    throw new SpiderPackageValidationException($"jsBundles['{bundle.Id}'].entry '{bundle.Entry}' must reside under root '{bundle.Root}'.");
                }

                string envProfile = string.IsNullOrWhiteSpace(bundle.EnvProfile) ? "js.node.v1" : bundle.EnvProfile.Trim();
                if (!envProfile.StartsWith("js.", StringComparison.Ordinal))
                {
                    throw new SpiderPackageValidationException(
                        $"jsBundles['{bundle.Id}'].envProfile '{envProfile}' must be a JS sandbox profile starting with 'js.' (e.g., 'js.node.v1').");
                }

                if (!declaredCaps.Contains(envProfile))
                {
                    throw new SpiderPackageValidationException(
                        $"jsBundles['{bundle.Id}'] requires capability '{envProfile}' which must be listed in manifest.requiredCapabilities.");
                }
            }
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
