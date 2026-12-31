using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;

namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// Single documentation asset entry discovered inside a staged Spider package.
/// </summary>
/// <param name="Path">Normalized package-relative path (forward slashes, inside documentation root).</param>
/// <param name="Title">First level-1 Markdown heading when available, otherwise the file name.</param>
/// <param name="Kind">Asset kind: <c>"markdown"</c> or <c>"image"</c>.</param>
/// <param name="ContentType">Validated MIME content type.</param>
/// <param name="SizeBytes">File length in bytes.</param>
public sealed record SpiderPackageDocFile(
    string Path,
    string Title,
    string Kind,
    string ContentType,
    long SizeBytes);

/// <summary>
/// Documentation index returned for a specific Spider package version.
/// </summary>
/// <param name="PackageId">Package identifier.</param>
/// <param name="Version">Package version string.</param>
/// <param name="HasDocumentation">Whether at least one allowed documentation file was found.</param>
/// <param name="Root">Normalized documentation root directory (defaults to <c>"docs"</c>).</param>
/// <param name="Entry">Resolved entry file relative path, or <see langword="null"/> if none exists.</param>
/// <param name="Files">Allowed documentation files sorted deterministically by path.</param>
public sealed record SpiderPackageDocsResponse(
    string PackageId,
    string Version,
    bool HasDocumentation,
    string Root,
    string? Entry,
    IReadOnlyList<SpiderPackageDocFile> Files);

/// <summary>
/// Error classification returned by <see cref="SpiderPackageMetadataProvider.TryResolveDocFile(string?, PluginVersionRecord, string?, out ResolvedSpiderDocFile?, out SpiderDocResolveErrorKind, out string?)"/>.
/// </summary>
public enum SpiderDocResolveErrorKind
{
    /// <summary>
    /// No error occurred.
    /// </summary>
    None = 0,

    /// <summary>
    /// The requested path failed validation, escaped the documentation root, used a symlink, or had a disallowed extension.
    /// </summary>
    InvalidPath = 1,

    /// <summary>
    /// The documentation root or requested file does not exist.
    /// </summary>
    NotFound = 2,

    /// <summary>
    /// The requested file exceeds the maximum allowed documentation file size.
    /// </summary>
    PayloadTooLarge = 3,
}

/// <summary>
/// Validated documentation file handle resolved on disk.
/// </summary>
public sealed record ResolvedSpiderDocFile(
    string FullPath,
    string RelativePath,
    string ContentType,
    long SizeBytes);

/// <summary>
/// Field-level metadata declared in <c>schemas/datasets.json</c>.
/// </summary>
public sealed record DatasetFieldSchemaMetadata(
    [property: JsonPropertyName("label")] string? Label = null,
    [property: JsonPropertyName("description")] string? Description = null,
    [property: JsonPropertyName("valueMap")] IReadOnlyDictionary<string, string>? ValueMap = null);

/// <summary>
/// Dataset-level metadata declared in <c>schemas/datasets.json</c>.
/// </summary>
public sealed record DatasetSchemaMetadata(
    [property: JsonPropertyName("displayName")] string? DisplayName = null,
    [property: JsonPropertyName("description")] string? Description = null,
    [property: JsonPropertyName("fields")] IReadOnlyDictionary<string, DatasetFieldSchemaMetadata>? Fields = null);

/// <summary>
/// Parsed and normalized dataset schema dictionary loaded from a Spider package.
/// </summary>
public sealed record DatasetSchemaCatalog(
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyDictionary<string, DatasetSchemaMetadata> Datasets)
{
    /// <summary>
    /// Attempts to match metadata for a registered dataset by <paramref name="schemaId"/>,
    /// its safe table slug, or its unqualified physical table name.
    /// </summary>
    public DatasetSchemaMetadata? FindDataset(string schemaId, string? tableName = null)
    {
        if (Datasets.Count == 0)
        {
            return null;
        }

        if (!string.IsNullOrWhiteSpace(schemaId))
        {
            if (Datasets.TryGetValue(schemaId.Trim(), out DatasetSchemaMetadata? direct))
            {
                return direct;
            }

            string slug = DatasetNaming.ToSafeTableSlug(schemaId);
            if (Datasets.TryGetValue(slug, out DatasetSchemaMetadata? bySlug))
            {
                return bySlug;
            }
        }

        if (!string.IsNullOrWhiteSpace(tableName))
        {
            string unqual = StripTablePrefix(tableName.Trim());
            if (Datasets.TryGetValue(unqual, out DatasetSchemaMetadata? byTable))
            {
                return byTable;
            }

            string fullUnqual = tableName.Contains('.')
                ? tableName[(tableName.LastIndexOf('.') + 1)..]
                : tableName;
            if (Datasets.TryGetValue(fullUnqual, out DatasetSchemaMetadata? byFullUnqual))
            {
                return byFullUnqual;
            }
        }

        return null;
    }

    private static string StripTablePrefix(string tableName)
    {
        string name = tableName.StartsWith("datasets.", StringComparison.OrdinalIgnoreCase)
            ? tableName["datasets.".Length..]
            : tableName;
        if (name.StartsWith("tbl_", StringComparison.OrdinalIgnoreCase))
        {
            return name["tbl_".Length..];
        }

        if (name.StartsWith("dataset_", StringComparison.OrdinalIgnoreCase))
        {
            return name["dataset_".Length..];
        }

        return name;
    }
}

/// <summary>
/// Safely inspects embedded documentation (<c>docs/</c>) and dataset schema dictionaries (<c>schemas/datasets.json</c>)
/// inside immutable staged Spider package directories.
/// </summary>
public static class SpiderPackageMetadataProvider
{
    /// <summary>
    /// Default documentation root directory relative to the package root.
    /// </summary>
    public const string DefaultDocsRoot = "docs";

    /// <summary>
    /// Default dataset schema dictionary path relative to the package root.
    /// </summary>
    public const string DefaultDatasetSchemaPath = "schemas/datasets.json";

    /// <summary>
    /// Maximum allowed size of an individual documentation asset (10 MiB).
    /// </summary>
    public const long MaxDocFileBytes = 10L * 1024 * 1024;

    private static readonly JsonSerializerOptions SchemaJsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
        ReadCommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
    };

    private static readonly Dictionary<string, (string Kind, string ContentType)> AllowedExtensions =
        new(StringComparer.OrdinalIgnoreCase)
        {
            [".md"] = ("markdown", "text/markdown; charset=utf-8"),
            [".markdown"] = ("markdown", "text/markdown; charset=utf-8"),
            [".txt"] = ("markdown", "text/plain; charset=utf-8"),
            [".png"] = ("image", "image/png"),
            [".jpg"] = ("image", "image/jpeg"),
            [".jpeg"] = ("image", "image/jpeg"),
            [".webp"] = ("image", "image/webp"),
            [".gif"] = ("image", "image/gif"),
        };

    private static readonly ConcurrentDictionary<(string PackageId, string Version, string ContentHash), DatasetSchemaCatalog?> SchemaCache = new();

    /// <summary>
    /// Resolves the immutable staged directory path using the exact naming algorithm of <see cref="SpiderPackageInstaller"/>.
    /// </summary>
    public static string ResolveStagedDirectory(
        string packagesRoot,
        string packageId,
        string version,
        string contentHash)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packagesRoot);
        ArgumentException.ThrowIfNullOrWhiteSpace(packageId);
        ArgumentException.ThrowIfNullOrWhiteSpace(version);
        ArgumentException.ThrowIfNullOrWhiteSpace(contentHash);

        string safePackageDir = SpiderPackageInstaller.SanitizeSegment(packageId);
        string shortHash = SpiderPackageInstaller.ExtractShortHash(contentHash);
        string safeVersionDir = $"{SpiderPackageInstaller.SanitizeSegment(version)}-{shortHash}";
        return Path.Combine(Path.GetFullPath(packagesRoot), safePackageDir, safeVersionDir);
    }

    /// <summary>
    /// Resolves the staged directory path for a persisted <see cref="PluginVersionRecord"/>,
    /// preferring its verified <see cref="PluginVersionRecord.ArtifactPath"/> when present on disk.
    /// </summary>
    public static string ResolveStagedDirectory(string? packagesRoot, PluginVersionRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);

        if (!string.IsNullOrWhiteSpace(record.ArtifactPath) && Directory.Exists(record.ArtifactPath))
        {
            return Path.GetFullPath(record.ArtifactPath);
        }

        if (string.IsNullOrWhiteSpace(packagesRoot))
        {
            return string.IsNullOrWhiteSpace(record.ArtifactPath) ? string.Empty : Path.GetFullPath(record.ArtifactPath);
        }

        return ResolveStagedDirectory(
            packagesRoot,
            record.VersionId.PackageId,
            record.VersionId.Version,
            record.VersionId.ContentHash);
    }

    /// <summary>
    /// Validates optional <c>datasetSchema</c> and <c>documentation</c> declarations inside <paramref name="packageDirectory"/>.
    /// Used by both <see cref="SpiderPackagePacker"/> and <see cref="SpiderPackageInstaller"/>.
    /// </summary>
    public static void ValidateDeclaredMetadata(string packageDirectory, SpiderPackageManifest manifest)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageDirectory);
        ArgumentNullException.ThrowIfNull(manifest);

        string rootFull = Path.GetFullPath(packageDirectory);

        if (!string.IsNullOrWhiteSpace(manifest.DatasetSchema))
        {
            string schemaRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.DatasetSchema);
            string schemaFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, schemaRel);
            if (!AreIntermediateSegmentsSafe(rootFull, schemaRel))
            {
                throw new SpiderPackageValidationException($"Declared datasetSchema '{manifest.DatasetSchema}' cannot traverse symlinks or reparse points.");
            }

            if (!File.Exists(schemaFull))
            {
                throw new SpiderPackageValidationException($"Declared datasetSchema '{manifest.DatasetSchema}' not found.");
            }

            SpiderPackagePathValidator.EnsureNoSymlinkEscape(rootFull, schemaFull);

            try
            {
                ReadOnlySpan<byte> jsonBytes = File.ReadAllBytes(schemaFull);
                if (jsonBytes.Length >= 3 && jsonBytes[0] == 0xEF && jsonBytes[1] == 0xBB && jsonBytes[2] == 0xBF)
                {
                    jsonBytes = jsonBytes[3..];
                }

                using JsonDocument _ = JsonDocument.Parse(jsonBytes.ToArray());
            }
            catch (JsonException ex)
            {
                throw new SpiderPackageValidationException($"Invalid datasetSchema JSON '{manifest.DatasetSchema}': {ex.Message}", ex);
            }
        }

        if (manifest.Documentation is not null)
        {
            string rawDocsRoot = string.IsNullOrWhiteSpace(manifest.Documentation.Root)
                ? DefaultDocsRoot
                : manifest.Documentation.Root;
            string docsRootRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(rawDocsRoot);
            _ = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, docsRootRel);

            if (!string.IsNullOrWhiteSpace(manifest.Documentation.Entry))
            {
                string entryRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.Documentation.Entry);
                if (!IsPathInsideRoot(entryRel, docsRootRel))
                {
                    throw new SpiderPackageValidationException(
                        $"Declared documentation.entry '{manifest.Documentation.Entry}' must be located inside documentation.root '{docsRootRel}'.");
                }

                string entryFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, entryRel);
                if (!AreIntermediateSegmentsSafe(rootFull, entryRel))
                {
                    throw new SpiderPackageValidationException(
                        $"Declared documentation.entry '{manifest.Documentation.Entry}' cannot traverse symlinks or reparse points.");
                }

                if (!File.Exists(entryFull))
                {
                    throw new SpiderPackageValidationException(
                        $"Declared documentation.entry '{manifest.Documentation.Entry}' not found.");
                }

                SpiderPackagePathValidator.EnsureNoSymlinkEscape(rootFull, entryFull);
            }
        }
    }

    /// <summary>
    /// Safely enumerates allowed documentation files for <paramref name="record"/>.
    /// </summary>
    public static SpiderPackageDocsResponse GetDocumentationIndex(string? packagesRoot, PluginVersionRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        string stagedDir = ResolveStagedDirectory(packagesRoot, record);
        SpiderPackageManifest? manifest = TryParseManifest(record.ManifestJson, stagedDir);
        return GetDocumentationIndex(
            stagedDir,
            record.VersionId.PackageId,
            record.VersionId.Version,
            manifest);
    }

    /// <summary>
    /// Safely enumerates allowed documentation files under the package's documentation root.
    /// </summary>
    public static SpiderPackageDocsResponse GetDocumentationIndex(
        string stagedDirectory,
        string packageId,
        string version,
        SpiderPackageManifest? manifest = null)
    {
        if (string.IsNullOrWhiteSpace(stagedDirectory) || !Directory.Exists(stagedDirectory))
        {
            return new SpiderPackageDocsResponse(packageId, version, false, DefaultDocsRoot, null, []);
        }

        manifest ??= TryParseManifest(null, stagedDirectory);
        string rawRoot = string.IsNullOrWhiteSpace(manifest?.Documentation?.Root)
            ? DefaultDocsRoot
            : manifest.Documentation.Root;

        string docsRootRel;
        string docsRootFull;
        try
        {
            docsRootRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(rawRoot);
            docsRootFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagedDirectory, docsRootRel);
        }
        catch (SpiderPackageValidationException)
        {
            return new SpiderPackageDocsResponse(packageId, version, false, DefaultDocsRoot, null, []);
        }

        if (!Directory.Exists(docsRootFull) || IsReparsePointOrSymlink(docsRootFull))
        {
            return new SpiderPackageDocsResponse(packageId, version, false, docsRootRel, null, []);
        }

        if (!AreIntermediateSegmentsSafe(stagedDirectory, docsRootRel))
        {
            return new SpiderPackageDocsResponse(packageId, version, false, docsRootRel, null, []);
        }

        List<SpiderPackageDocFile> files = [];
        EnumerationOptions enumOpts = new()
        {
            RecurseSubdirectories = true,
            IgnoreInaccessible = true,
            AttributesToSkip = FileAttributes.ReparsePoint,
        };

        string fullStaged = Path.GetFullPath(stagedDirectory);
        foreach (string filePath in Directory.EnumerateFiles(docsRootFull, "*", enumOpts))
        {
            try
            {
                if (IsReparsePointOrSymlink(filePath))
                {
                    continue;
                }

                SpiderPackagePathValidator.EnsureNoSymlinkEscape(docsRootFull, filePath);

                string ext = Path.GetExtension(filePath);
                if (!AllowedExtensions.TryGetValue(ext, out (string Kind, string ContentType) meta))
                {
                    continue;
                }

                FileInfo info = new(filePath);
                if (!info.Exists || info.Length > MaxDocFileBytes)
                {
                    continue;
                }

                string rel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(
                    Path.GetRelativePath(fullStaged, filePath));
                if (!IsPathInsideRoot(rel, docsRootRel))
                {
                    continue;
                }

                string title = ext.Equals(".md", StringComparison.OrdinalIgnoreCase) ||
                               ext.Equals(".markdown", StringComparison.OrdinalIgnoreCase)
                    ? ExtractMarkdownTitle(filePath)
                    : info.Name;

                files.Add(new SpiderPackageDocFile(rel, title, meta.Kind, meta.ContentType, info.Length));
            }
            catch (Exception ex) when (ex is SpiderPackageValidationException or IOException or UnauthorizedAccessException)
            {
                continue;
            }
        }

        files.Sort(static (a, b) => StringComparer.OrdinalIgnoreCase.Compare(a.Path, b.Path));

        if (files.Count == 0)
        {
            return new SpiderPackageDocsResponse(packageId, version, false, docsRootRel, null, []);
        }

        string? entry = ResolveEntryPath(files, docsRootRel, manifest?.Documentation?.Entry);
        return new SpiderPackageDocsResponse(packageId, version, true, docsRootRel, entry, files);
    }

    /// <summary>
    /// Strictly validates and resolves a documentation file inside <paramref name="record"/>'s documentation root.
    /// </summary>
    public static bool TryResolveDocFile(
        string? packagesRoot,
        PluginVersionRecord record,
        string? requestedPath,
        out ResolvedSpiderDocFile? resolved,
        out SpiderDocResolveErrorKind errorKind,
        out string? errorMessage)
    {
        ArgumentNullException.ThrowIfNull(record);
        string stagedDir = ResolveStagedDirectory(packagesRoot, record);
        SpiderPackageManifest? manifest = TryParseManifest(record.ManifestJson, stagedDir);
        return TryResolveDocFile(stagedDir, requestedPath, manifest, out resolved, out errorKind, out errorMessage);
    }

    /// <summary>
    /// Strictly validates and resolves a documentation file inside <paramref name="stagedDirectory"/>'s documentation root.
    /// Rejects traversal, rooted paths, symlinks, files outside the documentation root, and disallowed extensions (e.g., <c>.svg</c>, <c>.html</c>).
    /// </summary>
    public static bool TryResolveDocFile(
        string stagedDirectory,
        string? requestedPath,
        SpiderPackageManifest? manifest,
        out ResolvedSpiderDocFile? resolved,
        out SpiderDocResolveErrorKind errorKind,
        out string? errorMessage)
    {
        resolved = null;
        errorKind = SpiderDocResolveErrorKind.None;
        errorMessage = null;

        if (string.IsNullOrWhiteSpace(requestedPath))
        {
            errorKind = SpiderDocResolveErrorKind.InvalidPath;
            errorMessage = "Documentation file path is required.";
            return false;
        }

        if (string.IsNullOrWhiteSpace(stagedDirectory) || !Directory.Exists(stagedDirectory))
        {
            errorKind = SpiderDocResolveErrorKind.NotFound;
            errorMessage = "Package directory was not found.";
            return false;
        }

        manifest ??= TryParseManifest(null, stagedDirectory);
        string rawRoot = string.IsNullOrWhiteSpace(manifest?.Documentation?.Root)
            ? DefaultDocsRoot
            : manifest.Documentation.Root;

        string docsRootRel;
        string normalizedRel;
        string docsRootFull;
        string candidateFull;

        try
        {
            docsRootRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(rawRoot);
            normalizedRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(requestedPath);

            if (!IsPathInsideRoot(normalizedRel, docsRootRel))
            {
                errorKind = SpiderDocResolveErrorKind.InvalidPath;
                errorMessage = $"Documentation path '{requestedPath}' must reside inside '{docsRootRel}/'.";
                return false;
            }

            docsRootFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagedDirectory, docsRootRel);
            candidateFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagedDirectory, normalizedRel);
        }
        catch (SpiderPackageValidationException ex)
        {
            errorKind = SpiderDocResolveErrorKind.InvalidPath;
            errorMessage = ex.Message;
            return false;
        }

        string ext = Path.GetExtension(normalizedRel);
        if (!AllowedExtensions.TryGetValue(ext, out (string Kind, string ContentType) extMeta))
        {
            errorKind = SpiderDocResolveErrorKind.InvalidPath;
            errorMessage = $"File extension '{ext}' is not allowed in package documentation.";
            return false;
        }
        string contentType = extMeta.ContentType;

        if (!Directory.Exists(docsRootFull))
        {
            errorKind = SpiderDocResolveErrorKind.NotFound;
            errorMessage = "Package has no documentation directory.";
            return false;
        }

        if (!AreIntermediateSegmentsSafe(stagedDirectory, normalizedRel))
        {
            errorKind = SpiderDocResolveErrorKind.InvalidPath;
            errorMessage = "Symlinks or reparse points are not permitted in documentation paths.";
            return false;
        }

        FileInfo info = new(candidateFull);
        if (!info.Exists)
        {
            errorKind = SpiderDocResolveErrorKind.NotFound;
            errorMessage = $"Documentation file '{normalizedRel}' was not found.";
            return false;
        }

        if (IsReparsePointOrSymlink(candidateFull))
        {
            errorKind = SpiderDocResolveErrorKind.InvalidPath;
            errorMessage = "Symlinks or reparse points are not permitted in documentation paths.";
            return false;
        }

        try
        {
            SpiderPackagePathValidator.EnsureNoSymlinkEscape(docsRootFull, candidateFull);
        }
        catch (SpiderPackageValidationException ex)
        {
            errorKind = SpiderDocResolveErrorKind.InvalidPath;
            errorMessage = ex.Message;
            return false;
        }

        if (info.Length > MaxDocFileBytes)
        {
            errorKind = SpiderDocResolveErrorKind.PayloadTooLarge;
            errorMessage = $"Documentation file '{normalizedRel}' exceeds the maximum allowed size ({MaxDocFileBytes} bytes).";
            return false;
        }

        resolved = new ResolvedSpiderDocFile(candidateFull, normalizedRel, contentType, info.Length);
        return true;
    }

    /// <summary>
    /// Loads and caches the dataset field dictionary catalog (<c>schemas/datasets.json</c> by default) for <paramref name="record"/>.
    /// </summary>
    public static DatasetSchemaCatalog? GetDatasetSchemaCatalog(string? packagesRoot, PluginVersionRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        (string PackageId, string Version, string ContentHash) cacheKey =
            (record.VersionId.PackageId, record.VersionId.Version, record.VersionId.ContentHash);

        return SchemaCache.GetOrAdd(cacheKey, _ =>
        {
            string stagedDir = ResolveStagedDirectory(packagesRoot, record);
            SpiderPackageManifest? manifest = TryParseManifest(record.ManifestJson, stagedDir);
            return LoadDatasetSchemaCatalogCore(
                stagedDir,
                record.VersionId.PackageId,
                record.VersionId.Version,
                record.VersionId.ContentHash,
                manifest);
        });
    }

    /// <summary>
    /// Loads the dataset field dictionary catalog (<c>schemas/datasets.json</c> by default) directly from <paramref name="stagedDirectory"/> without caching.
    /// </summary>
    public static DatasetSchemaCatalog? LoadDatasetSchemaCatalog(
        string stagedDirectory,
        string packageId,
        string version,
        string contentHash = "",
        SpiderPackageManifest? manifest = null) =>
        LoadDatasetSchemaCatalogCore(stagedDirectory, packageId, version, contentHash, manifest);

    /// <summary>
    /// Enriches a <see cref="DatasetColumnInfo"/> with optional metadata from <paramref name="schema"/>,
    /// matching case-insensitively against both physical <see cref="DatasetColumnInfo.Name"/> and <see cref="DatasetColumnInfo.SourceName"/>.
    /// </summary>
    public static DatasetColumnInfo EnrichColumn(DatasetColumnInfo column, DatasetSchemaMetadata? schema)
    {
        ArgumentNullException.ThrowIfNull(column);
        if (schema?.Fields is null || schema.Fields.Count == 0)
        {
            return column;
        }

        DatasetFieldSchemaMetadata? meta = null;
        if (!string.IsNullOrWhiteSpace(column.Name))
        {
            schema.Fields.TryGetValue(column.Name, out meta);
        }

        if (meta is null && !string.IsNullOrWhiteSpace(column.SourceName))
        {
            schema.Fields.TryGetValue(column.SourceName, out meta);
        }

        if (meta is null)
        {
            return column;
        }

        return column with
        {
            Label = !string.IsNullOrWhiteSpace(meta.Label) ? meta.Label : column.Label,
            Description = !string.IsNullOrWhiteSpace(meta.Description) ? meta.Description : column.Description,
            ValueMap = meta.ValueMap is { Count: > 0 } ? meta.ValueMap : column.ValueMap,
        };
    }

    /// <summary>
    /// Enriches a <see cref="DatasetRegistryEntry"/> using <paramref name="catalog"/> when a matching dataset entry exists.
    /// </summary>
    public static DatasetRegistryEntry EnrichDatasetEntry(DatasetRegistryEntry entry, DatasetSchemaCatalog? catalog)
    {
        ArgumentNullException.ThrowIfNull(entry);
        DatasetSchemaMetadata? meta = catalog?.FindDataset(entry.SchemaId, entry.TableName);
        if (meta is null)
        {
            return entry;
        }

        DatasetColumnInfo[] enrichedCols = entry.Columns.Select(c => EnrichColumn(c, meta)).ToArray();
        return entry with
        {
            DisplayName = !string.IsNullOrWhiteSpace(meta.DisplayName) ? meta.DisplayName : entry.DisplayName,
            Description = !string.IsNullOrWhiteSpace(meta.Description) ? meta.Description : entry.Description,
            Columns = enrichedCols,
        };
    }

    /// <summary>
    /// Formats a <c>ValueMap</c> dictionary into a concise human-readable string (e.g., <c>"1=是, 2=否"</c>).
    /// </summary>
    public static string FormatValueMap(IReadOnlyDictionary<string, string>? valueMap)
    {
        if (valueMap is null || valueMap.Count == 0)
        {
            return string.Empty;
        }

        return string.Join(", ", valueMap.Select(static kv => $"{kv.Key}={kv.Value}"));
    }

    private static DatasetSchemaCatalog? LoadDatasetSchemaCatalogCore(
        string stagedDirectory,
        string packageId,
        string version,
        string contentHash,
        SpiderPackageManifest? manifest)
    {
        if (string.IsNullOrWhiteSpace(stagedDirectory) || !Directory.Exists(stagedDirectory))
        {
            return null;
        }

        manifest ??= TryParseManifest(null, stagedDirectory);
        string rawPath = string.IsNullOrWhiteSpace(manifest?.DatasetSchema)
            ? DefaultDatasetSchemaPath
            : manifest.DatasetSchema;

        string schemaRel;
        string schemaFull;
        try
        {
            schemaRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(rawPath);
            schemaFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagedDirectory, schemaRel);
        }
        catch (SpiderPackageValidationException)
        {
            return null;
        }

        if (!File.Exists(schemaFull) || !AreIntermediateSegmentsSafe(stagedDirectory, schemaRel) || IsReparsePointOrSymlink(schemaFull))
        {
            return null;
        }

        try
        {
            byte[] bytes = File.ReadAllBytes(schemaFull);
            if (bytes.Length >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF)
            {
                bytes = bytes[3..];
            }

            RawDatasetSchemaFile? raw = JsonSerializer.Deserialize<RawDatasetSchemaFile>(bytes, SchemaJsonOptions);
            if (raw?.Datasets is null || raw.Datasets.Count == 0)
            {
                return null;
            }

            Dictionary<string, DatasetSchemaMetadata> datasets = new(StringComparer.OrdinalIgnoreCase);
            foreach ((string key, DatasetSchemaMetadata? ds) in raw.Datasets)
            {
                if (string.IsNullOrWhiteSpace(key) || ds is null)
                {
                    continue;
                }

                Dictionary<string, DatasetFieldSchemaMetadata> fields = new(StringComparer.OrdinalIgnoreCase);
                if (ds.Fields is not null)
                {
                    foreach ((string fieldKey, DatasetFieldSchemaMetadata? fieldMeta) in ds.Fields)
                    {
                        if (!string.IsNullOrWhiteSpace(fieldKey) && fieldMeta is not null)
                        {
                            fields[fieldKey.Trim()] = fieldMeta;
                        }
                    }
                }

                datasets[key.Trim()] = new DatasetSchemaMetadata(ds.DisplayName, ds.Description, fields);
            }

            return datasets.Count == 0
                ? null
                : new DatasetSchemaCatalog(packageId, version, contentHash, datasets);
        }
        catch (Exception ex) when (ex is JsonException or IOException or UnauthorizedAccessException)
        {
            return null;
        }
    }

    private sealed record RawDatasetSchemaFile(
        [property: JsonPropertyName("datasets")] Dictionary<string, DatasetSchemaMetadata>? Datasets);

    private static SpiderPackageManifest? TryParseManifest(string? manifestJson, string? stagedDirectory)
    {
        if (!string.IsNullOrWhiteSpace(manifestJson))
        {
            try
            {
                return SpiderPackageManifest.ParseAndValidate(System.Text.Encoding.UTF8.GetBytes(manifestJson));
            }
            catch (SpiderPackageValidationException)
            {
            }
        }

        if (!string.IsNullOrWhiteSpace(stagedDirectory))
        {
            string manifestPath = Path.Combine(stagedDirectory, "spider.json");
            if (File.Exists(manifestPath) && !IsReparsePointOrSymlink(manifestPath))
            {
                try
                {
                    return SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(manifestPath));
                }
                catch (Exception ex) when (ex is SpiderPackageValidationException or IOException)
                {
                }
            }
        }

        return null;
    }

    private static string? ResolveEntryPath(
        IReadOnlyList<SpiderPackageDocFile> files,
        string docsRootRel,
        string? declaredEntry)
    {
        if (!string.IsNullOrWhiteSpace(declaredEntry))
        {
            try
            {
                string entryRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(declaredEntry);
                SpiderPackageDocFile? exact = files.FirstOrDefault(f => string.Equals(f.Path, entryRel, StringComparison.OrdinalIgnoreCase));
                if (exact is not null)
                {
                    return exact.Path;
                }
            }
            catch (SpiderPackageValidationException)
            {
            }
        }

        string defaultReadme = $"{docsRootRel}/README.md";
        SpiderPackageDocFile? readme = files.FirstOrDefault(f => string.Equals(f.Path, defaultReadme, StringComparison.OrdinalIgnoreCase));
        if (readme is not null)
        {
            return readme.Path;
        }

        SpiderPackageDocFile? firstMarkdown = files.FirstOrDefault(f => string.Equals(f.Kind, "markdown", StringComparison.Ordinal));
        return firstMarkdown?.Path ?? files[0].Path;
    }

    /// <summary>
    /// Reads and returns the optional parsed <c>configurationSchema</c> (e.g. <c>schemas/config.json</c>)
    /// declared inside the staged Spider package, or <see langword="null"/> when absent or unreadable.
    /// </summary>
    public static JsonElement? TryGetConfigurationSchema(string? packagesRoot, PluginVersionRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        string? stagedDir = ResolveStagedDirectory(packagesRoot, record);
        if (string.IsNullOrWhiteSpace(stagedDir) || !Directory.Exists(stagedDir))
        {
            return null;
        }

        SpiderPackageManifest? manifest = TryParseManifest(record.ManifestJson, stagedDir);
        string relPath = string.IsNullOrWhiteSpace(manifest?.ConfigurationSchema)
            ? "schemas/config.json"
            : manifest.ConfigurationSchema;

        try
        {
            string normalized = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(relPath);
            if (!AreIntermediateSegmentsSafe(stagedDir, normalized))
            {
                return null;
            }

            string fullPath = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagedDir, normalized);
            if (!File.Exists(fullPath) || IsReparsePointOrSymlink(fullPath))
            {
                return null;
            }

            SpiderPackagePathValidator.EnsureNoSymlinkEscape(stagedDir, fullPath);
            byte[] raw = File.ReadAllBytes(fullPath);
            ReadOnlySpan<byte> span = raw;
            if (span.Length >= 3 && span[0] == 0xEF && span[1] == 0xBB && span[2] == 0xBF)
            {
                span = span[3..];
            }

            using JsonDocument doc = JsonDocument.Parse(span.ToArray());
            return doc.RootElement.Clone();
        }
        catch (Exception ex) when (ex is SpiderPackageValidationException or IOException or UnauthorizedAccessException or JsonException)
        {
            return null;
        }
    }

    private static string ExtractMarkdownTitle(string filePath)
    {
        string fallback = Path.GetFileName(filePath);
        try
        {
            using StreamReader reader = new(filePath, System.Text.Encoding.UTF8, detectEncodingFromByteOrderMarks: true);
            string? line;
            int inspected = 0;
            while (inspected < 100 && (line = reader.ReadLine()) is not null)
            {
                inspected++;
                string trimmed = line.Trim();
                if (trimmed.Length > 2 && trimmed[0] == '#' && (trimmed[1] == ' ' || trimmed[1] == '\t'))
                {
                    string heading = trimmed[1..].Trim();
                    if (heading.Length > 0)
                    {
                        return heading;
                    }
                }
            }
        }
        catch (IOException)
        {
        }

        return fallback;
    }

    private static bool IsPathInsideRoot(string normalizedRelativePath, string normalizedRoot) =>
        normalizedRelativePath.StartsWith(normalizedRoot + "/", StringComparison.OrdinalIgnoreCase);

    private static bool AreIntermediateSegmentsSafe(string stagedDirectory, string normalizedRelativePath)
    {
        string current = Path.GetFullPath(stagedDirectory);
        string[] segments = normalizedRelativePath.Split('/', StringSplitOptions.RemoveEmptyEntries);
        foreach (string seg in segments)
        {
            current = Path.Combine(current, seg);
            if (!File.Exists(current) && !Directory.Exists(current))
            {
                break;
            }

            if (IsReparsePointOrSymlink(current))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsReparsePointOrSymlink(string path)
    {
        try
        {
            FileAttributes attrs = File.GetAttributes(path);
            if ((attrs & FileAttributes.ReparsePoint) != 0)
            {
                return true;
            }
        }
        catch (IOException)
        {
            return false;
        }

        if (Directory.Exists(path))
        {
            return new DirectoryInfo(path).LinkTarget is not null;
        }

        return new FileInfo(path).LinkTarget is not null;
    }
}
