using System.IO.Compression;
using System.Reflection.PortableExecutable;
using System.Text;
using System.Text.Json;
using Maguire.Hosting.Plugins.Loading;

namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// Options controlling <see cref="SpiderPackagePacker.PackDirectory"/>.
/// </summary>
public sealed class SpiderPackagePackOptions
{
    /// <summary>
    /// Gets the security and SDK compatibility options enforced while packing.
    /// </summary>
    public SpiderPackageSecurityOptions Security { get; init; } = new();

    /// <summary>
    /// Gets a value indicating whether shared host assemblies (<c>Maguire.Abstractions.*</c>, <c>Maguire.Sdk.*</c>)
    /// present in a build output directory are excluded automatically from the archive (defaults to <see langword="true"/>).
    /// </summary>
    public bool ExcludeSharedFrameworkAssemblies { get; init; } = true;

    /// <summary>
    /// Gets the ZIP compression level (defaults to <see cref="CompressionLevel.Optimal"/>).
    /// </summary>
    public CompressionLevel CompressionLevel { get; init; } = CompressionLevel.Optimal;
}

/// <summary>
/// Outcome of packing a compiled Spider directory into a <c>.spider</c> ZIP archive (<c>D05</c>).
/// </summary>
public sealed record SpiderPackagePackResult(
    SpiderPackageManifest Manifest,
    string ContentHash,
    string OutputArchivePath,
    int EntryCount,
    long TotalUncompressedBytes);

/// <summary>
/// Validates a compiled Spider output directory and produces a deterministic <c>.spider</c> ZIP archive
/// (<c>05-SPIDER-PACKAGE.md</c> §1–3, <c>D05</c>).
/// </summary>
public static class SpiderPackagePacker
{
    private static readonly HashSet<string> SharedFrameworkFiles = new(StringComparer.OrdinalIgnoreCase)
    {
        "Maguire.Abstractions.dll",
        "Maguire.Abstractions.pdb",
        "Maguire.Abstractions.xml",
        "Maguire.Sdk.dll",
        "Maguire.Sdk.pdb",
        "Maguire.Sdk.xml",
    };

    /// <summary>
    /// Validates <paramref name="sourceDirectory"/> and packs it atomically into <paramref name="outputArchivePath"/>.
    /// </summary>
    public static SpiderPackagePackResult PackDirectory(
        string sourceDirectory,
        string outputArchivePath,
        SpiderPackagePackOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(outputArchivePath);

        if (!Directory.Exists(sourceDirectory))
        {
            throw new SpiderPackageValidationException($"Source package directory '{sourceDirectory}' does not exist.");
        }

        SpiderPackagePackOptions packOpts = options ?? new SpiderPackagePackOptions();
        packOpts.Security.Validate();

        string rootFull = Path.GetFullPath(sourceDirectory);
        string manifestPath = Path.Combine(rootFull, "spider.json");
        if (!File.Exists(manifestPath))
        {
            throw new SpiderPackageValidationException($"Missing spider.json in '{sourceDirectory}'.");
        }

        SpiderPackageManifest manifest = SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(manifestPath));
        if (!packOpts.Security.SdkCompatibility.IsCompatible(manifest.SdkVersion, out string sdkReason))
        {
            throw new SpiderPackageValidationException(sdkReason);
        }

        string entryRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.EntryAssembly);
        string entryFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, entryRel);
        if (!File.Exists(entryFull))
        {
            throw new SpiderPackageValidationException($"Declared entryAssembly '{manifest.EntryAssembly}' not found in '{sourceDirectory}'.");
        }

        ValidateManagedAssemblyPeHeader(entryFull, entryRel);

        IReadOnlyList<SpiderOperationManifestEntry> compiledMetadata =
            CollectibleAlcPluginLoader.ExtractCompiledOperationMetadata(entryFull, manifest);
        if (manifest.OperationMetadata is null || manifest.OperationMetadata.Count == 0)
        {
            manifest = manifest with { OperationMetadata = compiledMetadata };
            File.WriteAllText(
                manifestPath,
                manifest.ToJson(),
                new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
        }

        if (!string.IsNullOrWhiteSpace(manifest.ConfigurationSchema))
        {
            string schemaRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.ConfigurationSchema);
            string schemaFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, schemaRel);
            if (!File.Exists(schemaFull))
            {
                throw new SpiderPackageValidationException($"Declared configurationSchema '{manifest.ConfigurationSchema}' not found.");
            }

            try
            {
                using JsonDocument _ = JsonDocument.Parse(File.ReadAllBytes(schemaFull));
            }
            catch (JsonException ex)
            {
                throw new SpiderPackageValidationException($"Invalid configurationSchema JSON '{manifest.ConfigurationSchema}': {ex.Message}", ex);
            }
        }

        SpiderPackageMetadataProvider.ValidateDeclaredMetadata(rootFull, manifest);

        bool manifestUpdated = false;
        if (manifest.JsBundles is { Count: > 0 })
        {
            manifest = SpiderPackageJsValidator.StampBundleHashes(rootFull, manifest, packOpts.Security);
            manifestUpdated = true;
        }
        else
        {
            SpiderPackageJsValidator.EnsureNoNodeModules(rootFull);
        }

        if (manifestUpdated)
        {
            File.WriteAllText(
                manifestPath,
                manifest.ToJson(),
                new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
        }

        foreach (string dir in Directory.EnumerateDirectories(rootFull, "*", SearchOption.AllDirectories))
        {
            SpiderPackagePathValidator.EnsureNoSymlinkEscape(rootFull, dir);
        }

        List<(string RelativePath, string FullPath, long Length)> entries = [];
        long totalBytes = 0;

        foreach (string filePath in Directory.EnumerateFiles(rootFull, "*", SearchOption.AllDirectories))
        {
            SpiderPackagePathValidator.EnsureNoSymlinkEscape(rootFull, filePath);
            string fileName = Path.GetFileName(filePath);

            if (SpiderPackagePathValidator.IsIncompleteMarker(fileName))
            {
                throw new SpiderPackageValidationException($"Cannot pack directory containing incomplete marker '{fileName}'.");
            }

            if (SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
            {
                continue;
            }

            if (packOpts.ExcludeSharedFrameworkAssemblies && SharedFrameworkFiles.Contains(fileName))
            {
                continue;
            }

            string rel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(Path.GetRelativePath(rootFull, filePath));
            if (packOpts.Security.RejectFrameworkAssemblyDuplicates && SpiderPackagePathValidator.IsForbiddenFrameworkAssembly(rel))
            {
                throw new SpiderPackageValidationException($"Package cannot bundle shared framework assembly '{rel}'.");
            }

            long len = new FileInfo(filePath).Length;
            if (len > packOpts.Security.MaxEntryBytes)
            {
                throw new SpiderPackageValidationException($"Entry '{rel}' exceeds MaxEntryBytes ({packOpts.Security.MaxEntryBytes}).");
            }

            totalBytes += len;
            if (totalBytes > packOpts.Security.MaxUncompressedBytes)
            {
                throw new SpiderPackageValidationException($"Package exceeds MaxUncompressedBytes ({packOpts.Security.MaxUncompressedBytes}).");
            }

            entries.Add((rel, filePath, len));
            if (entries.Count > packOpts.Security.MaxEntryCount)
            {
                throw new SpiderPackageValidationException($"Package exceeds MaxEntryCount ({packOpts.Security.MaxEntryCount}).");
            }
        }

        entries.Sort(static (a, b) => StringComparer.Ordinal.Compare(a.RelativePath, b.RelativePath));

        string outFull = Path.GetFullPath(outputArchivePath);
        string? outDir = Path.GetDirectoryName(outFull);
        if (!string.IsNullOrWhiteSpace(outDir))
        {
            Directory.CreateDirectory(outDir);
        }

        string tempArchive = $"{outFull}.{Guid.NewGuid():N}.writing";
        try
        {
            using (FileStream outFs = new(tempArchive, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            using (ZipArchive zip = new(outFs, ZipArchiveMode.Create, leaveOpen: false))
            {
                foreach ((string rel, string fullPath, _) in entries)
                {
                    ZipArchiveEntry zipEntry = zip.CreateEntry(rel, packOpts.CompressionLevel);
                    using Stream entryStream = zipEntry.Open();
                    using FileStream inFs = File.OpenRead(fullPath);
                    inFs.CopyTo(entryStream);
                }
            }

            string contentHash = SpiderPackageHasher.ComputeArchiveHash(tempArchive, packOpts.Security);
            File.Move(tempArchive, outFull, overwrite: true);
            return new SpiderPackagePackResult(manifest, contentHash, outFull, entries.Count, totalBytes);
        }
        catch
        {
            TryDeleteFile(tempArchive);
            throw;
        }
    }

    internal static void ValidateManagedAssemblyPeHeader(string filePath, string relativePath)
    {
        try
        {
            using FileStream fs = File.OpenRead(filePath);
            using PEReader peReader = new(fs);
            if (!peReader.HasMetadata)
            {
                throw new SpiderPackageValidationException(
                    $"Assembly '{relativePath}' does not contain valid CLI metadata.");
            }
        }
        catch (SpiderPackageValidationException)
        {
            throw;
        }
        catch (Exception ex) when (ex is BadImageFormatException or IOException or InvalidDataException)
        {
            throw new SpiderPackageValidationException(
                $"Corrupt PE/CLI header in assembly '{relativePath}': {ex.Message}",
                ex);
        }
    }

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
}
