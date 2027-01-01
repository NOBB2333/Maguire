using System.Collections.Concurrent;
using System.IO.Compression;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;

namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// Result of validating and staging a Spider package into an immutable content-addressed directory (<c>D05</c>).
/// </summary>
public sealed record InstalledSpiderPackage(
    SpiderVersionId VersionId,
    SpiderPackageManifest Manifest,
    string StagedDirectoryPath,
    string EntryAssemblyPath,
    string? PdbPath,
    PluginArtifactDescriptor ArtifactDescriptor,
    PluginVersionRecord? RegistryRecord);

/// <summary>
/// Validates compiled Spider directory packages and <c>.spider</c> ZIP archives against security, integrity,
/// SDK compatibility, and manifest gates, then stages them atomically into an immutable content-addressed
/// directory before registering in <see cref="IPluginRegistryStore"/> (<c>05-SPIDER-PACKAGE.md</c>, <c>D05</c>).
/// </summary>
public sealed class SpiderPackageInstaller
{
    private const string WritingMarkerFileName = ".writing";
    private const string VerifiedMarkerFileName = ".verified";
    private static readonly TimeSpan PublishLockTimeout = TimeSpan.FromSeconds(30);
    private static readonly ConcurrentDictionary<string, SemaphoreSlim> InProcessPublishGates = new(StringComparer.OrdinalIgnoreCase);

    private readonly SpiderPackageSecurityOptions _options;
    private readonly IPluginRegistryStore? _registryStore;

    /// <summary>
    /// Initializes a new <see cref="SpiderPackageInstaller"/>.
    /// </summary>
    /// <param name="options">Optional security and SDK compatibility options.</param>
    /// <param name="registryStore">Optional authoritative registry store for immediate version registration.</param>
    public SpiderPackageInstaller(
        SpiderPackageSecurityOptions? options = null,
        IPluginRegistryStore? registryStore = null)
    {
        _options = options ?? new SpiderPackageSecurityOptions();
        _options.Validate();
        _registryStore = registryStore;
    }

    /// <summary>
    /// Installs a package from either a compiled directory or a <c>.spider</c> ZIP archive.
    /// </summary>
    public ValueTask<InstalledSpiderPackage> InstallAsync(
        string sourcePath,
        string packagesRoot,
        bool isDevSession = false,
        string? devSessionId = null,
        DateTimeOffset? expiresAtUtc = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourcePath);

        if (Directory.Exists(sourcePath))
        {
            return InstallFromDirectoryAsync(sourcePath, packagesRoot, isDevSession, devSessionId, expiresAtUtc, ct);
        }

        if (File.Exists(sourcePath))
        {
            return InstallFromArchiveAsync(sourcePath, packagesRoot, isDevSession, devSessionId, expiresAtUtc, ct);
        }

        throw new SpiderPackageValidationException($"Package source '{sourcePath}' does not exist.");
    }

    /// <summary>
    /// Validates and atomically installs a compiled Spider directory package into <paramref name="packagesRoot"/>.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> InstallFromDirectoryAsync(
        string sourceDirectory,
        string packagesRoot,
        bool isDevSession = false,
        string? devSessionId = null,
        DateTimeOffset? expiresAtUtc = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(packagesRoot);

        string contentHash = SpiderPackageHasher.ComputeDirectoryHash(sourceDirectory, _options);
        string srcFull = Path.GetFullPath(sourceDirectory);

        string stagingDir = PrepareStagingDirectory(packagesRoot);
        try
        {
            long totalBytes = 0;
            int count = 0;
            HashSet<string> seenCaseInsensitivePaths = new(StringComparer.OrdinalIgnoreCase);
            foreach (string filePath in Directory.EnumerateFiles(srcFull, "*", SearchOption.AllDirectories))
            {
                ct.ThrowIfCancellationRequested();
                SpiderPackagePathValidator.EnsureNoSymlinkEscape(srcFull, filePath);

                string fileName = Path.GetFileName(filePath);
                if (SpiderPackagePathValidator.IsIncompleteMarker(fileName))
                {
                    throw new SpiderPackageValidationException(
                        $"Source directory '{sourceDirectory}' contains incomplete marker '{fileName}'.");
                }

                if (SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
                {
                    continue;
                }

                string rel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(Path.GetRelativePath(srcFull, filePath));
                if (!seenCaseInsensitivePaths.Add(rel))
                {
                    throw new SpiderPackageValidationException($"Package contains case-colliding path '{rel}'.");
                }

                if (_options.RejectFrameworkAssemblyDuplicates && SpiderPackagePathValidator.IsForbiddenFrameworkAssembly(rel))
                {
                    throw new SpiderPackageValidationException($"Package cannot bundle shared framework assembly '{rel}'.");
                }

                count++;
                if (count > _options.MaxEntryCount)
                {
                    throw new SpiderPackageValidationException($"Package exceeds MaxEntryCount ({_options.MaxEntryCount}).");
                }

                long len = new FileInfo(filePath).Length;
                if (len > _options.MaxEntryBytes)
                {
                    throw new SpiderPackageValidationException($"Entry '{rel}' exceeds MaxEntryBytes ({_options.MaxEntryBytes}).");
                }

                totalBytes += len;
                if (totalBytes > _options.MaxUncompressedBytes)
                {
                    throw new SpiderPackageValidationException($"Package exceeds MaxUncompressedBytes ({_options.MaxUncompressedBytes}).");
                }

                string dest = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagingDir, rel);
                Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
                File.Copy(filePath, dest, overwrite: true);
            }

            return await FinalizeStagedPackageAsync(
                stagingDir,
                packagesRoot,
                contentHash,
                isDevSession,
                devSessionId,
                expiresAtUtc,
                ct).ConfigureAwait(false);
        }
        catch
        {
            TryDeleteDirectory(stagingDir);
            throw;
        }
    }

    /// <summary>
    /// Validates and atomically installs a <c>.spider</c> ZIP archive into <paramref name="packagesRoot"/>.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> InstallFromArchiveAsync(
        string archivePath,
        string packagesRoot,
        bool isDevSession = false,
        string? devSessionId = null,
        DateTimeOffset? expiresAtUtc = null,
        CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentException.ThrowIfNullOrWhiteSpace(archivePath);
        ArgumentException.ThrowIfNullOrWhiteSpace(packagesRoot);

        string contentHash = SpiderPackageHasher.ComputeArchiveHash(archivePath, _options);
        string stagingDir = PrepareStagingDirectory(packagesRoot);

        try
        {
            using (FileStream fs = File.OpenRead(archivePath))
            using (ZipArchive archive = new(fs, ZipArchiveMode.Read, leaveOpen: false))
            {
                if (archive.Entries.Count > _options.MaxEntryCount)
                {
                    throw new SpiderPackageValidationException($"Archive exceeds MaxEntryCount ({_options.MaxEntryCount}).");
                }

                byte[] buffer = new byte[64 * 1024];
                long totalBytes = 0;
                int entryCount = 0;
                HashSet<string> seenCaseInsensitivePaths = new(StringComparer.OrdinalIgnoreCase);

                foreach (ZipArchiveEntry entry in archive.Entries)
                {
                    ct.ThrowIfCancellationRequested();

                    // Increment entry count BEFORE skipping directory entries to defeat directory-entry ZIP bombs.
                    entryCount++;
                    if (entryCount > _options.MaxEntryCount)
                    {
                        throw new SpiderPackageValidationException($"Archive exceeds MaxEntryCount ({_options.MaxEntryCount}).");
                    }

                    if (SpiderPackagePathValidator.IsUnixSymlink(entry))
                    {
                        throw new SpiderPackageValidationException(
                            $"Archive entry '{entry.FullName}' is a Unix symlink, which is forbidden.");
                    }

                    if (SpiderPackagePathValidator.IsRootDirectoryEntry(entry.FullName))
                    {
                        throw new SpiderPackageValidationException(
                            $"Archive contains illegal root directory entry '{entry.FullName}'.");
                    }

                    if (entry.FullName.EndsWith('/') || entry.FullName.EndsWith('\\'))
                    {
                        string trimmedDir = entry.FullName.TrimEnd('/', '\\');
                        if (!string.IsNullOrEmpty(trimmedDir))
                        {
                            _ = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(trimmedDir);
                        }

                        continue;
                    }

                    string fileName = Path.GetFileName(entry.FullName);
                    if (SpiderPackagePathValidator.IsIncompleteMarker(fileName))
                    {
                        throw new SpiderPackageValidationException(
                            $"Archive '{archivePath}' contains incomplete marker '{fileName}'.");
                    }

                    if (SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
                    {
                        continue;
                    }

                    string rel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(entry.FullName);
                    if (!seenCaseInsensitivePaths.Add(rel))
                    {
                        throw new SpiderPackageValidationException(
                            $"Archive contains case-colliding or duplicate entry '{rel}'.");
                    }

                    if (_options.RejectFrameworkAssemblyDuplicates && SpiderPackagePathValidator.IsForbiddenFrameworkAssembly(rel))
                    {
                        throw new SpiderPackageValidationException($"Package cannot bundle shared framework assembly '{rel}'.");
                    }

                    string dest = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagingDir, rel);
                    Directory.CreateDirectory(Path.GetDirectoryName(dest)!);

                    using Stream entryStream = entry.Open();
                    using FileStream outFs = new(dest, FileMode.CreateNew, FileAccess.Write, FileShare.None);

                    long entryBytes = 0;
                    int read;
                    while ((read = entryStream.Read(buffer, 0, buffer.Length)) > 0)
                    {
                        entryBytes += read;
                        totalBytes += read;

                        if (entryBytes > _options.MaxEntryBytes)
                        {
                            throw new SpiderPackageValidationException(
                                $"Archive entry '{rel}' exceeds MaxEntryBytes ({_options.MaxEntryBytes}).");
                        }

                        if (totalBytes > _options.MaxUncompressedBytes)
                        {
                            throw new SpiderPackageValidationException(
                                $"Archive exceeds MaxUncompressedBytes ({_options.MaxUncompressedBytes}).");
                        }

                        outFs.Write(buffer, 0, read);
                    }
                }
            }

            return await FinalizeStagedPackageAsync(
                stagingDir,
                packagesRoot,
                contentHash,
                isDevSession,
                devSessionId,
                expiresAtUtc,
                ct).ConfigureAwait(false);
        }
        catch (InvalidDataException ex)
        {
            TryDeleteDirectory(stagingDir);
            throw new SpiderPackageValidationException($"Corrupt .spider ZIP archive '{archivePath}': {ex.Message}", ex);
        }
        catch
        {
            TryDeleteDirectory(stagingDir);
            throw;
        }
    }

    /// <summary>
    /// Verifies that an already-staged package directory on disk is sealed (no <c>.writing</c> marker, valid <c>.verified</c> seal)
    /// and returns its parsed manifest and entry descriptor.
    /// </summary>
    public InstalledSpiderPackage VerifyStagedDirectory(string stagedDirectory)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stagedDirectory);
        if (!Directory.Exists(stagedDirectory))
        {
            throw new SpiderPackageValidationException($"Staged package directory '{stagedDirectory}' does not exist.");
        }

        string writingMarker = Path.Combine(stagedDirectory, WritingMarkerFileName);
        if (File.Exists(writingMarker))
        {
            throw new SpiderPackageValidationException($"Staged directory '{stagedDirectory}' is still incomplete (.writing present).");
        }

        string verifiedMarker = Path.Combine(stagedDirectory, VerifiedMarkerFileName);
        if (!File.Exists(verifiedMarker))
        {
            throw new SpiderPackageValidationException($"Staged directory '{stagedDirectory}' is missing .verified seal marker.");
        }

        string recordedHash = File.ReadAllText(verifiedMarker).Trim();
        string actualHash = SpiderPackageHasher.ComputeDirectoryHash(stagedDirectory, _options);
        if (!string.Equals(recordedHash, actualHash, StringComparison.Ordinal))
        {
            throw new SpiderPackageValidationException(
                $"Staged directory '{stagedDirectory}' integrity mismatch: expected '{recordedHash}', actual '{actualHash}'.");
        }

        SpiderPackageManifest manifest = ValidateStagedContents(stagedDirectory);
        SpiderVersionId versionId = new(manifest.PackageId, manifest.Version, recordedHash);
        string entryRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.EntryAssembly);
        string entryFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(stagedDirectory, entryRel);
        string? pdbPath = FindPdbPath(entryFull);
        PluginArtifactDescriptor descriptor = new(versionId, entryFull, pdbPath);

        return new InstalledSpiderPackage(
            versionId,
            manifest,
            Path.GetFullPath(stagedDirectory),
            entryFull,
            pdbPath,
            descriptor,
            RegistryRecord: null);
    }

    private async ValueTask<InstalledSpiderPackage> FinalizeStagedPackageAsync(
        string stagingDir,
        string packagesRoot,
        string contentHash,
        bool isDevSession,
        string? devSessionId,
        DateTimeOffset? expiresAtUtc,
        CancellationToken ct)
    {
        SpiderPackageManifest manifest = ValidateStagedContents(stagingDir);
        ValidateVersionNamespace(manifest.Version, isDevSession, devSessionId);

        string safePackageDir = SanitizeSegment(manifest.PackageId);
        string shortHash = ExtractShortHash(contentHash);
        string safeVersionDir = $"{SanitizeSegment(manifest.Version)}-{shortHash}";

        string packageContainer = Path.Combine(Path.GetFullPath(packagesRoot), safePackageDir);
        Directory.CreateDirectory(packageContainer);
        string targetDir = Path.Combine(packageContainer, safeVersionDir);

        // Seal staging directory: remove .writing, write .verified hash marker
        string writingMarker = Path.Combine(stagingDir, WritingMarkerFileName);
        if (File.Exists(writingMarker))
        {
            File.Delete(writingMarker);
        }

        string verifiedMarker = Path.Combine(stagingDir, VerifiedMarkerFileName);
        await File.WriteAllTextAsync(verifiedMarker, contentHash, ct).ConfigureAwait(false);

        string fullPackagesRoot = Path.GetFullPath(packagesRoot);
        string lockFilePath = Path.Combine(fullPackagesRoot, ".publish.lock");
        SemaphoreSlim inProcessGate = InProcessPublishGates.GetOrAdd(lockFilePath, static _ => new SemaphoreSlim(1, 1));
        await inProcessGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            using FileStream osPublishLock = await AcquireCrossProcessFileLockAsync(
                lockFilePath,
                PublishLockTimeout,
                ct).ConfigureAwait(false);

            if (Directory.Exists(targetDir))
            {
                string existingVerified = Path.Combine(targetDir, VerifiedMarkerFileName);
                if (!File.Exists(existingVerified) ||
                    !string.Equals(File.ReadAllText(existingVerified).Trim(), contentHash, StringComparison.Ordinal))
                {
                    throw new SpiderPackageValidationException(
                        $"Target immutable directory '{targetDir}' exists in an unsealed or conflicting state.");
                }

                TryDeleteDirectory(stagingDir);
            }
            else
            {
                try
                {
                    Directory.Move(stagingDir, targetDir);
                }
                catch (IOException) when (Directory.Exists(targetDir))
                {
                    TryDeleteDirectory(stagingDir);
                }
            }
        }
        finally
        {
            inProcessGate.Release();
        }

        SpiderVersionId versionId = new(manifest.PackageId, manifest.Version, contentHash);
        string entryRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.EntryAssembly);
        string entryFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(targetDir, entryRel);
        string? pdbPath = FindPdbPath(entryFull);
        PluginArtifactDescriptor descriptor = new(versionId, entryFull, pdbPath);

        PluginVersionRecord? registryRecord = null;
        if (_registryStore is not null)
        {
            IReadOnlyList<SpiderOperationManifestEntry> compiledOps = manifest.OperationMetadata is { Count: > 0 } existingOps
                ? existingOps
                : CollectibleAlcPluginLoader.ExtractCompiledOperationMetadata(entryFull, manifest);
            string operationsMetadataJson = SpiderPackageManifest.SerializeOperationMetadata(compiledOps);

            SpiderId[] spiderIds = manifest.Spiders.Select(static s => new SpiderId(s.Id)).ToArray();
            PluginVersionRegistration registration = new(
                versionId,
                manifest.SdkVersion,
                manifest.EntryAssembly,
                manifest.EntryType,
                manifest.ToJson(),
                targetDir,
                spiderIds,
                isDevSession,
                devSessionId,
                expiresAtUtc,
                PluginLifecycleState.Validated,
                operationsMetadataJson);

            registryRecord = await _registryStore.RegisterVersionAsync(registration, ct).ConfigureAwait(false);
        }

        return new InstalledSpiderPackage(
            versionId,
            manifest,
            targetDir,
            entryFull,
            pdbPath,
            descriptor,
            registryRecord);
    }

    private SpiderPackageManifest ValidateStagedContents(string directory)
    {
        string manifestPath = Path.Combine(directory, "spider.json");
        if (!File.Exists(manifestPath))
        {
            throw new SpiderPackageValidationException("Package is missing required spider.json manifest.");
        }

        SpiderPackageManifest manifest = SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(manifestPath));
        if (!_options.SdkCompatibility.IsCompatible(manifest.SdkVersion, out string sdkReason))
        {
            throw new SpiderPackageValidationException(sdkReason);
        }

        string entryRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.EntryAssembly);
        string entryFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(directory, entryRel);
        if (!File.Exists(entryFull))
        {
            throw new SpiderPackageValidationException($"Declared entryAssembly '{manifest.EntryAssembly}' is missing from package.");
        }

        SpiderPackagePacker.ValidateManagedAssemblyPeHeader(entryFull, entryRel);

        // Validate all root-level managed DLLs have valid PE headers (do not reject native DLLs under runtimes/*/native/)
        foreach (string dllPath in Directory.EnumerateFiles(directory, "*.dll", SearchOption.TopDirectoryOnly))
        {
            string fileName = Path.GetFileName(dllPath);
            SpiderPackagePacker.ValidateManagedAssemblyPeHeader(dllPath, fileName);
        }

        if (!string.IsNullOrWhiteSpace(manifest.ConfigurationSchema))
        {
            string schemaRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(manifest.ConfigurationSchema);
            string schemaFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(directory, schemaRel);
            if (!File.Exists(schemaFull))
            {
                throw new SpiderPackageValidationException($"Declared configurationSchema '{manifest.ConfigurationSchema}' is missing.");
            }

            try
            {
                using JsonDocument _ = JsonDocument.Parse(File.ReadAllBytes(schemaFull));
            }
            catch (JsonException ex)
            {
                throw new SpiderPackageValidationException(
                    $"Invalid configurationSchema JSON '{manifest.ConfigurationSchema}': {ex.Message}",
                    ex);
            }
        }

        SpiderPackageMetadataProvider.ValidateDeclaredMetadata(directory, manifest);
        SpiderPackageJsValidator.ValidateAndResolve(directory, manifest, verifyDeclaredHashes: true, securityOptions: _options);

        return manifest;
    }

    private static string PrepareStagingDirectory(string packagesRoot)
    {
        string stagingRoot = Path.Combine(Path.GetFullPath(packagesRoot), ".staging");
        Directory.CreateDirectory(stagingRoot);
        string stagingDir = Path.Combine(stagingRoot, Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(stagingDir);
        File.WriteAllText(Path.Combine(stagingDir, WritingMarkerFileName), DateTimeOffset.UtcNow.ToString("O"));
        return stagingDir;
    }

    private static void ValidateVersionNamespace(string version, bool isDevSession, string? devSessionId)
    {
        if (isDevSession)
        {
            if (!version.StartsWith("dev.", StringComparison.Ordinal))
            {
                throw new SpiderPackageValidationException($"Dev session version '{version}' must use the 'dev.<session>.<seq>' namespace.");
            }

            if (string.IsNullOrWhiteSpace(devSessionId))
            {
                throw new SpiderPackageValidationException("DevSessionId is required when installing a dev session package.");
            }
        }
        else if (version.StartsWith("dev.", StringComparison.Ordinal))
        {
            throw new SpiderPackageValidationException("Production package version cannot start with reserved 'dev.' prefix.");
        }
    }

    private static string? FindPdbPath(string entryAssemblyPath)
    {
        string pdb = Path.ChangeExtension(entryAssemblyPath, ".pdb");
        return File.Exists(pdb) ? pdb : null;
    }

    internal static string ExtractShortHash(string contentHash)
    {
        string hex = contentHash.StartsWith("sha256:", StringComparison.OrdinalIgnoreCase)
            ? contentHash["sha256:".Length..]
            : contentHash;
        return hex.Length >= 12 ? hex[..12] : hex;
    }

    internal static string SanitizeSegment(string value)
    {
        string trimmed = value.Trim();
        if (string.IsNullOrEmpty(trimmed) || trimmed is "." or "..")
        {
            throw new SpiderPackageValidationException($"Illegal package identifier segment '{value}'.");
        }

        char[] chars = trimmed.ToCharArray();
        for (int i = 0; i < chars.Length; i++)
        {
            char c = chars[i];
            if (!(char.IsLetterOrDigit(c) || c is '.' or '-' or '_'))
            {
                chars[i] = '_';
            }
        }

        string sanitized = new string(chars).TrimEnd('.', ' ');
        if (string.IsNullOrEmpty(sanitized) || sanitized is "." or "..")
        {
            throw new SpiderPackageValidationException($"Illegal sanitized package identifier segment '{value}'.");
        }

        return sanitized;
    }

    private static async ValueTask<FileStream> AcquireCrossProcessFileLockAsync(
        string lockFilePath,
        TimeSpan timeout,
        CancellationToken ct)
    {
        string? lockDir = Path.GetDirectoryName(lockFilePath);
        if (!string.IsNullOrWhiteSpace(lockDir))
        {
            Directory.CreateDirectory(lockDir);
        }

        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                return new FileStream(
                    lockFilePath,
                    FileMode.OpenOrCreate,
                    FileAccess.ReadWrite,
                    FileShare.None,
                    bufferSize: 1,
                    FileOptions.None);
            }
            catch (IOException) when (DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(10, ct).ConfigureAwait(false);
            }
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }
}
