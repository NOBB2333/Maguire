using Maguire.Abstractions.Ports;

namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// Validates and resolves declared <c>jsBundles</c> inside a Spider package directory (<c>ADR-0018</c>).
/// Rejects <c>node_modules</c> directories, path traversal, missing entry files, and digest mismatches.
/// </summary>
public static class SpiderPackageJsValidator
{
    /// <summary>
    /// Rejects any <c>node_modules</c> directory segment anywhere inside <paramref name="packageRoot"/>.
    /// </summary>
    public static void EnsureNoNodeModules(string packageRoot)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageRoot);
        string rootFull = Path.GetFullPath(packageRoot);
        EnumerationOptions opts = new()
        {
            MatchCasing = MatchCasing.CaseInsensitive,
            RecurseSubdirectories = true,
        };
        foreach (string dir in Directory.EnumerateDirectories(rootFull, "node_modules", opts))
        {
            string rel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(Path.GetRelativePath(rootFull, dir));
            throw new SpiderPackageValidationException(
                $"Package contains forbidden 'node_modules' directory at '{rel}'. Bundle dependencies locally before running pack (ADR-0018).");
        }
    }

    /// <summary>
    /// Validates all declared <c>jsBundles</c> in <paramref name="manifest"/>, verifies canonical SHA-256 digests when present,
    /// and returns resolved <see cref="JsBundleDescriptor"/> entries.
    /// </summary>
    public static IReadOnlyList<JsBundleDescriptor> ValidateAndResolve(
        string packageRoot,
        SpiderPackageManifest manifest,
        bool verifyDeclaredHashes = true,
        SpiderPackageSecurityOptions? securityOptions = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(packageRoot);
        ArgumentNullException.ThrowIfNull(manifest);

        EnsureNoNodeModules(packageRoot);

        if (manifest.JsBundles is not { Count: > 0 })
        {
            return Array.Empty<JsBundleDescriptor>();
        }

        string rootFull = Path.GetFullPath(packageRoot);
        List<JsBundleDescriptor> resolved = new(manifest.JsBundles.Count);

        foreach (SpiderJsBundleManifest bundle in manifest.JsBundles)
        {
            string relRoot = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(bundle.Root);
            if (!string.Equals(relRoot, "js", StringComparison.Ordinal) &&
                !relRoot.StartsWith("js/", StringComparison.Ordinal))
            {
                throw new SpiderPackageValidationException(
                    $"JS bundle '{bundle.Id}' root '{bundle.Root}' must reside under 'js/'.");
            }

            string relEntry = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(bundle.Entry);
            if (!relEntry.StartsWith(relRoot + "/", StringComparison.Ordinal))
            {
                throw new SpiderPackageValidationException(
                    $"JS bundle '{bundle.Id}' entry '{bundle.Entry}' escapes declared root '{bundle.Root}'.");
            }

            string bundleDirFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, relRoot);
            if (!Directory.Exists(bundleDirFull))
            {
                throw new SpiderPackageValidationException(
                    $"JS bundle '{bundle.Id}' root directory '{bundle.Root}' is missing.");
            }

            string entryFull = SpiderPackagePathValidator.ResolveSafeDestinationPath(rootFull, relEntry);
            if (!File.Exists(entryFull))
            {
                throw new SpiderPackageValidationException(
                    $"JS bundle '{bundle.Id}' entry file '{bundle.Entry}' is missing.");
            }

            string actualHash = SpiderPackageHasher.ComputeDirectoryHash(bundleDirFull, securityOptions);
            if (verifyDeclaredHashes)
            {
                if (string.IsNullOrWhiteSpace(bundle.Sha256))
                {
                    throw new SpiderPackageValidationException(
                        $"JS bundle '{bundle.Id}' is missing required sha256 digest. Re-pack the package with 'maguire pack'.");
                }

                if (!string.Equals(bundle.Sha256.Trim(), actualHash, StringComparison.Ordinal))
                {
                    throw new SpiderPackageValidationException(
                        $"JS bundle '{bundle.Id}' digest mismatch: expected '{bundle.Sha256}', actual '{actualHash}'.");
                }
            }

            resolved.Add(new JsBundleDescriptor(
                bundle.Id.Trim(),
                bundleDirFull,
                entryFull,
                bundle.Export.Trim(),
                bundle.Format.Trim(),
                string.IsNullOrWhiteSpace(bundle.EnvProfile) ? JsSandboxCapabilities.NodeV1 : bundle.EnvProfile.Trim(),
                bundle.TimeoutMs,
                bundle.MemoryLimitMb,
                actualHash));
        }

        return resolved;
    }

    /// <summary>
    /// Stamps computed bundle SHA-256 digests onto <paramref name="manifest"/> during packing.
    /// </summary>
    public static SpiderPackageManifest StampBundleHashes(
        string packageRoot,
        SpiderPackageManifest manifest,
        SpiderPackageSecurityOptions? securityOptions = null)
    {
        IReadOnlyList<JsBundleDescriptor> descriptors = ValidateAndResolve(
            packageRoot,
            manifest,
            verifyDeclaredHashes: false,
            securityOptions: securityOptions);

        if (descriptors.Count == 0 || manifest.JsBundles is null)
        {
            return manifest;
        }

        Dictionary<string, string> hashesById = descriptors.ToDictionary(static d => d.BundleId, static d => d.Sha256, StringComparer.Ordinal);
        SpiderJsBundleManifest[] stamped = manifest.JsBundles
            .Select(b => b with { Sha256 = hashesById[b.Id.Trim()] })
            .ToArray();
        return manifest with { JsBundles = stamped };
    }
}
