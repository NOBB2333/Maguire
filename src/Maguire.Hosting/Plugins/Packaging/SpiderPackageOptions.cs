namespace Maguire.Hosting.Plugins.Packaging;

/// <summary>
/// SDK version compatibility policy verified during plugin packaging and installation (<c>05-SPIDER-PACKAGE.md</c> §2–3).
/// </summary>
public sealed class SdkCompatibilityPolicy
{
    /// <summary>
    /// Gets the host SDK semantic version (defaults to <c>1.0.0</c>).
    /// </summary>
    public Version HostSdkVersion { get; init; } = new(1, 0, 0);

    /// <summary>
    /// Evaluates whether <paramref name="declaredSdkVersion"/> is compatible with <see cref="HostSdkVersion"/>.
    /// </summary>
    public bool IsCompatible(string declaredSdkVersion, out string reason)
    {
        if (string.IsNullOrWhiteSpace(declaredSdkVersion))
        {
            reason = "Declared sdkVersion is empty.";
            return false;
        }

        string normalized = declaredSdkVersion.Trim();
        int plusIdx = normalized.IndexOf('+', StringComparison.Ordinal);
        if (plusIdx >= 0)
        {
            normalized = normalized[..plusIdx];
        }

        int dashIdx = normalized.IndexOf('-', StringComparison.Ordinal);
        if (dashIdx >= 0)
        {
            normalized = normalized[..dashIdx];
        }

        if (!System.Version.TryParse(normalized, out Version? parsed))
        {
            reason = $"Invalid sdkVersion '{declaredSdkVersion}'.";
            return false;
        }

        int minor = Math.Max(0, parsed.Minor);
        int hostMinor = Math.Max(0, HostSdkVersion.Minor);
        if (parsed.Major != HostSdkVersion.Major)
        {
            reason = $"Incompatible sdkVersion '{declaredSdkVersion}': host requires major version {HostSdkVersion.Major}.x.";
            return false;
        }

        if (minor > hostMinor)
        {
            reason = $"Incompatible sdkVersion '{declaredSdkVersion}': host SDK minor version is {HostSdkVersion.Major}.{hostMinor}.";
            return false;
        }

        reason = string.Empty;
        return true;
    }
}

/// <summary>
/// Security, resource-limit, and integrity verification options for Spider package packing and staging
/// (<c>05-SPIDER-PACKAGE.md</c> §3, <c>TECHNICAL-SPEC.md</c> §13.3).
/// </summary>
public sealed class SpiderPackageSecurityOptions
{
    /// <summary>
    /// Gets the maximum total uncompressed byte budget permitted when validating or extracting a package (defaults to 128 MiB).
    /// </summary>
    public long MaxUncompressedBytes { get; init; } = 128L * 1024 * 1024;

    /// <summary>
    /// Gets the maximum number of file entries permitted in a package (defaults to 4096).
    /// </summary>
    public int MaxEntryCount { get; init; } = 4096;

    /// <summary>
    /// Gets the maximum byte size permitted for any single file entry (defaults to 64 MiB).
    /// </summary>
    public long MaxEntryBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Gets a value indicating whether packages bundling shared framework/SDK DLLs (<c>Maguire.Abstractions.dll</c>,
    /// <c>Maguire.Sdk.dll</c>, <c>System.Private.CoreLib.dll</c>) should be rejected (defaults to <see langword="true"/>).
    /// </summary>
    public bool RejectFrameworkAssemblyDuplicates { get; init; } = true;

    /// <summary>
    /// Gets the SDK compatibility policy enforced against <c>manifest.sdkVersion</c>.
    /// </summary>
    public SdkCompatibilityPolicy SdkCompatibility { get; init; } = new();

    /// <summary>
    /// Validates option bounds.
    /// </summary>
    public void Validate()
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxUncompressedBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxEntryCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(MaxEntryBytes);
    }
}
