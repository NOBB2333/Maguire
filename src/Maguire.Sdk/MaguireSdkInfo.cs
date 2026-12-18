using Maguire.Abstractions;

namespace Maguire.Sdk;

/// <summary>
/// Provides SDK module metadata and verifies source generator integration for <c>Maguire.Sdk</c>.
/// </summary>
public static class MaguireSdkInfo
{
    /// <summary>
    /// Gets the canonical framework product name from <see cref="MaguireFrameworkVersion"/>.
    /// </summary>
    public static string FrameworkProduct => MaguireFrameworkVersion.ProductName;

    /// <summary>
    /// Gets the active Roslyn generator identifier emitted at compile time.
    /// </summary>
    public static string GeneratorName => Generated.MaguireGeneratorMetadata.GeneratorName;
}
