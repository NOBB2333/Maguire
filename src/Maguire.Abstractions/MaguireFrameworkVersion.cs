using System.Reflection;

namespace Maguire.Abstractions;

/// <summary>
/// Provides compile-time and assembly identity metadata for the Maguire runtime framework.
/// </summary>
public static class MaguireFrameworkVersion
{
    /// <summary>
    /// Gets the canonical product name of the framework.
    /// </summary>
    public const string ProductName = "Maguire.Framework";

    /// <summary>
    /// Gets the target framework moniker enforced across the solution.
    /// </summary>
    public const string TargetFramework = "net11.0";

    /// <summary>
    /// Gets the C# language version enforced across the solution.
    /// </summary>
    public const string LanguageVersion = "15.0";

    /// <summary>
    /// Gets the informational version of the <c>Maguire.Abstractions</c> assembly.
    /// </summary>
    public static string AssemblyVersion { get; } =
        typeof(MaguireFrameworkVersion).Assembly
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
        ?? typeof(MaguireFrameworkVersion).Assembly.GetName().Version?.ToString()
        ?? "0.0.0";
}
