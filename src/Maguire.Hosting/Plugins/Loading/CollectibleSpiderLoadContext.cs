using System.Reflection;
using System.Runtime.Loader;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Hosting.Plugins.Loading;

/// <summary>
/// Isolated collectible <see cref="AssemblyLoadContext"/> for a single Spider package version
/// (<c>06-PLUGIN-RUNTIME.md</c> §1, <c>ADR-0005</c>).
/// Shares ONLY <c>Maguire.Abstractions</c>, <c>Maguire.Sdk</c>, and host/BCL shared framework assemblies
/// via <see cref="AssemblyLoadContext.Default"/>, isolating all plugin-private managed and native dependencies.
/// </summary>
internal sealed class CollectibleSpiderLoadContext : AssemblyLoadContext
{
    private static readonly HashSet<string> SharedHostAssemblies = new(StringComparer.OrdinalIgnoreCase)
    {
        "Maguire.Abstractions",
        "Maguire.Sdk",
        "System.Private.CoreLib",
        "System.Runtime",
        "netstandard",
        "mscorlib",
    };

    private readonly AssemblyDependencyResolver _resolver;
    private readonly string _packageDirectory;

    public CollectibleSpiderLoadContext(SpiderVersionId versionId, string entryAssemblyPath)
        : base(name: $"{versionId.PackageId}@{versionId.Version}#{versionId.ContentHash}", isCollectible: true)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(entryAssemblyPath);

        string fullEntryPath = Path.GetFullPath(entryAssemblyPath);
        _packageDirectory = Path.GetDirectoryName(fullEntryPath)
            ?? throw new InvalidOperationException($"Cannot determine package directory for '{entryAssemblyPath}'.");
        _resolver = new AssemblyDependencyResolver(fullEntryPath);
        EntryAssemblyPath = fullEntryPath;
        VersionId = versionId;
    }

    public SpiderVersionId VersionId { get; }

    public string EntryAssemblyPath { get; }

    /// <summary>
    /// Loads the plugin entry assembly (and optional matching portable PDB) via <see cref="AssemblyLoadContext.LoadFromStream(Stream, Stream?)"/>
    /// so the OS never retains memory-mapped disk file locks on Windows during unload and directory cleanup.
    /// </summary>
    public Assembly LoadEntryAssembly(string entryAssemblyPath)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entryAssemblyPath);
        string fullPath = Path.GetFullPath(entryAssemblyPath);
        return LoadAssemblyFromDiskStream(fullPath);
    }

    protected override Assembly? Load(AssemblyName assemblyName)
    {
        string? name = assemblyName.Name;
        if (string.IsNullOrWhiteSpace(name))
        {
            return null;
        }

        // Always share Maguire.Abstractions, Maguire.Sdk, and core BCL primitives from Default ALC.
        if (SharedHostAssemblies.Contains(name))
        {
            return null;
        }

        string? resolvedPath = _resolver.ResolveAssemblyToPath(assemblyName);
        if (resolvedPath is null)
        {
            string localCandidate = Path.Combine(_packageDirectory, $"{name}.dll");
            if (File.Exists(localCandidate))
            {
                resolvedPath = localCandidate;
            }
        }

        if (resolvedPath is not null)
        {
            return LoadAssemblyFromDiskStream(resolvedPath);
        }

        // Delegate remaining BCL/shared runtime assemblies to AssemblyLoadContext.Default.
        return null;
    }

    private Assembly LoadAssemblyFromDiskStream(string assemblyPath)
    {
        byte[] peBytes = File.ReadAllBytes(assemblyPath);
        using MemoryStream peStream = new(peBytes, writable: false);

        string pdbPath = Path.ChangeExtension(assemblyPath, ".pdb");
        if (File.Exists(pdbPath))
        {
            byte[] pdbBytes = File.ReadAllBytes(pdbPath);
            using MemoryStream pdbStream = new(pdbBytes, writable: false);
            return LoadFromStream(peStream, pdbStream);
        }

        return LoadFromStream(peStream);
    }

    protected override nint LoadUnmanagedDll(string unmanagedDllName)
    {
        string? libraryPath = _resolver.ResolveUnmanagedDllToPath(unmanagedDllName);
        return libraryPath is not null ? LoadUnmanagedDllFromPath(libraryPath) : nint.Zero;
    }
}
