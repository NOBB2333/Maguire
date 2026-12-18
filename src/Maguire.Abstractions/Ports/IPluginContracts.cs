using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Descriptor of a packaged spider plugin artifact (<c>06-PLUGIN-RUNTIME.md</c>).
/// </summary>
/// <param name="VersionId">Immutable package, version, and content hash identity.</param>
/// <param name="EntryAssemblyPath">Validated path to the entry plugin assembly.</param>
/// <param name="PdbPath">Optional symbol PDB path for remote debugging.</param>
public sealed record PluginArtifactDescriptor(
    SpiderVersionId VersionId,
    string EntryAssemblyPath,
    string? PdbPath = null);

/// <summary>
/// Authoritative registry record for a loaded or registered spider plugin version.
/// </summary>
/// <param name="VersionId">Pinned spider version identity.</param>
/// <param name="State">Current plugin lifecycle state.</param>
/// <param name="SpiderIds">Spider identifiers exposed by this package.</param>
/// <param name="UpdatedAtUtc">UTC timestamp of the last lifecycle update.</param>
public sealed record PluginRegistrationRecord(
    SpiderVersionId VersionId,
    PluginLifecycleState State,
    IReadOnlyList<SpiderId> SpiderIds,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Port for validating, loading, and cooperatively unloading isolated plugin assemblies (<c>06-PLUGIN-RUNTIME.md</c>).
/// Implemented in <c>Maguire.Hosting/Plugins</c>.
/// </summary>
public interface IPluginLoader
{
    /// <summary>
    /// Validates artifact hash, manifest, and entry assembly metadata.
    /// </summary>
    ValueTask<bool> ValidateAsync(
        PluginArtifactDescriptor artifact,
        CancellationToken ct = default);

    /// <summary>
    /// Loads a validated plugin artifact into an isolated collectible load context.
    /// </summary>
    ValueTask<PluginRegistrationRecord> LoadAsync(
        PluginArtifactDescriptor artifact,
        CancellationToken ct = default);

    /// <summary>
    /// Initiates cooperative unload of a drained plugin version and reports whether reclamation succeeded.
    /// </summary>
    ValueTask<PluginLifecycleState> UnloadAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);
}

/// <summary>
/// Port for managing pinned spider package versions, activation routing, drain, and freeze (<c>06-PLUGIN-RUNTIME.md</c>).
/// </summary>
public interface IPluginRegistry
{
    /// <summary>
    /// Registers a plugin version record.
    /// </summary>
    ValueTask<PluginRegistrationRecord> RegisterAsync(
        PluginRegistrationRecord record,
        CancellationToken ct = default);

    /// <summary>
    /// Activates a loaded plugin version for new Runs and Invocations.
    /// </summary>
    ValueTask<PluginRegistrationRecord> ActivateAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions an active plugin version to <see cref="PluginLifecycleState.Draining"/>.
    /// </summary>
    ValueTask<PluginRegistrationRecord> DrainAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);

    /// <summary>
    /// Transitions a plugin version to <see cref="PluginLifecycleState.Frozen"/>.
    /// </summary>
    ValueTask<PluginRegistrationRecord> FreezeAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);

    /// <summary>
    /// Gets the registration record for a specific plugin version.
    /// </summary>
    ValueTask<PluginRegistrationRecord?> GetAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);

    /// <summary>
    /// Lists all registered plugin versions.
    /// </summary>
    ValueTask<IReadOnlyList<PluginRegistrationRecord>> ListAsync(
        CancellationToken ct = default);
}
