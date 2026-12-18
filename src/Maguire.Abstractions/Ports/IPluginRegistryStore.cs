using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Exception thrown when attempting to register an existing production <c>(package_id, version)</c>
/// with a conflicting <c>content_hash</c> (<c>05-SPIDER-PACKAGE.md</c> §1, <c>D05</c>).
/// </summary>
public sealed class PluginDuplicateVersionException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="PluginDuplicateVersionException"/>.
    /// </summary>
    public PluginDuplicateVersionException(string packageId, string version, string existingHash, string attemptedHash)
        : base($"Production plugin version '{packageId}@{version}' is immutable (existing hash '{existingHash}', attempted '{attemptedHash}').")
    {
        PackageId = packageId;
        Version = version;
        ExistingHash = existingHash;
        AttemptedHash = attemptedHash;
    }

    /// <summary>
    /// Gets the conflicting package identifier.
    /// </summary>
    public string PackageId { get; }

    /// <summary>
    /// Gets the conflicting version string.
    /// </summary>
    public string Version { get; }

    /// <summary>
    /// Gets the already-registered content hash.
    /// </summary>
    public string ExistingHash { get; }

    /// <summary>
    /// Gets the conflicting attempted content hash.
    /// </summary>
    public string AttemptedHash { get; }
}

/// <summary>
/// Exception thrown on optimistic concurrency revision conflicts or invalid plugin registry operations.
/// </summary>
public sealed class PluginVersionConflictException : InvalidOperationException
{
    /// <summary>
    /// Initializes a new <see cref="PluginVersionConflictException"/>.
    /// </summary>
    public PluginVersionConflictException(string message)
        : base(message)
    {
    }
}

/// <summary>
/// Activation routing policy applied when switching the default active plugin version (<c>06-PLUGIN-RUNTIME.md</c> §2).
/// </summary>
public enum PluginActivationMode
{
    /// <summary>
    /// Default policy: atomically switches new Runs/Invocations to the new version while transitioning prior active
    /// versions to <see cref="PluginLifecycleState.Draining"/> so in-flight Runs finish cleanly.
    /// </summary>
    GracefulDrain = 0,

    /// <summary>
    /// Keeps prior active versions in <see cref="PluginLifecycleState.Active"/> while routing new default invocations
    /// to the newly activated version.
    /// </summary>
    Coexist = 1,

    /// <summary>
    /// Exclusive switch: fails if any other version of the package is currently <see cref="PluginLifecycleState.Active"/>
    /// or <see cref="PluginLifecycleState.Draining"/>.
    /// </summary>
    Exclusive = 2,
}

/// <summary>
/// Input model for atomically registering a validated Spider package version in <see cref="IPluginRegistryStore"/>.
/// </summary>
/// <param name="VersionId">Pinned package, version, and content hash identity.</param>
/// <param name="SdkVersion">Target Maguire SDK semantic version declared in <c>spider.json</c>.</param>
/// <param name="EntryAssembly">Relative entry assembly filename.</param>
/// <param name="EntryType">Declared registration type name.</param>
/// <param name="ManifestJson">Canonical serialized <c>spider.json</c> manifest payload.</param>
/// <param name="ArtifactPath">Immutable staged directory path on disk.</param>
/// <param name="SpiderIds">Spider identifiers exposed by this package.</param>
/// <param name="IsDevSession">Whether this registration belongs to an isolated development session.</param>
/// <param name="DevSessionId">Owning development session identifier when <paramref name="IsDevSession"/> is <see langword="true"/>.</param>
/// <param name="ExpiresAtUtc">Optional TTL expiration timestamp for isolated development versions.</param>
/// <param name="InitialState">Initial lifecycle state (defaults to <see cref="PluginLifecycleState.Validated"/>).</param>
/// <param name="OperationsMetadataJson">Optional verified compiled operation metadata JSON (<c>Schema V9</c>).</param>
public sealed record PluginVersionRegistration(
    SpiderVersionId VersionId,
    string SdkVersion,
    string EntryAssembly,
    string EntryType,
    string ManifestJson,
    string ArtifactPath,
    IReadOnlyList<SpiderId> SpiderIds,
    bool IsDevSession = false,
    string? DevSessionId = null,
    DateTimeOffset? ExpiresAtUtc = null,
    PluginLifecycleState InitialState = PluginLifecycleState.Validated,
    string? OperationsMetadataJson = null);

/// <summary>
/// Authoritative persisted record from <c>runtime.plugin_version</c> (<c>ADR-0005</c>).
/// </summary>
/// <param name="VersionId">Pinned package, version, and content hash identity.</param>
/// <param name="SdkVersion">Target Maguire SDK version.</param>
/// <param name="EntryAssembly">Entry assembly filename.</param>
/// <param name="EntryType">Registration entry type name.</param>
/// <param name="ManifestJson">Raw manifest JSON.</param>
/// <param name="ArtifactPath">Immutable staged package directory path.</param>
/// <param name="SpiderIds">Spider identifiers exposed by this version.</param>
/// <param name="State">Authoritative lifecycle state.</param>
/// <param name="IsDefaultActive">Whether this version is currently the default routing target for new Runs/Invocations.</param>
/// <param name="IsDevSession">Whether this version belongs to an isolated development session.</param>
/// <param name="DevSessionId">Owning development session identifier when applicable.</param>
/// <param name="ExpiresAtUtc">Optional development session expiration timestamp.</param>
/// <param name="FailureReason">Optional diagnostic reason when in a failed state.</param>
/// <param name="Revision">Monotonic optimistic concurrency revision.</param>
/// <param name="UpdatedAtUtc">UTC timestamp of last mutation.</param>
/// <param name="OperationsMetadataJson">Verified compiled operation metadata JSON (<c>Schema V9</c>).</param>
public sealed record PluginVersionRecord(
    SpiderVersionId VersionId,
    string SdkVersion,
    string EntryAssembly,
    string EntryType,
    string ManifestJson,
    string ArtifactPath,
    IReadOnlyList<SpiderId> SpiderIds,
    PluginLifecycleState State,
    bool IsDefaultActive,
    bool IsDevSession,
    string? DevSessionId,
    DateTimeOffset? ExpiresAtUtc,
    string? FailureReason,
    long Revision,
    DateTimeOffset UpdatedAtUtc,
    string? OperationsMetadataJson = null);

/// <summary>
/// Authoritative L2 persistence port for Spider plugin versions, activation routing, drain/freeze states,
/// and isolated development session versions (<c>05-SPIDER-PACKAGE.md</c>, <c>06-PLUGIN-RUNTIME.md</c>, <c>ADR-0005</c>).
/// Implemented in PostgreSQL 16 and SQLite WAL persistence adapters.
/// </summary>
public interface IPluginRegistryStore
{
    /// <summary>
    /// Atomically registers a staged plugin version.
    /// Production versions enforce <c>(package_id, version)</c> immutability: identical hash is idempotent;
    /// conflicting hash throws <see cref="PluginDuplicateVersionException"/>.
    /// Development versions (<c>dev.&lt;session&gt;.&lt;sequence&gt;</c>) never become default active.
    /// </summary>
    ValueTask<PluginVersionRecord> RegisterVersionAsync(
        PluginVersionRegistration registration,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically transitions a plugin version using <see cref="PluginStateMachine"/> and increments <c>revision</c>.
    /// </summary>
    ValueTask<PluginVersionRecord> TransitionStateAsync(
        SpiderVersionId versionId,
        PluginLifecycleState targetState,
        string? failureReason = null,
        long? expectedRevision = null,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically activates a loaded or frozen production version as the default routing target for new Runs/Invocations
    /// and applies <paramref name="mode"/> to prior active versions.
    /// </summary>
    ValueTask<PluginVersionRecord> ActivateVersionAsync(
        SpiderVersionId versionId,
        PluginActivationMode mode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default);

    /// <summary>
    /// Atomically freezes a plugin version (<see cref="PluginLifecycleState.Frozen"/>), clearing default routing
    /// and stopping new frontier claims while retaining pending tasks and on-disk artifacts for future resume.
    /// </summary>
    ValueTask<PluginVersionRecord> FreezeVersionAsync(
        SpiderVersionId versionId,
        string? reason = null,
        CancellationToken ct = default);

    /// <summary>
    /// Gets the authoritative record for a specific <see cref="SpiderVersionId"/>, or <see langword="null"/> if absent.
    /// </summary>
    ValueTask<PluginVersionRecord?> GetVersionAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);

    /// <summary>
    /// Resolves the current default active production version exposing <paramref name="spiderId"/>.
    /// Never returns development session versions.
    /// </summary>
    ValueTask<PluginVersionRecord?> ResolveDefaultVersionAsync(
        SpiderId spiderId,
        CancellationToken ct = default);

    /// <summary>
    /// Resolves an exact pinned <see cref="SpiderVersionId"/> (e.g., for an existing in-flight Run),
    /// returning it even when its lifecycle state is <see cref="PluginLifecycleState.Draining"/> or <see cref="PluginLifecycleState.Frozen"/>.
    /// </summary>
    ValueTask<PluginVersionRecord?> ResolvePinnedVersionAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default);

    /// <summary>
    /// Lists registered plugin versions, optionally filtered by <paramref name="packageId"/> and development session inclusion.
    /// </summary>
    ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(
        string? packageId = null,
        bool includeDevSessions = false,
        CancellationToken ct = default);

    /// <summary>
    /// Deletes expired development session version rows whose <c>expires_at &lt;= utcNow</c>.
    /// </summary>
    ValueTask<int> CleanupExpiredDevSessionsAsync(
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Returns a lightweight watermark of the highest production plugin <c>revision</c> and count of
    /// <c>Active</c> or <c>Draining</c> production versions so workers can detect changes without full list scans.
    /// </summary>
    ValueTask<(long MaxRevision, int ActiveOrDrainingCount)> GetRegistryRevisionWatermarkAsync(
        CancellationToken ct = default);

    /// <summary>
    /// Persists or backfills verified compiled operation metadata JSON for an existing registered plugin version (<c>Schema V9</c>).
    /// </summary>
    ValueTask UpdateOperationsMetadataAsync(
        SpiderVersionId versionId,
        string operationsMetadataJson,
        CancellationToken ct = default) =>
        ValueTask.CompletedTask;
}
