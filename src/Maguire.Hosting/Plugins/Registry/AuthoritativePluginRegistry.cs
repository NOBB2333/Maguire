using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Runtime.Observability;

namespace Maguire.Hosting.Plugins.Registry;

/// <summary>
/// Authoritative <see cref="IPluginRegistry"/> coordinating L2 persistence (<see cref="IPluginRegistryStore"/>),
/// atomic content-addressed staging (<see cref="SpiderPackageInstaller"/>), and collectible ALC loading/unloading
/// (<see cref="CollectibleAlcPluginLoader"/>) (<c>06-PLUGIN-RUNTIME.md</c>, <c>D05</c>, <c>D06</c>, <c>R07</c>).
/// </summary>
public sealed class AuthoritativePluginRegistry : IPluginRegistry
{
    private static readonly TimeSpan PeriodicFullReconcileInterval = TimeSpan.FromSeconds(30);
    private readonly IPluginRegistryStore _store;
    private readonly CollectibleAlcPluginLoader _loader;
    private readonly SpiderPackageInstaller _installer;
    private readonly SemaphoreSlim _reconcileGate = new(1, 1);
    private readonly ConcurrentDictionary<string, WorkerPluginStatusRecord> _localPluginStatuses = new(StringComparer.Ordinal);
    private WorkerPluginStatusRecord[]? _cachedPluginStatuses;
    private (long MaxRevision, int ActiveOrDrainingCount) _lastWatermark;
    private long _lastFullReconcileTimestamp;
    private bool _hasReconciled;

    /// <summary>
    /// Initializes a new <see cref="AuthoritativePluginRegistry"/>.
    /// </summary>
    public AuthoritativePluginRegistry(
        IPluginRegistryStore store,
        CollectibleAlcPluginLoader loader,
        SpiderPackageSecurityOptions? securityOptions = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(loader);

        _store = store;
        _loader = loader;
        _installer = new SpiderPackageInstaller(securityOptions, store);
    }

    /// <summary>
    /// Gets the underlying collectible ALC loader.
    /// </summary>
    public CollectibleAlcPluginLoader Loader => _loader;

    /// <summary>
    /// Gets the underlying authoritative persistence store.
    /// </summary>
    public IPluginRegistryStore Store => _store;

    /// <summary>
    /// Validates, atomically stages, registers in L2, and loads a directory or <c>.spider</c> ZIP package
    /// into an isolated collectible <see cref="System.Runtime.Loader.AssemblyLoadContext"/>.
    /// </summary>
    public async ValueTask<PluginVersionRecord> InstallAndLoadAsync(
        string sourcePath,
        string packagesRoot,
        bool activate = false,
        PluginActivationMode activationMode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default)
    {
        InstalledSpiderPackage installed = await _installer.InstallAsync(
            sourcePath,
            packagesRoot,
            isDevSession: false,
            devSessionId: null,
            expiresAtUtc: null,
            ct).ConfigureAwait(false);

        PluginVersionRecord registered = installed.RegistryRecord
            ?? throw new InvalidOperationException("Installer did not return a persisted PluginVersionRecord.");

        try
        {
            await _loader.LoadPackageAsync(installed, ct).ConfigureAwait(false);
            RecordLocalStatus(installed.VersionId, registered.SpiderIds, PluginLifecycleState.Loaded, sanitizedError: null);
        }
        catch (Exception ex)
        {
            RecordLocalStatus(installed.VersionId, registered.SpiderIds, PluginLifecycleState.LoadFailed, LogRedactor.SanitizeException(ex, 256));
            if (registered.State == PluginLifecycleState.Validated)
            {
                await _store.TransitionStateAsync(
                    installed.VersionId,
                    PluginLifecycleState.LoadFailed,
                    ex.Message,
                    ct: ct).ConfigureAwait(false);
            }

            throw;
        }

        PluginVersionRecord current = registered;
        current = await EnsureOperationsMetadataPersistedAsync(current, ct).ConfigureAwait(false);
        if (current.State == PluginLifecycleState.Validated)
        {
            current = await _store.TransitionStateAsync(
                installed.VersionId,
                PluginLifecycleState.Loaded,
                ct: ct).ConfigureAwait(false);
        }

        if (activate)
        {
            current = await ActivateVersionAsync(installed.VersionId, activationMode, ct).ConfigureAwait(false);
        }

        return current;
    }

    /// <summary>
    /// Installs and loads a directory package.
    /// </summary>
    public ValueTask<PluginVersionRecord> InstallAndLoadDirectoryAsync(
        string sourceDirectory,
        string packagesRoot,
        bool activate = false,
        PluginActivationMode activationMode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default) =>
        InstallAndLoadAsync(sourceDirectory, packagesRoot, activate, activationMode, ct);

    /// <summary>
    /// Installs and loads a <c>.spider</c> ZIP archive.
    /// </summary>
    public ValueTask<PluginVersionRecord> InstallAndLoadArchiveAsync(
        string archivePath,
        string packagesRoot,
        bool activate = false,
        PluginActivationMode activationMode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default) =>
        InstallAndLoadAsync(archivePath, packagesRoot, activate, activationMode, ct);

    /// <summary>
    /// Activates a loaded or frozen version for new Runs/Invocations using <paramref name="mode"/>.
    /// Ensures the package is loaded into a collectible ALC before switching routing.
    /// </summary>
    public async ValueTask<PluginVersionRecord> ActivateVersionAsync(
        SpiderVersionId versionId,
        PluginActivationMode mode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);

        PluginVersionRecord existing = await _store.GetVersionAsync(versionId, ct).ConfigureAwait(false)
            ?? throw new PluginVersionConflictException($"Plugin version '{versionId}' is not registered.");

        if (!_loader.IsLoaded(versionId))
        {
            try
            {
                InstalledSpiderPackage staged = _installer.VerifyStagedDirectory(existing.ArtifactPath);
                await _loader.LoadPackageAsync(staged, ct).ConfigureAwait(false);
                RecordLocalStatus(versionId, existing.SpiderIds, PluginLifecycleState.Loaded, sanitizedError: null);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                RecordLocalStatus(versionId, existing.SpiderIds, PluginLifecycleState.LoadFailed, LogRedactor.SanitizeException(ex, 256));
                throw;
            }
        }

        await EnsureOperationsMetadataPersistedAsync(existing, ct).ConfigureAwait(false);
        return await _store.ActivateVersionAsync(versionId, mode, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Resumes a <see cref="PluginLifecycleState.Frozen"/> plugin version back to <see cref="PluginLifecycleState.Active"/>
    /// (loading it from its retained immutable disk artifact if needed).
    /// </summary>
    public ValueTask<PluginVersionRecord> ResumeFrozenVersionAsync(
        SpiderVersionId versionId,
        PluginActivationMode mode = PluginActivationMode.Coexist,
        CancellationToken ct = default) =>
        ActivateVersionAsync(versionId, mode, ct);

    /// <summary>
    /// Initiates cooperative unload of a plugin version, preserving its on-disk immutable artifact,
    /// and records either <see cref="PluginLifecycleState.Unloaded"/> or honest <see cref="PluginLifecycleState.UnloadFailed"/>.
    /// </summary>
    public async ValueTask<PluginVersionRecord> UnloadAsync(SpiderVersionId versionId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);

        await _store.TransitionStateAsync(versionId, PluginLifecycleState.Unloading, ct: ct).ConfigureAwait(false);
        PluginLifecycleState resultState = await _loader.UnloadAsync(versionId, ct).ConfigureAwait(false);
        PluginUnloadDiagnostic? diag = _loader.GetLastUnloadDiagnostic(versionId);
        string? unloadError = resultState == PluginLifecycleState.UnloadFailed
            ? LogRedactor.Sanitize(diag?.Reason ?? "Collectible ALC remained alive.", 256)
            : null;
        PluginVersionRecord? existingRecord = await _store.GetVersionAsync(versionId, ct).ConfigureAwait(false);
        if (existingRecord is not null)
        {
            RecordLocalStatus(versionId, existingRecord.SpiderIds, resultState, unloadError);
        }

        return await _store.TransitionStateAsync(
            versionId,
            resultState,
            unloadError,
            ct: ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Reconciles in-process collectible ALCs on worker/host startup against authoritative L2 state,
    /// reloading all <see cref="PluginLifecycleState.Active"/> and <see cref="PluginLifecycleState.Draining"/> versions
    /// while keeping <see cref="PluginLifecycleState.Frozen"/> and <see cref="PluginLifecycleState.Unloaded"/> unloaded.
    /// </summary>
    public async ValueTask<int> ReconcileOnStartupAsync(CancellationToken ct = default)
    {
        await _reconcileGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            (long MaxRevision, int ActiveOrDrainingCount) watermark = await _store
                .GetRegistryRevisionWatermarkAsync(ct)
                .ConfigureAwait(false);
            int changed = await ReconcileCoreAsync(ct).ConfigureAwait(false);
            _lastWatermark = watermark;
            _lastFullReconcileTimestamp = Stopwatch.GetTimestamp();
            _hasReconciled = true;
            return changed;
        }
        finally
        {
            _reconcileGate.Release();
        }
    }

    /// <summary>
    /// Checks the cheap authoritative plugin registry revision watermark and incrementally loads newly
    /// <see cref="PluginLifecycleState.Active"/>/<see cref="PluginLifecycleState.Draining"/> versions or unloads
    /// <see cref="PluginLifecycleState.Unloaded"/> versions into the worker's collectible ALC loader (<c>Q07</c>).
    /// </summary>
    public async ValueTask<bool> ReconcileIfChangedAsync(CancellationToken ct = default)
    {
        (long MaxRevision, int ActiveOrDrainingCount) watermark = await _store
            .GetRegistryRevisionWatermarkAsync(ct)
            .ConfigureAwait(false);

        bool periodicDue = !_hasReconciled ||
            Stopwatch.GetElapsedTime(_lastFullReconcileTimestamp) >= PeriodicFullReconcileInterval;
        if (!periodicDue && watermark == _lastWatermark)
        {
            return false;
        }

        await _reconcileGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            watermark = await _store.GetRegistryRevisionWatermarkAsync(ct).ConfigureAwait(false);
            periodicDue = !_hasReconciled ||
                Stopwatch.GetElapsedTime(_lastFullReconcileTimestamp) >= PeriodicFullReconcileInterval;
            if (!periodicDue && watermark == _lastWatermark)
            {
                return false;
            }

            await ReconcileCoreAsync(ct).ConfigureAwait(false);
            _lastWatermark = watermark;
            _lastFullReconcileTimestamp = Stopwatch.GetTimestamp();
            _hasReconciled = true;
            return true;
        }
        finally
        {
            _reconcileGate.Release();
        }
    }

    /// <summary>
    /// Gets the authoritative per-worker plugin load/unload diagnostic status snapshot (<c>F04</c>).
    /// Cached until a local plugin status changes to eliminate per-telemetry sorting and allocation churn.
    /// </summary>
    public IReadOnlyList<WorkerPluginStatusRecord> GetLocalPluginStatuses()
    {
        WorkerPluginStatusRecord[]? cached = Volatile.Read(ref _cachedPluginStatuses);
        if (cached is not null)
        {
            return cached;
        }

        WorkerPluginStatusRecord[] built = _localPluginStatuses.Values
            .OrderBy(static s => s.PackageId, StringComparer.Ordinal)
            .ThenBy(static s => s.Version, StringComparer.Ordinal)
            .ToArray();
        Volatile.Write(ref _cachedPluginStatuses, built);
        return built;
    }

    private static string StatusKey(SpiderVersionId id) => $"{id.PackageId}|{id.Version}|{id.ContentHash}";

    private void RecordLocalStatus(
        SpiderVersionId versionId,
        IReadOnlyList<SpiderId> spiderIds,
        PluginLifecycleState state,
        string? sanitizedError)
    {
        _localPluginStatuses[StatusKey(versionId)] = new WorkerPluginStatusRecord(
            versionId.PackageId,
            versionId.Version,
            versionId.ContentHash,
            spiderIds.Select(static s => s.Value).ToArray(),
            state,
            sanitizedError,
            DateTimeOffset.UtcNow);
        Volatile.Write(ref _cachedPluginStatuses, null);
    }

    private async ValueTask<int> ReconcileCoreAsync(CancellationToken ct)
    {
        IReadOnlyList<PluginVersionRecord> versions = await _store.ListVersionsAsync(
            packageId: null,
            includeDevSessions: false,
            ct).ConfigureAwait(false);

        int changedCount = 0;
        Dictionary<SpiderVersionId, PluginVersionRecord> byId = new(versions.Count);
        foreach (PluginVersionRecord version in versions)
        {
            byId[version.VersionId] = version;
            if (version.State is PluginLifecycleState.Active or PluginLifecycleState.Draining)
            {
                if (!_loader.IsLoaded(version.VersionId))
                {
                    try
                    {
                        InstalledSpiderPackage staged = _installer.VerifyStagedDirectory(version.ArtifactPath);
                        await _loader.LoadPackageAsync(staged, ct).ConfigureAwait(false);
                        RecordLocalStatus(version.VersionId, version.SpiderIds, PluginLifecycleState.Loaded, sanitizedError: null);
                        changedCount++;
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        // Isolate missing/corrupt package failures so healthy packages on this worker still reconcile (F04/F06).
                        RecordLocalStatus(
                            version.VersionId,
                            version.SpiderIds,
                            PluginLifecycleState.LoadFailed,
                            LogRedactor.SanitizeException(ex, 256));
                        continue;
                    }
                }
                else
                {
                    RecordLocalStatus(version.VersionId, version.SpiderIds, PluginLifecycleState.Loaded, sanitizedError: null);
                }

                if (!HasValidCompleteOperationsMetadata(version.OperationsMetadataJson))
                {
                    try
                    {
                        PluginVersionRecord updated = await EnsureOperationsMetadataPersistedAsync(version, ct).ConfigureAwait(false);
                        if (!string.Equals(updated.OperationsMetadataJson, version.OperationsMetadataJson, StringComparison.Ordinal))
                        {
                            changedCount++;
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        RecordLocalStatus(
                            version.VersionId,
                            version.SpiderIds,
                            PluginLifecycleState.LoadFailed,
                            LogRedactor.SanitizeException(ex, 256));
                    }
                }
            }
        }

        foreach (PluginRegistrationRecord loaded in _loader.ListLoaded())
        {
            if (!byId.TryGetValue(loaded.VersionId, out PluginVersionRecord? record) ||
                record.State is PluginLifecycleState.Frozen
                             or PluginLifecycleState.Unloading
                             or PluginLifecycleState.Unloaded
                             or PluginLifecycleState.UnloadFailed
                             or PluginLifecycleState.ValidationFailed
                             or PluginLifecycleState.LoadFailed)
            {
                PluginLifecycleState unloadResult = await _loader.UnloadAsync(loaded.VersionId, ct).ConfigureAwait(false);
                PluginUnloadDiagnostic? diag = _loader.GetLastUnloadDiagnostic(loaded.VersionId);
                string? unloadError = unloadResult == PluginLifecycleState.UnloadFailed
                    ? LogRedactor.Sanitize(diag?.Reason ?? "Collectible ALC remained alive after unload.", 256)
                    : null;
                RecordLocalStatus(loaded.VersionId, loaded.SpiderIds, unloadResult, unloadError);
                changedCount++;
            }
        }

        return changedCount;
    }

    /// <summary>
    /// Resolves the current default active production version for <paramref name="spiderId"/>.
    /// </summary>
    public ValueTask<PluginVersionRecord?> ResolveDefaultVersionAsync(SpiderId spiderId, CancellationToken ct = default) =>
        _store.ResolveDefaultVersionAsync(spiderId, ct);

    /// <summary>
    /// Resolves an exact pinned <see cref="SpiderVersionId"/> (e.g., for an existing Run even when draining).
    /// </summary>
    public ValueTask<PluginVersionRecord?> ResolvePinnedVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) =>
        _store.ResolvePinnedVersionAsync(versionId, ct);

    /// <inheritdoc />
    public async ValueTask<PluginRegistrationRecord> RegisterAsync(
        PluginRegistrationRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        PluginVersionRecord? existing = await _store.GetVersionAsync(record.VersionId, ct).ConfigureAwait(false);
        if (existing is null)
        {
            throw new InvalidOperationException(
                $"Plugin '{record.VersionId}' must be staged via InstallAndLoadAsync or IPluginRegistryStore.RegisterVersionAsync.");
        }

        if (existing.State != record.State)
        {
            existing = await _store.TransitionStateAsync(record.VersionId, record.State, ct: ct).ConfigureAwait(false);
        }

        return ToRegistrationRecord(existing);
    }

    /// <inheritdoc />
    public async ValueTask<PluginRegistrationRecord> ActivateAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default)
    {
        PluginVersionRecord activated = await ActivateVersionAsync(versionId, PluginActivationMode.GracefulDrain, ct).ConfigureAwait(false);
        return ToRegistrationRecord(activated);
    }

    /// <inheritdoc />
    public async ValueTask<PluginRegistrationRecord> DrainAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default)
    {
        PluginVersionRecord drained = await _store.TransitionStateAsync(versionId, PluginLifecycleState.Draining, ct: ct).ConfigureAwait(false);
        return ToRegistrationRecord(drained);
    }

    /// <inheritdoc />
    public async ValueTask<PluginRegistrationRecord> FreezeAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default)
    {
        PluginVersionRecord frozen = await _store.FreezeVersionAsync(versionId, ct: ct).ConfigureAwait(false);
        return ToRegistrationRecord(frozen);
    }

    /// <inheritdoc />
    public async ValueTask<PluginRegistrationRecord?> GetAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default)
    {
        PluginVersionRecord? record = await _store.GetVersionAsync(versionId, ct).ConfigureAwait(false);
        return record is null ? null : ToRegistrationRecord(record);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PluginRegistrationRecord>> ListAsync(CancellationToken ct = default)
    {
        IReadOnlyList<PluginVersionRecord> records = await _store.ListVersionsAsync(
            packageId: null,
            includeDevSessions: false,
            ct).ConfigureAwait(false);
        return records.Select(ToRegistrationRecord).ToArray();
    }

    private async ValueTask<PluginVersionRecord> EnsureOperationsMetadataPersistedAsync(
        PluginVersionRecord record,
        CancellationToken ct)
    {
        if (HasValidCompleteOperationsMetadata(record.OperationsMetadataJson))
        {
            return record;
        }

        IReadOnlyList<LoadedSpiderMetadata>? loadedSpiders = _loader.TryGetLoadedSpiderMetadata(record.VersionId);
        if (loadedSpiders is null || loadedSpiders.Count == 0)
        {
            return record;
        }

        List<SpiderOperationManifestEntry> entries = [];
        foreach (LoadedSpiderMetadata spider in loadedSpiders.OrderBy(static s => s.SpiderId, StringComparer.Ordinal))
        {
            foreach (LoadedOperationMetadata op in spider.Operations.OrderBy(static o => o.OperationId, StringComparer.Ordinal))
            {
                entries.Add(new SpiderOperationManifestEntry(
                    op.OperationId,
                    op.IsOpenApi,
                    op.IsRetryable,
                    spider.SpiderId));
            }
        }

        string opsJson = SpiderPackageManifest.SerializeOperationMetadata(entries);
        await _store.UpdateOperationsMetadataAsync(record.VersionId, opsJson, ct).ConfigureAwait(false);
        return record with { OperationsMetadataJson = opsJson };
    }

    private static bool HasValidCompleteOperationsMetadata(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return false;
        }

        try
        {
            using JsonDocument doc = JsonDocument.Parse(json);
            if (doc.RootElement.ValueKind != JsonValueKind.Array || doc.RootElement.GetArrayLength() == 0)
            {
                return false;
            }

            HashSet<(string SpiderId, string OperationId)> seenScopedOps = [];
            HashSet<string> seenWildcardOps = new(StringComparer.Ordinal);
            HashSet<string> seenAllOps = new(StringComparer.Ordinal);

            foreach (JsonElement entry in doc.RootElement.EnumerateArray())
            {
                if (entry.ValueKind != JsonValueKind.Object)
                {
                    return false;
                }

                if (!entry.TryGetProperty("operationId", out JsonElement opIdEl) ||
                    opIdEl.ValueKind != JsonValueKind.String)
                {
                    return false;
                }

                string? opName = opIdEl.GetString();
                if (string.IsNullOrWhiteSpace(opName))
                {
                    return false;
                }

                string? entrySpiderId = null;
                if (entry.TryGetProperty("spiderId", out JsonElement spiderEl))
                {
                    if (spiderEl.ValueKind != JsonValueKind.String)
                    {
                        return false;
                    }

                    entrySpiderId = spiderEl.GetString();
                    if (string.IsNullOrWhiteSpace(entrySpiderId))
                    {
                        return false;
                    }
                }

                if (!entry.TryGetProperty("isOpenApi", out JsonElement openApiEl) ||
                    openApiEl.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return false;
                }

                if (!entry.TryGetProperty("isRetryable", out JsonElement retryEl) ||
                    retryEl.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    return false;
                }

                if (entrySpiderId is null)
                {
                    if (!seenAllOps.Add(opName))
                    {
                        return false;
                    }

                    seenWildcardOps.Add(opName);
                }
                else
                {
                    if (seenWildcardOps.Contains(opName) || !seenScopedOps.Add((entrySpiderId, opName)))
                    {
                        return false;
                    }

                    seenAllOps.Add(opName);
                }
            }

            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static PluginRegistrationRecord ToRegistrationRecord(PluginVersionRecord record) =>
        new(record.VersionId, record.State, record.SpiderIds, record.UpdatedAtUtc);
}
