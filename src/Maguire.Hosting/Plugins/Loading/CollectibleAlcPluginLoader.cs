using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.Loader;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Sdk;

namespace Maguire.Hosting.Plugins.Loading;

/// <summary>
/// Configuration options for <see cref="CollectibleAlcPluginLoader"/>.
/// </summary>
public sealed class CollectibleAlcPluginLoaderOptions
{
    /// <summary>
    /// Gets the maximum time to wait for active execution leases to drain before initiating <c>Unload()</c>
    /// (defaults to 10 seconds).
    /// </summary>
    public TimeSpan UnloadDrainTimeout { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Gets the maximum bounded GC verification rounds used to confirm collectible ALC reclamation
    /// (defaults to 12 rounds).
    /// </summary>
    public int MaxGcVerificationRounds { get; init; } = 12;

    /// <summary>
    /// Gets the delay between GC verification rounds when an ALC has not yet cleared (defaults to 5 ms).
    /// </summary>
    public TimeSpan GcVerificationInterval { get; init; } = TimeSpan.FromMilliseconds(5);
}

/// <summary>
/// Pure-data metadata snapshot of a loaded <c>[SpiderOperation]</c> without retaining any CLR <see cref="Type"/> or delegate references.
/// </summary>
public sealed record LoadedOperationMetadata(
    string OperationId,
    string InputType,
    string OutputType,
    bool HasTypedInput,
    bool HasTypedOutput,
    bool IsOpenApi,
    bool IsRetryable,
    string? Description);

/// <summary>
/// Pure-data metadata snapshot of a loaded <see cref="Spider"/> definition without retaining any CLR references.
/// </summary>
public sealed record LoadedSpiderMetadata(
    string SpiderId,
    IReadOnlyList<LoadedOperationMetadata> Operations,
    IReadOnlyList<string> HandlerIds,
    string? DisplayName = null);

/// <summary>
/// Diagnostic status of the most recent unload attempt for a <see cref="SpiderVersionId"/>.
/// </summary>
public sealed record PluginUnloadDiagnostic(
    SpiderVersionId VersionId,
    PluginLifecycleState ResultingState,
    int GcRoundsExecuted,
    string Reason,
    DateTimeOffset CompletedAtUtc);

/// <summary>
/// Scoped execution lease pinning a loaded plugin slot while an operation, handler, or seed runs.
/// </summary>
public sealed class PluginExecutionLease : IDisposable
{
    private LoadedPluginSlot? _slot;

    internal PluginExecutionLease(LoadedPluginSlot slot)
    {
        _slot = slot;
    }

    internal SdkSpiderPackageExecutor CreateExecutor(
        IRequestExecutor requestExecutor,
        ISpiderAssetClient? assetClient = null,
        IJsSandbox? jsSandbox = null,
        IResourceGovernor? resourceGovernor = null)
    {
        LoadedPluginSlot slot = _slot ?? throw new ObjectDisposedException(nameof(PluginExecutionLease));
        return slot.CreateExecutor(requestExecutor, assetClient, jsSandbox, resourceGovernor);
    }

    /// <inheritdoc />
    public void Dispose()
    {
        LoadedPluginSlot? slot = Interlocked.Exchange(ref _slot, null);
        slot?.ReleaseLease();
    }
}

internal sealed class LoadedPluginSlot
{
    private CollectibleSpiderLoadContext? _context;
    private ISpiderPackageRegistration? _registration;
    private int _activeLeases;
    private int _unloading;

    public LoadedPluginSlot(
        PluginVersionKey key,
        PluginArtifactDescriptor artifact,
        CollectibleSpiderLoadContext context,
        ISpiderPackageRegistration registration,
        PluginRegistrationRecord record,
        IReadOnlyList<string>? requiredCapabilities = null)
    {
        Key = key;
        Artifact = artifact;
        _context = context;
        _registration = registration;
        Record = record;
        RequiredCapabilities = requiredCapabilities ?? Array.Empty<string>();
        WeakReference = new WeakReference(context, trackResurrection: false);
    }

    public PluginVersionKey Key { get; }

    public PluginArtifactDescriptor Artifact { get; }

    public PluginRegistrationRecord Record { get; }

    public IReadOnlyList<string> RequiredCapabilities { get; }

    public WeakReference WeakReference { get; }

    public int ActiveLeases => Volatile.Read(ref _activeLeases);

    public bool IsUnloading => Volatile.Read(ref _unloading) != 0;

    public TaskCompletionSource<PluginLifecycleState> UnloadCompletion { get; private set; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public bool TryAcquireLease()
    {
        if (Volatile.Read(ref _unloading) != 0)
        {
            return false;
        }

        Interlocked.Increment(ref _activeLeases);
        if (Volatile.Read(ref _unloading) != 0)
        {
            Interlocked.Decrement(ref _activeLeases);
            return false;
        }

        return true;
    }

    public void ReleaseLease() => Interlocked.Decrement(ref _activeLeases);

    public void MarkUnloading() => Interlocked.Exchange(ref _unloading, 1);

    public TaskCompletionSource<PluginLifecycleState> ResetUnloadingForRetry()
    {
        TaskCompletionSource<PluginLifecycleState> previous = UnloadCompletion;
        UnloadCompletion = new TaskCompletionSource<PluginLifecycleState>(TaskCreationOptions.RunContinuationsAsynchronously);
        Interlocked.Exchange(ref _unloading, 0);
        return previous;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    public IReadOnlyList<LoadedSpiderMetadata> GetSpiderMetadataSnapshot()
    {
        ISpiderPackageRegistration reg = _registration
            ?? throw new InvalidOperationException($"Plugin '{Artifact.VersionId}' has been detached for unload.");
        return reg.Spiders.Select(static s => new LoadedSpiderMetadata(
            s.Id,
            s.Operations.Select(static o => new LoadedOperationMetadata(
                o.Id,
                o.InputTypeName,
                o.OutputTypeName,
                o.HasTypedInput,
                o.HasTypedOutput,
                o.IsOpenApi,
                o.IsRetryable,
                o.Description)).ToArray(),
            s.Handlers.Select(static h => h.Id).ToArray(),
            s.Metadata.TryGetValue("displayName", out string? displayName) && !string.IsNullOrWhiteSpace(displayName)
                ? displayName.Trim()
                : null)).ToArray();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    public SdkSpiderPackageExecutor CreateExecutor(
        IRequestExecutor requestExecutor,
        ISpiderAssetClient? assetClient,
        IJsSandbox? jsSandbox = null,
        IResourceGovernor? resourceGovernor = null)
    {
        ISpiderPackageRegistration reg = _registration
            ?? throw new InvalidOperationException($"Plugin '{Artifact.VersionId}' has been detached for unload.");
        return new SdkSpiderPackageExecutor(requestExecutor, Artifact.VersionId, reg, assetClient, jsSandbox, resourceGovernor);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    public WeakReference DetachAndUnload()
    {
        _registration = null;
        CollectibleSpiderLoadContext? ctx = Interlocked.Exchange(ref _context, null);
        if (ctx is not null)
        {
            EvictCachesForContext(ctx);
            ctx.Unload();
            ctx = null;
        }

        return WeakReference;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal static void EvictCachesForContext(CollectibleSpiderLoadContext ctx)
    {
        foreach (Assembly asm in ctx.Assemblies)
        {
            System.ComponentModel.TypeDescriptor.Refresh(asm);
        }

        // Surgical per-ALC System.Text.Json cache eviction: removes ONLY this unloading ALC's entries
        // without calling global JsonSerializerOptionsUpdateHandler.ClearCache on sibling ALCs.
        SpiderJsonDefaults.ReleaseCollectibleContext(ctx);
    }
}

internal readonly record struct PluginVersionKey(string PackageId, string Version, string ContentHash)
{
    public static PluginVersionKey From(SpiderVersionId id) => new(id.PackageId, id.Version, id.ContentHash);
}

/// <summary>
/// Single production <see cref="IPluginLoader"/> backed by native BCL collectible
/// <see cref="AssemblyLoadContext"/> and <see cref="AssemblyDependencyResolver"/>
/// (<c>06-PLUGIN-RUNTIME.md</c> §1–2, <c>ADR-0005</c>).
/// </summary>
public sealed class CollectibleAlcPluginLoader : IPluginLoader, IDisposable
{
    private readonly CollectibleAlcPluginLoaderOptions _options;
    private readonly SpiderPackageSecurityOptions _securityOptions;
    private readonly IJsSandbox _jsSandbox;
    private readonly Func<IReadOnlyCollection<string>>? _hostCapabilitiesProvider;
    private readonly ConcurrentDictionary<PluginVersionKey, LoadedPluginSlot> _slots = new();
    private readonly Dictionary<PluginVersionKey, List<WeakReference>> _pendingUnloadWeakRefs = new();
    private readonly ConcurrentDictionary<PluginVersionKey, PluginUnloadDiagnostic> _unloadDiagnostics = new();
    private readonly Lock _lifecycleGate = new();

    /// <summary>
    /// Initializes a new <see cref="CollectibleAlcPluginLoader"/>.
    /// </summary>
    public CollectibleAlcPluginLoader(
        CollectibleAlcPluginLoaderOptions? options = null,
        SpiderPackageSecurityOptions? securityOptions = null,
        IJsSandbox? jsSandbox = null,
        Func<IReadOnlyCollection<string>>? hostCapabilitiesProvider = null)
    {
        _options = options ?? new CollectibleAlcPluginLoaderOptions();
        _securityOptions = securityOptions ?? new SpiderPackageSecurityOptions();
        _jsSandbox = jsSandbox ?? DisabledJsSandbox.Instance;
        _hostCapabilitiesProvider = hostCapabilitiesProvider;
    }

    private HashSet<string> GetEffectiveHostCapabilities()
    {
        HashSet<string> caps = new(StringComparer.Ordinal);
        if (_hostCapabilitiesProvider is not null)
        {
            foreach (string cap in _hostCapabilitiesProvider())
            {
                if (!string.IsNullOrWhiteSpace(cap))
                {
                    caps.Add(cap.Trim());
                }
            }

            return caps;
        }

        caps.Add(RuntimeCapabilityNames.Http);
        caps.Add(RuntimeCapabilityNames.Downloader);
        foreach (string profile in _jsSandbox.SupportedProfiles)
        {
            if (!string.IsNullOrWhiteSpace(profile))
            {
                caps.Add(profile.Trim());
            }
        }

        return caps;
    }

    /// <summary>
    /// Gets the diagnostic outcome of the latest unload attempt for <paramref name="versionId"/>, if any.
    /// </summary>
    public PluginUnloadDiagnostic? GetLastUnloadDiagnostic(SpiderVersionId versionId)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        return _unloadDiagnostics.TryGetValue(PluginVersionKey.From(versionId), out PluginUnloadDiagnostic? diag)
            ? diag
            : null;
    }

    /// <summary>
    /// Determines whether <paramref name="versionId"/> is currently loaded and not unloading.
    /// </summary>
    public bool IsLoaded(SpiderVersionId versionId)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        return _slots.TryGetValue(PluginVersionKey.From(versionId), out LoadedPluginSlot? slot) && !slot.IsUnloading;
    }

    /// <inheritdoc />
    public ValueTask<bool> ValidateAsync(PluginArtifactDescriptor artifact, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(artifact);

        if (!File.Exists(artifact.EntryAssemblyPath))
        {
            return ValueTask.FromResult(false);
        }

        try
        {
            SpiderPackagePacker.ValidateManagedAssemblyPeHeader(
                artifact.EntryAssemblyPath,
                Path.GetFileName(artifact.EntryAssemblyPath));

            string? stagedDir = Path.GetDirectoryName(artifact.EntryAssemblyPath);
            if (!string.IsNullOrWhiteSpace(stagedDir))
            {
                string writingMarker = Path.Combine(stagedDir, ".writing");
                if (File.Exists(writingMarker))
                {
                    return ValueTask.FromResult(false);
                }
            }

            return ValueTask.FromResult(true);
        }
        catch
        {
            return ValueTask.FromResult(false);
        }
    }

    /// <inheritdoc />
    public ValueTask<PluginRegistrationRecord> LoadAsync(PluginArtifactDescriptor artifact, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(artifact);
        SpiderPackageManifest? siblingManifest = TryLoadSiblingManifest(artifact.EntryAssemblyPath);
        string? stagedDir = Path.GetDirectoryName(Path.GetFullPath(artifact.EntryAssemblyPath));
        PluginRegistrationRecord record = LoadCore(artifact, siblingManifest, stagedDir);
        return ValueTask.FromResult(record);
    }

    /// <summary>
    /// Loads a staged <see cref="InstalledSpiderPackage"/> and cross-verifies that the compiled
    /// <see cref="ISpiderPackageRegistration"/> matches every spider and operation declared in <c>spider.json</c>.
    /// </summary>
    public ValueTask<PluginRegistrationRecord> LoadPackageAsync(InstalledSpiderPackage package, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(package);
        PluginRegistrationRecord record = LoadCore(package.ArtifactDescriptor, package.Manifest, package.StagedDirectoryPath);
        return ValueTask.FromResult(record);
    }

    /// <summary>
    /// Acquires an execution lease on a loaded plugin version so cooperative unload waits until active work drains.
    /// </summary>
    public PluginExecutionLease AcquireExecutionLease(SpiderVersionId versionId)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        PluginVersionKey key = PluginVersionKey.From(versionId);
        if (!_slots.TryGetValue(key, out LoadedPluginSlot? slot) || !slot.TryAcquireLease())
        {
            throw new InvalidOperationException($"Plugin version '{versionId}' is not currently loaded or is unloading.");
        }

        HashSet<string> supported = GetEffectiveHostCapabilities();
        foreach (string cap in slot.RequiredCapabilities)
        {
            if (!supported.Contains(cap))
            {
                slot.ReleaseLease();
                throw new InvalidOperationException(
                    $"Plugin version '{versionId}' requires capability '{cap}' which is not available on this Host.");
            }
        }

        return new PluginExecutionLease(slot);
    }

    /// <summary>
    /// Creates an <see cref="ISpiderPackageExecutor"/> backed by this loader's lease-tracked collectible ALCs.
    /// </summary>
    public ISpiderPackageExecutor CreatePackageExecutor(
        IRequestExecutor requestExecutor,
        ISpiderAssetClient? assetClient = null,
        IResourceGovernor? resourceGovernor = null) =>
        new LoaderBackedSpiderPackageExecutor(this, requestExecutor, assetClient, resourceGovernor);

    /// <inheritdoc />
    public async ValueTask<PluginLifecycleState> UnloadAsync(SpiderVersionId versionId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        PluginVersionKey key = PluginVersionKey.From(versionId);

        WeakReference? alcWeakRef = null;
        LoadedPluginSlot? slot = null;
        TaskCompletionSource<PluginLifecycleState>? unloadCompletion = null;
        bool isUnloadOwner = false;

        lock (_lifecycleGate)
        {
            if (_slots.TryGetValue(key, out LoadedPluginSlot? existingSlot))
            {
                slot = existingSlot;
                unloadCompletion = existingSlot.UnloadCompletion;
                if (!existingSlot.IsUnloading)
                {
                    existingSlot.MarkUnloading();
                    isUnloadOwner = true;
                }
            }
        }

        if (slot is not null && !isUnloadOwner)
        {
            // A second concurrent UnloadAsync waits for the single owner instead of issuing a stale EvictVersionAsync
            // that could delete a newly reloaded instance after the first unload finishes.
            return await unloadCompletion!.Task.WaitAsync(ct).ConfigureAwait(false);
        }

        if (slot is not null)
        {
            bool evictStarted = false;
            try
            {
                DateTimeOffset drainDeadline = DateTimeOffset.UtcNow + _options.UnloadDrainTimeout;
                while (slot.ActiveLeases > 0)
                {
                    if (DateTimeOffset.UtcNow >= drainDeadline)
                    {
                        int remainingLeases = slot.ActiveLeases;
                        evictStarted = true;
                        using CancellationTokenSource evictCts = new(TimeSpan.FromSeconds(1));
                        try
                        {
                            await _jsSandbox.EvictVersionAsync(versionId, evictCts.Token).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            // Timeout path proceeds to unload diagnostics.
                        }

                        WeakReference timedOutRef;
                        string timeoutReason = $"Timed out waiting for {remainingLeases} active execution lease(s) to drain.";
                        lock (_lifecycleGate)
                        {
                            timedOutRef = DetachAndUnloadSlot(key, slot);
                            TrackPendingUnloadWeakRefLocked(key, timedOutRef);
                            _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
                                versionId,
                                PluginLifecycleState.UnloadFailed,
                                0,
                                timeoutReason,
                                DateTimeOffset.UtcNow);
                        }

                        slot = null;
                        unloadCompletion!.TrySetResult(PluginLifecycleState.UnloadFailed);
                        return PluginLifecycleState.UnloadFailed;
                    }

                    await Task.Delay(5, ct).ConfigureAwait(false);
                }

                // Evict JS bundles without caller cancellation mid-evict while slot remains IsUnloading so concurrent reloads cannot race.
                evictStarted = true;
                using (CancellationTokenSource evictTimeoutCts = new(TimeSpan.FromSeconds(5)))
                {
                    await _jsSandbox.EvictVersionAsync(versionId, evictTimeoutCts.Token).ConfigureAwait(false);
                }

                lock (_lifecycleGate)
                {
                    alcWeakRef = DetachAndUnloadSlot(key, slot);
                    // Track this specific unload instance inside _lifecycleGate so reloads of the same VersionId
                    // never overwrite or prematurely erase another generation's pending WeakReference (Codex P1-03).
                    TrackPendingUnloadWeakRefLocked(key, alcWeakRef);
                }

                slot = null;
            }
            catch (Exception ex)
            {
                if (slot is not null && !evictStarted)
                {
                    // Roll back IsUnloading ONLY before JS bundle eviction starts so half-evicted versions can never re-enter execution.
                    TaskCompletionSource<PluginLifecycleState> abortedCompletion;
                    lock (_lifecycleGate)
                    {
                        abortedCompletion = slot.ResetUnloadingForRetry();
                    }

                    abortedCompletion.TrySetException(ex);
                }
                else
                {
                    if (slot is not null)
                    {
                        lock (_lifecycleGate)
                        {
                            TrackPendingUnloadWeakRefLocked(key, DetachAndUnloadSlot(key, slot));
                        }

                        slot = null;
                    }

                    unloadCompletion!.TrySetException(ex);
                }

                throw;
            }
        }
        else
        {
            lock (_lifecycleGate)
            {
                if (!_pendingUnloadWeakRefs.TryGetValue(key, out List<WeakReference>? pendingList) || pendingList.Count == 0)
                {
                    return PluginLifecycleState.Unloaded;
                }
            }
        }

        PluginLifecycleState finalState = PluginLifecycleState.UnloadFailed;
        int rounds = 0;
        try
        {
            for (int i = 0; i < _options.MaxGcVerificationRounds; i++)
            {
                rounds++;
                ForceBoundedGcPass();
                bool allReclaimed;
                lock (_lifecycleGate)
                {
                    allReclaimed = PruneReclaimedWeakRefsLocked(key, alcWeakRef);
                    if (allReclaimed)
                    {
                        _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
                            versionId,
                            PluginLifecycleState.Unloaded,
                            rounds,
                            "Collectible AssemblyLoadContext reclaimed cleanly.",
                            DateTimeOffset.UtcNow);
                    }
                }

                if (allReclaimed)
                {
                    finalState = PluginLifecycleState.Unloaded;
                    return finalState;
                }

                if (i + 1 < _options.MaxGcVerificationRounds && _options.GcVerificationInterval > TimeSpan.Zero)
                {
                    await Task.Delay(_options.GcVerificationInterval, ct).ConfigureAwait(false);
                }
            }

            string leakReason = $"Collectible AssemblyLoadContext remained alive after {rounds} GC verification rounds (retained strong reference).";
            lock (_lifecycleGate)
            {
                if (PruneReclaimedWeakRefsLocked(key, alcWeakRef))
                {
                    finalState = PluginLifecycleState.Unloaded;
                    _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
                        versionId,
                        PluginLifecycleState.Unloaded,
                        rounds,
                        "Collectible AssemblyLoadContext reclaimed cleanly.",
                        DateTimeOffset.UtcNow);
                }
                else
                {
                    _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
                        versionId,
                        PluginLifecycleState.UnloadFailed,
                        rounds,
                        leakReason,
                        DateTimeOffset.UtcNow);
                }
            }

            return finalState;
        }
        finally
        {
            unloadCompletion?.TrySetResult(finalState);
        }
    }

    private void TrackPendingUnloadWeakRefLocked(PluginVersionKey key, WeakReference weakRef)
    {
        if (!_pendingUnloadWeakRefs.TryGetValue(key, out List<WeakReference>? list))
        {
            list = [];
            _pendingUnloadWeakRefs[key] = list;
        }

        if (!list.Contains(weakRef))
        {
            list.Add(weakRef);
        }
    }

    private bool PruneReclaimedWeakRefsLocked(PluginVersionKey key, WeakReference? ownWeakRef)
    {
        if (!_pendingUnloadWeakRefs.TryGetValue(key, out List<WeakReference>? list))
        {
            return ownWeakRef is null || !ownWeakRef.IsAlive;
        }

        list.RemoveAll(static wr => !wr.IsAlive);
        if (list.Count == 0)
        {
            _pendingUnloadWeakRefs.Remove(key);
            return true;
        }

        return false;
    }

    /// <summary>
    /// Lists all currently loaded plugin registration records.
    /// </summary>
    public IReadOnlyList<PluginRegistrationRecord> ListLoaded() =>
        _slots.Values.Select(static s => s.Record).ToArray();

    /// <summary>
    /// Lists loaded plugin registration records whose <c>requiredCapabilities</c> are all satisfied by this Host.
    /// Used by Worker claim loops so Nodes without JS runtimes never claim V2 JS packages (<c>ADR-0018</c>).
    /// </summary>
    public IReadOnlyList<PluginRegistrationRecord> ListExecutableLoaded()
    {
        HashSet<string> supported = GetEffectiveHostCapabilities();
        return _slots.Values
            .Where(s => !s.IsUnloading &&
                (s.RequiredCapabilities.Count == 0 ||
                 s.RequiredCapabilities.All(cap => supported.Contains(cap))))
            .Select(static s => s.Record)
            .ToArray();
    }

    /// <summary>
    /// Returns pure-data spider and operation metadata for a currently loaded <paramref name="versionId"/>
    /// without retaining any collectible ALC <see cref="Type"/> or delegate references.
    /// </summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    public IReadOnlyList<LoadedSpiderMetadata>? TryGetLoadedSpiderMetadata(SpiderVersionId versionId)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        PluginVersionKey key = PluginVersionKey.From(versionId);
        if (!_slots.TryGetValue(key, out LoadedPluginSlot? slot) || !slot.TryAcquireLease())
        {
            return null;
        }

        try
        {
            return slot.GetSpiderMetadataSnapshot();
        }
        finally
        {
            slot.ReleaseLease();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        foreach (PluginVersionKey key in _slots.Keys.ToArray())
        {
            DetachAndUnloadCore(key);
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private PluginRegistrationRecord LoadCore(
        PluginArtifactDescriptor artifact,
        SpiderPackageManifest? expectedManifest,
        string? stagedDirectoryPath)
    {
        PluginVersionKey key = PluginVersionKey.From(artifact.VersionId);
        if (_slots.TryGetValue(key, out LoadedPluginSlot? existing))
        {
            if (!existing.IsUnloading)
            {
                return existing.Record;
            }

            throw new InvalidOperationException($"Plugin version '{artifact.VersionId}' is currently unloading and cannot be reloaded yet.");
        }

        string entryFull = Path.GetFullPath(artifact.EntryAssemblyPath);
        if (!File.Exists(entryFull))
        {
            throw new SpiderPackageValidationException($"Plugin entry assembly '{artifact.EntryAssemblyPath}' does not exist.");
        }

        if (!_securityOptions.SdkCompatibility.IsCompatible(
                expectedManifest?.SdkVersion ?? "1.0.0",
                out string sdkReason))
        {
            throw new SpiderPackageValidationException(sdkReason);
        }

        SpiderPackagePacker.ValidateManagedAssemblyPeHeader(entryFull, Path.GetFileName(entryFull));

        IReadOnlyList<string> requiredCaps = DeriveRequiredCapabilities(expectedManifest);
        string? effectivePackageRoot = !string.IsNullOrWhiteSpace(stagedDirectoryPath)
            ? Path.GetFullPath(stagedDirectoryPath)
            : Path.GetDirectoryName(entryFull);
        IReadOnlyList<JsBundleDescriptor>? resolvedBundles = null;
        if (!string.IsNullOrWhiteSpace(effectivePackageRoot) && expectedManifest?.JsBundles is { Count: > 0 })
        {
            HashSet<string> supported = GetEffectiveHostCapabilities();
            bool capsSatisfied = expectedManifest.JsBundles.All(b =>
                b is not null && supported.Contains(string.IsNullOrWhiteSpace(b.EnvProfile) ? JsSandboxCapabilities.NodeV1 : b.EnvProfile.Trim()));
            if (capsSatisfied)
            {
                resolvedBundles = SpiderPackageJsValidator.ValidateAndResolve(
                    effectivePackageRoot,
                    expectedManifest,
                    verifyDeclaredHashes: true,
                    securityOptions: _securityOptions);
            }
        }

        CollectibleSpiderLoadContext alc = new(artifact.VersionId, entryFull);
        try
        {
            Assembly entryAssembly = alc.LoadEntryAssembly(entryFull);
            ISpiderPackageRegistration registration = ExtractAndVerifyRegistration(entryAssembly, expectedManifest);

            SpiderId[] spiderIds = registration.Spiders.Select(static s => new SpiderId(s.Id)).ToArray();
            PluginRegistrationRecord record = new(
                artifact.VersionId,
                PluginLifecycleState.Loaded,
                spiderIds,
                DateTimeOffset.UtcNow);

            LoadedPluginSlot slot = new(key, artifact, alc, registration, record, requiredCaps);
            lock (_lifecycleGate)
            {
                if (_slots.TryGetValue(key, out LoadedPluginSlot? raceExisting))
                {
                    alc.Unload();
                    if (!raceExisting.IsUnloading)
                    {
                        return raceExisting.Record;
                    }

                    throw new InvalidOperationException($"Plugin version '{artifact.VersionId}' is currently unloading and cannot be reloaded yet.");
                }

                // Register JS bundles BEFORE publishing the ALC slot so no execution lease can observe an unregistered JS bundle,
                // and under _lifecycleGate so concurrent unloads cannot interleave.
                if (resolvedBundles is { Count: > 0 })
                {
                    _jsSandbox.RegisterBundles(artifact.VersionId, resolvedBundles);
                }

                _slots[key] = slot;
                return record;
            }
        }
        catch
        {
            alc.Unload();
            throw;
        }
    }

    private static IReadOnlyList<string> DeriveRequiredCapabilities(SpiderPackageManifest? manifest)
    {
        if (manifest is null)
        {
            return Array.Empty<string>();
        }

        HashSet<string> caps = new(StringComparer.Ordinal);
        if (manifest.RequiredCapabilities is { Count: > 0 })
        {
            foreach (string raw in manifest.RequiredCapabilities)
            {
                if (!string.IsNullOrWhiteSpace(raw))
                {
                    caps.Add(raw.Trim());
                }
            }
        }

        if (manifest.JsBundles is { Count: > 0 })
        {
            foreach (SpiderJsBundleManifest? bundle in manifest.JsBundles)
            {
                if (bundle is null)
                {
                    continue;
                }

                caps.Add(string.IsNullOrWhiteSpace(bundle.EnvProfile)
                    ? JsSandboxCapabilities.NodeV1
                    : bundle.EnvProfile.Trim());
            }
        }

        return caps.Count == 0 ? Array.Empty<string>() : caps.ToArray();
    }

    private static SpiderPackageManifest? TryLoadSiblingManifest(string entryAssemblyPath)
    {
        string? dir = Path.GetDirectoryName(Path.GetFullPath(entryAssemblyPath));
        if (string.IsNullOrWhiteSpace(dir))
        {
            return null;
        }

        string manifestPath = Path.Combine(dir, "spider.json");
        if (!File.Exists(manifestPath))
        {
            return null;
        }

        return SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(manifestPath));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal static IReadOnlyList<SpiderOperationManifestEntry> ExtractCompiledOperationMetadata(
        string entryAssemblyPath,
        SpiderPackageManifest? expectedManifest)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(entryAssemblyPath);
        string entryFull = Path.GetFullPath(entryAssemblyPath);
        SpiderVersionId tempId = expectedManifest is not null
            ? new SpiderVersionId(expectedManifest.PackageId, expectedManifest.Version, "inspect")
            : new SpiderVersionId("inspect", "0.0.0", "inspect");

        CollectibleSpiderLoadContext alc = new(tempId, entryFull);
        try
        {
            Assembly entryAssembly = alc.LoadEntryAssembly(entryFull);
            ISpiderPackageRegistration registration = ExtractAndVerifyRegistration(entryAssembly, expectedManifest);

            List<SpiderOperationManifestEntry> entries = [];
            foreach (SpiderDefinition spider in registration.Spiders.OrderBy(static s => s.Id, StringComparer.Ordinal))
            {
                foreach (OperationDescriptor op in spider.Operations.OrderBy(static o => o.Id, StringComparer.Ordinal))
                {
                    entries.Add(new SpiderOperationManifestEntry(
                        op.Id,
                        op.IsOpenApi,
                        op.IsRetryable,
                        spider.Id));
                }
            }

            return entries;
        }
        finally
        {
            LoadedPluginSlot.EvictCachesForContext(alc);
            alc.Unload();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal static ISpiderPackageRegistration ExtractAndVerifyRegistration(
        Assembly entryAssembly,
        SpiderPackageManifest? expectedManifest)
    {
        SpiderPackageRegistrationAttribute[] attributes = entryAssembly
            .GetCustomAttributes<SpiderPackageRegistrationAttribute>()
            .ToArray();

        if (attributes.Length == 0)
        {
            throw new SpiderPackageValidationException(
                $"Assembly '{entryAssembly.GetName().Name}' does not contain a compile-time [SpiderPackageRegistration] attribute.");
        }

        ISpiderPackageRegistration? selectedRegistration = null;
        if (expectedManifest is not null)
        {
            foreach (SpiderPackageRegistrationAttribute attr in attributes)
            {
                if (string.Equals(attr.RegistrationType.FullName, expectedManifest.EntryType, StringComparison.Ordinal))
                {
                    selectedRegistration = (ISpiderPackageRegistration?)Activator.CreateInstance(attr.RegistrationType);
                    break;
                }
            }

            if (selectedRegistration is null)
            {
                if (attributes.Length == 1)
                {
                    // Allow short or namespace-aliased check only if explicit entryType wasn't a mismatch?
                    // 05-SPIDER-PACKAGE.md §2: host does NOT blindly trust manifest; verify EntryType matches generated registration!
                    string actualType = attributes[0].RegistrationType.FullName ?? attributes[0].RegistrationType.Name;
                    throw new SpiderPackageValidationException(
                        $"Manifest entryType '{expectedManifest.EntryType}' does not match compiled registration type '{actualType}'.");
                }

                throw new SpiderPackageValidationException(
                    $"Manifest entryType '{expectedManifest.EntryType}' not found among compiled registrations.");
            }
        }
        else
        {
            selectedRegistration = (ISpiderPackageRegistration?)Activator.CreateInstance(attributes[0].RegistrationType);
        }

        if (selectedRegistration is null || selectedRegistration.Spiders.Count == 0)
        {
            throw new SpiderPackageValidationException(
                $"Registration in '{entryAssembly.GetName().Name}' exposes zero Spiders.");
        }

        if (expectedManifest is not null)
        {
            VerifyManifestMatchesCompiledRegistration(expectedManifest, selectedRegistration);
        }

        return selectedRegistration;
    }

    private static void VerifyManifestMatchesCompiledRegistration(
        SpiderPackageManifest manifest,
        ISpiderPackageRegistration registration)
    {
        Dictionary<string, SpiderDefinition> compiledSpiders = new(StringComparer.Ordinal);
        foreach (SpiderDefinition def in registration.Spiders)
        {
            compiledSpiders[def.Id] = def;
        }

        foreach (SpiderManifestEntry declared in manifest.Spiders)
        {
            if (!compiledSpiders.TryGetValue(declared.Id, out SpiderDefinition? compiled))
            {
                throw new SpiderPackageValidationException(
                    $"Manifest declares spider '{declared.Id}', which is absent from compiled ISpiderPackageRegistration.");
            }

            HashSet<string> compiledOps = compiled.Operations.Select(static o => o.Id).ToHashSet(StringComparer.Ordinal);
            foreach (string opId in declared.Operations)
            {
                if (!compiledOps.Contains(opId))
                {
                    throw new SpiderPackageValidationException(
                        $"Manifest declares operation '{opId}' on spider '{declared.Id}', which is absent from compiled ISpiderPackageRegistration.");
                }
            }

            if (declared.Handlers is { Count: > 0 })
            {
                HashSet<string> compiledHandlers = compiled.Handlers.Select(static h => h.Id).ToHashSet(StringComparer.Ordinal);
                foreach (string handlerId in declared.Handlers)
                {
                    if (!compiledHandlers.Contains(handlerId))
                    {
                        throw new SpiderPackageValidationException(
                            $"Manifest declares handler '{handlerId}' on spider '{declared.Id}', which is absent from compiled ISpiderPackageRegistration.");
                    }
                }
            }
        }

        if (manifest.OperationMetadata is { Count: > 0 })
        {
            foreach (SpiderOperationManifestEntry entry in manifest.OperationMetadata)
            {
                OperationDescriptor? compiledOp = null;
                if (!string.IsNullOrWhiteSpace(entry.SpiderId))
                {
                    if (compiledSpiders.TryGetValue(entry.SpiderId, out SpiderDefinition? spiderDef))
                    {
                        compiledOp = spiderDef.Operations.FirstOrDefault(o =>
                            string.Equals(o.Id, entry.OperationId, StringComparison.Ordinal));
                    }
                }
                else
                {
                    foreach (SpiderManifestEntry declared in manifest.Spiders)
                    {
                        if (compiledSpiders.TryGetValue(declared.Id, out SpiderDefinition? spiderDef))
                        {
                            compiledOp = spiderDef.Operations.FirstOrDefault(o =>
                                string.Equals(o.Id, entry.OperationId, StringComparison.Ordinal));
                            if (compiledOp is not null)
                            {
                                break;
                            }
                        }
                    }
                }

                if (compiledOp is null)
                {
                    throw new SpiderPackageValidationException(
                        $"Manifest operationMetadata declares operation '{entry.OperationId}' (spider='{entry.SpiderId ?? "*"}'), which is absent from compiled ISpiderPackageRegistration.");
                }

                if (compiledOp.IsOpenApi != entry.IsOpenApi || compiledOp.IsRetryable != entry.IsRetryable)
                {
                    throw new SpiderPackageValidationException(
                        $"Manifest operationMetadata for '{entry.OperationId}' (IsOpenApi={entry.IsOpenApi}, IsRetryable={entry.IsRetryable}) does not match compiled metadata (IsOpenApi={compiledOp.IsOpenApi}, IsRetryable={compiledOp.IsRetryable}).");
                }
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private WeakReference? DetachAndUnloadCore(PluginVersionKey key)
    {
        if (_slots.TryRemove(key, out LoadedPluginSlot? slot))
        {
            return slot.DetachAndUnload();
        }

        return null;
    }

    private WeakReference DetachAndUnloadSlot(PluginVersionKey key, LoadedPluginSlot expectedSlot)
    {
        _slots.TryRemove(new KeyValuePair<PluginVersionKey, LoadedPluginSlot>(key, expectedSlot));
        return expectedSlot.DetachAndUnload();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ForceBoundedGcPass()
    {
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
    }

    private sealed class LoaderBackedSpiderPackageExecutor(
        CollectibleAlcPluginLoader loader,
        IRequestExecutor requestExecutor,
        ISpiderAssetClient? assetClient,
        IResourceGovernor? resourceGovernor) : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<Abstractions.Models.RequestSpec> SeedAsync(
            SpiderSeedExecutionRequest request,
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            using PluginExecutionLease lease = loader.AcquireExecutionLease(request.SpiderVersion);
            SdkSpiderPackageExecutor executor = lease.CreateExecutor(requestExecutor, assetClient, loader._jsSandbox, resourceGovernor);
            await foreach (Abstractions.Models.RequestSpec spec in executor.SeedAsync(request, ct).ConfigureAwait(false))
            {
                yield return spec;
            }
        }

        public async ValueTask<SpiderExecutionResult> ExecuteOperationAsync(
            SpiderExecutionRequest request,
            CancellationToken ct = default)
        {
            using PluginExecutionLease lease = loader.AcquireExecutionLease(request.SpiderVersion);
            SdkSpiderPackageExecutor executor = lease.CreateExecutor(requestExecutor, assetClient, loader._jsSandbox, resourceGovernor);
            return await executor.ExecuteOperationAsync(request, ct).ConfigureAwait(false);
        }

        public async ValueTask<Abstractions.Models.TaskEffects> ExecuteHandlerAsync(
            SpiderExecutionRequest request,
            Abstractions.Models.TransportResponse response,
            CancellationToken ct = default)
        {
            using PluginExecutionLease lease = loader.AcquireExecutionLease(request.SpiderVersion);
            SdkSpiderPackageExecutor executor = lease.CreateExecutor(requestExecutor, assetClient, loader._jsSandbox, resourceGovernor);
            return await executor.ExecuteHandlerAsync(request, response, ct).ConfigureAwait(false);
        }

        public bool IsOperationRetryable(SpiderVersionId versionId, SpiderId spiderId, string operationId) =>
            TryGetOperationMetadata(versionId, spiderId, operationId)?.IsRetryable ?? true;

        public (bool IsOpenApi, bool IsRetryable)? TryGetOperationMetadata(
            SpiderVersionId versionId,
            SpiderId spiderId,
            string operationId)
        {
            IReadOnlyList<LoadedSpiderMetadata>? metas = loader.TryGetLoadedSpiderMetadata(versionId);
            LoadedSpiderMetadata? spiderMeta = metas?.FirstOrDefault(m => string.Equals(m.SpiderId, spiderId.Value, StringComparison.Ordinal));
            LoadedOperationMetadata? opMeta = spiderMeta?.Operations.FirstOrDefault(o => string.Equals(o.OperationId, operationId, StringComparison.Ordinal));
            return opMeta is null ? null : (opMeta.IsOpenApi, opMeta.IsRetryable);
        }
    }
}
