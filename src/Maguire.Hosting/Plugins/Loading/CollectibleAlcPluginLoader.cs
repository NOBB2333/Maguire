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
    IReadOnlyList<string> HandlerIds);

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

    internal SdkSpiderPackageExecutor CreateExecutor(IRequestExecutor requestExecutor, ISpiderAssetClient? assetClient = null)
    {
        LoadedPluginSlot slot = _slot ?? throw new ObjectDisposedException(nameof(PluginExecutionLease));
        return slot.CreateExecutor(requestExecutor, assetClient);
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
    internal static readonly Action<Type[]?>? StjClearCache = CreateStjClearCacheDelegate();

    private CollectibleSpiderLoadContext? _context;
    private ISpiderPackageRegistration? _registration;
    private int _activeLeases;
    private int _unloading;

    public LoadedPluginSlot(
        PluginVersionKey key,
        PluginArtifactDescriptor artifact,
        CollectibleSpiderLoadContext context,
        ISpiderPackageRegistration registration,
        PluginRegistrationRecord record)
    {
        Key = key;
        Artifact = artifact;
        _context = context;
        _registration = registration;
        Record = record;
        WeakReference = new WeakReference(context, trackResurrection: false);
    }

    public PluginVersionKey Key { get; }

    public PluginArtifactDescriptor Artifact { get; }

    public PluginRegistrationRecord Record { get; }

    public WeakReference WeakReference { get; }

    public int ActiveLeases => Volatile.Read(ref _activeLeases);

    public bool IsUnloading => Volatile.Read(ref _unloading) != 0;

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
            s.Handlers.Select(static h => h.Id).ToArray())).ToArray();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    public SdkSpiderPackageExecutor CreateExecutor(IRequestExecutor requestExecutor, ISpiderAssetClient? assetClient)
    {
        ISpiderPackageRegistration reg = _registration
            ?? throw new InvalidOperationException($"Plugin '{Artifact.VersionId}' has been detached for unload.");
        return new SdkSpiderPackageExecutor(requestExecutor, Artifact.VersionId, reg, assetClient);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    public WeakReference DetachAndUnload()
    {
        _registration = null;
        CollectibleSpiderLoadContext? ctx = Interlocked.Exchange(ref _context, null);
        if (ctx is not null)
        {
            Type[]? pluginTypes = EvictTypeDescriptorAndCollectTypes(ctx);
            ctx.Unload();
            ctx = null;
            if (pluginTypes is { Length: > 0 })
            {
                StjClearCache?.Invoke(pluginTypes);
            }
        }

        return WeakReference;
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    internal static Type[] EvictTypeDescriptorAndCollectTypes(CollectibleSpiderLoadContext ctx)
    {
        List<Type> types = [];
        foreach (Assembly asm in ctx.Assemblies)
        {
            System.ComponentModel.TypeDescriptor.Refresh(asm);
            try
            {
                types.AddRange(asm.GetTypes());
            }
            catch (ReflectionTypeLoadException ex)
            {
                foreach (Type? t in ex.Types)
                {
                    if (t is not null)
                    {
                        types.Add(t);
                    }
                }
            }
        }

        return types.ToArray();
    }

    private static Action<Type[]?>? CreateStjClearCacheDelegate()
    {
        try
        {
            Type? handlerType = typeof(System.Text.Json.JsonSerializer).Assembly
                .GetType("System.Text.Json.JsonSerializerOptionsUpdateHandler");
            MethodInfo? clearMethod = handlerType?.GetMethod(
                "ClearCache",
                BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static,
                [typeof(Type[])]);
            return clearMethod?.CreateDelegate<Action<Type[]?>>();
        }
        catch
        {
            return null;
        }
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
    private readonly ConcurrentDictionary<PluginVersionKey, LoadedPluginSlot> _slots = new();
    private readonly ConcurrentDictionary<PluginVersionKey, WeakReference> _pendingUnloadWeakRefs = new();
    private readonly ConcurrentDictionary<PluginVersionKey, PluginUnloadDiagnostic> _unloadDiagnostics = new();

    /// <summary>
    /// Initializes a new <see cref="CollectibleAlcPluginLoader"/>.
    /// </summary>
    public CollectibleAlcPluginLoader(
        CollectibleAlcPluginLoaderOptions? options = null,
        SpiderPackageSecurityOptions? securityOptions = null)
    {
        _options = options ?? new CollectibleAlcPluginLoaderOptions();
        _securityOptions = securityOptions ?? new SpiderPackageSecurityOptions();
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
        PluginRegistrationRecord record = LoadCore(artifact, expectedManifest: null);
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
        PluginRegistrationRecord record = LoadCore(package.ArtifactDescriptor, package.Manifest);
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

        return new PluginExecutionLease(slot);
    }

    /// <summary>
    /// Creates an <see cref="ISpiderPackageExecutor"/> backed by this loader's lease-tracked collectible ALCs.
    /// </summary>
    public ISpiderPackageExecutor CreatePackageExecutor(IRequestExecutor requestExecutor, ISpiderAssetClient? assetClient = null) =>
        new LoaderBackedSpiderPackageExecutor(this, requestExecutor, assetClient);

    /// <inheritdoc />
    public async ValueTask<PluginLifecycleState> UnloadAsync(SpiderVersionId versionId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        PluginVersionKey key = PluginVersionKey.From(versionId);

        WeakReference? alcWeakRef = null;
        if (_slots.TryGetValue(key, out LoadedPluginSlot? slot))
        {
            slot.MarkUnloading();

            DateTimeOffset drainDeadline = DateTimeOffset.UtcNow + _options.UnloadDrainTimeout;
            while (slot.ActiveLeases > 0)
            {
                if (DateTimeOffset.UtcNow >= drainDeadline)
                {
                    int remainingLeases = slot.ActiveLeases;
                    WeakReference timedOutRef = DetachAndUnloadSlot(key, slot);
                    _pendingUnloadWeakRefs[key] = timedOutRef;
                    slot = null;
                    string timeoutReason = $"Timed out waiting for {remainingLeases} active execution lease(s) to drain.";
                    _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
                        versionId,
                        PluginLifecycleState.UnloadFailed,
                        0,
                        timeoutReason,
                        DateTimeOffset.UtcNow);
                    return PluginLifecycleState.UnloadFailed;
                }

                await Task.Delay(5, ct).ConfigureAwait(false);
            }

            alcWeakRef = DetachAndUnloadSlot(key, slot);
            // Clear local variable reference in async method BEFORE GC check.
            slot = null;
        }
        else if (!_pendingUnloadWeakRefs.TryGetValue(key, out alcWeakRef))
        {
            return PluginLifecycleState.Unloaded;
        }

        if (alcWeakRef is null)
        {
            return PluginLifecycleState.Unloaded;
        }

        int rounds = 0;
        for (int i = 0; i < _options.MaxGcVerificationRounds; i++)
        {
            rounds++;
            ForceBoundedGcPass();
            if (!alcWeakRef.IsAlive)
            {
                _pendingUnloadWeakRefs.TryRemove(key, out _);
                _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
                    versionId,
                    PluginLifecycleState.Unloaded,
                    rounds,
                    "Collectible AssemblyLoadContext reclaimed cleanly.",
                    DateTimeOffset.UtcNow);
                return PluginLifecycleState.Unloaded;
            }

            if (i + 1 < _options.MaxGcVerificationRounds && _options.GcVerificationInterval > TimeSpan.Zero)
            {
                await Task.Delay(_options.GcVerificationInterval, ct).ConfigureAwait(false);
            }
        }

        _pendingUnloadWeakRefs[key] = alcWeakRef;
        string leakReason = $"Collectible AssemblyLoadContext remained alive after {rounds} GC verification rounds (retained strong reference).";
        _unloadDiagnostics[key] = new PluginUnloadDiagnostic(
            versionId,
            PluginLifecycleState.UnloadFailed,
            rounds,
            leakReason,
            DateTimeOffset.UtcNow);
        return PluginLifecycleState.UnloadFailed;
    }

    /// <summary>
    /// Lists all currently loaded plugin registration records.
    /// </summary>
    public IReadOnlyList<PluginRegistrationRecord> ListLoaded() =>
        _slots.Values.Select(static s => s.Record).ToArray();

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
    private PluginRegistrationRecord LoadCore(PluginArtifactDescriptor artifact, SpiderPackageManifest? expectedManifest)
    {
        PluginVersionKey key = PluginVersionKey.From(artifact.VersionId);
        if (_slots.TryGetValue(key, out LoadedPluginSlot? existing) && !existing.IsUnloading)
        {
            return existing.Record;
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

        CollectibleSpiderLoadContext alc = new(artifact.VersionId, entryFull);
        try
        {
            Assembly entryAssembly = alc.LoadFromAssemblyPath(entryFull);
            ISpiderPackageRegistration registration = ExtractAndVerifyRegistration(entryAssembly, expectedManifest);

            SpiderId[] spiderIds = registration.Spiders.Select(static s => new SpiderId(s.Id)).ToArray();
            PluginRegistrationRecord record = new(
                artifact.VersionId,
                PluginLifecycleState.Loaded,
                spiderIds,
                DateTimeOffset.UtcNow);

            LoadedPluginSlot slot = new(key, artifact, alc, registration, record);
            while (true)
            {
                if (_slots.TryAdd(key, slot))
                {
                    return record;
                }

                if (_slots.TryGetValue(key, out LoadedPluginSlot? raceExisting))
                {
                    if (!raceExisting.IsUnloading)
                    {
                        alc.Unload();
                        return raceExisting.Record;
                    }

                    if (_slots.TryUpdate(key, slot, raceExisting))
                    {
                        return record;
                    }
                }
            }
        }
        catch
        {
            alc.Unload();
            throw;
        }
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
        Type[]? pluginTypes = null;
        try
        {
            Assembly entryAssembly = alc.LoadFromAssemblyPath(entryFull);
            ISpiderPackageRegistration registration = ExtractAndVerifyRegistration(entryAssembly, expectedManifest);
            pluginTypes = LoadedPluginSlot.EvictTypeDescriptorAndCollectTypes(alc);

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
            alc.Unload();
            if (pluginTypes is { Length: > 0 })
            {
                LoadedPluginSlot.StjClearCache?.Invoke(pluginTypes);
            }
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
        ISpiderAssetClient? assetClient) : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<Abstractions.Models.RequestSpec> SeedAsync(
            SpiderSeedExecutionRequest request,
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            using PluginExecutionLease lease = loader.AcquireExecutionLease(request.SpiderVersion);
            SdkSpiderPackageExecutor executor = lease.CreateExecutor(requestExecutor, assetClient);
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
            SdkSpiderPackageExecutor executor = lease.CreateExecutor(requestExecutor, assetClient);
            return await executor.ExecuteOperationAsync(request, ct).ConfigureAwait(false);
        }

        public async ValueTask<Abstractions.Models.TaskEffects> ExecuteHandlerAsync(
            SpiderExecutionRequest request,
            Abstractions.Models.TransportResponse response,
            CancellationToken ct = default)
        {
            using PluginExecutionLease lease = loader.AcquireExecutionLease(request.SpiderVersion);
            SdkSpiderPackageExecutor executor = lease.CreateExecutor(requestExecutor, assetClient);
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
