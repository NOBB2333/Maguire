using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Nodes;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;

namespace Maguire.Hosting.Plugins.Development;

/// <summary>
/// Configuration options for creating an isolated <see cref="DevelopmentSession"/> (<c>07-DEVELOPMENT.md</c> §2).
/// </summary>
public sealed class DevelopmentSessionOptions
{
    /// <summary>
    /// Gets the unique development session identifier.
    /// </summary>
    public required string SessionId { get; init; }

    /// <summary>
    /// Gets the package identifier developed in this session.
    /// </summary>
    public required string PackageId { get; init; }

    /// <summary>
    /// Gets the session TTL before automatic cleanup (defaults to 2 hours).
    /// </summary>
    public TimeSpan Ttl { get; init; } = TimeSpan.FromHours(2);

    /// <summary>
    /// Gets the dedicated isolated concurrency ceiling for this dev session (defaults to 4).
    /// </summary>
    public int MaxConcurrency { get; init; } = 4;

    /// <summary>
    /// Gets the optional owning API tenant identifier authorized to manage this remote development session.
    /// </summary>
    public TenantId? OwnerTenantId { get; init; }
}

/// <summary>
/// Exception thrown when creating a new <see cref="DevelopmentSession"/> would exceed global or per-tenant active session caps.
/// </summary>
public sealed class DevSessionQuotaExceededException : Exception
{
    /// <summary>
    /// Initializes a new <see cref="DevSessionQuotaExceededException"/>.
    /// </summary>
    public DevSessionQuotaExceededException(string message)
        : base(message)
    {
    }
}

/// <summary>
/// Isolated developer session owning a <c>dev.&lt;session&gt;.&lt;sequence&gt;</c> version namespace,
/// isolated tenant/solution identifiers, dedicated quota ceiling, and TTL cleanup (<c>07-DEVELOPMENT.md</c> §2).
/// Never claims production tasks, never writes production results, and never overwrites production default routing.
/// </summary>
public sealed class DevelopmentSession
{
    private readonly Lock _gate = new();
    private readonly List<SpiderVersionId> _history = [];
    private readonly HashSet<string> _stagingDirs = new(StringComparer.OrdinalIgnoreCase);
    private long _sequence;
    private long _localInvocationSeq;
    private int _closed;
    private SpiderVersionId? _currentVersion;

    internal DevelopmentSession(
        string sessionId,
        string packageId,
        int maxConcurrency,
        DateTimeOffset createdAtUtc,
        DateTimeOffset expiresAtUtc,
        TenantId? ownerTenantId = null)
    {
        SessionId = sessionId;
        PackageId = packageId;
        TenantId = new TenantId($"dev-tenant-{sessionId}");
        SolutionId = new SolutionId($"dev-sol-{sessionId}");
        AuthorizationScope = $"dev-scope-{sessionId}";
        OwnerTenantId = ownerTenantId;
        MaxConcurrency = maxConcurrency;
        CreatedAtUtc = createdAtUtc;
        ExpiresAtUtc = expiresAtUtc;
        InvocationConcurrencyGate = new SemaphoreSlim(maxConcurrency, maxConcurrency);
    }

    /// <summary>
    /// Gets the unique session identifier.
    /// </summary>
    public string SessionId { get; }

    /// <summary>
    /// Gets the package identifier bound to this session.
    /// </summary>
    public string PackageId { get; }

    /// <summary>
    /// Gets the optional owning API tenant identifier that created this remote session.
    /// </summary>
    public TenantId? OwnerTenantId { get; }

    /// <summary>
    /// Gets the isolated development tenant identifier (<c>dev-tenant-&lt;sessionId&gt;</c>).
    /// </summary>
    public TenantId TenantId { get; }

    /// <summary>
    /// Gets the isolated development solution identifier (<c>dev-sol-&lt;sessionId&gt;</c>).
    /// </summary>
    public SolutionId SolutionId { get; }

    /// <summary>
    /// Gets the isolated authorization scope for this session.
    /// </summary>
    public string AuthorizationScope { get; }

    /// <summary>
    /// Gets the dedicated concurrency quota ceiling so debug pauses never starve production workers.
    /// </summary>
    public int MaxConcurrency { get; }

    /// <summary>
    /// Gets the UTC creation timestamp.
    /// </summary>
    public DateTimeOffset CreatedAtUtc { get; }

    /// <summary>
    /// Gets the UTC expiration deadline.
    /// </summary>
    public DateTimeOffset ExpiresAtUtc { get; }

    /// <summary>
    /// Gets a value indicating whether this session has been closed or expired.
    /// </summary>
    public bool IsClosed => Volatile.Read(ref _closed) != 0;

    /// <summary>
    /// Gets the current active dev version for this session, or <see langword="null"/> if not yet deployed.
    /// </summary>
    public SpiderVersionId? CurrentVersion
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _currentVersion;
            }
        }
    }

    /// <summary>
    /// Gets the monotonic deployment sequence number.
    /// </summary>
    public long CurrentSequence => Interlocked.Read(ref _sequence);

    /// <summary>
    /// Gets an immutable snapshot of all dev versions deployed in this session.
    /// </summary>
    public IReadOnlyList<SpiderVersionId> DeployedHistory
    {
        get
        {
            using (_gate.EnterScope())
            {
                return _history.ToArray();
            }
        }
    }

    internal SemaphoreSlim LifecycleGate { get; } = new(1, 1);

    internal SemaphoreSlim InvocationConcurrencyGate { get; }

    internal long NextSequence() => Interlocked.Increment(ref _sequence);

    internal (RunId RunId, GlobalTaskId TaskId) NextLocalInvocationIds()
    {
        long id = Interlocked.Increment(ref _localInvocationSeq);
        return (new RunId(id), new GlobalTaskId(id));
    }

    internal void MarkClosed() => Interlocked.Exchange(ref _closed, 1);

    internal void TrackStagingDirectory(string dirPath)
    {
        using (_gate.EnterScope())
        {
            _stagingDirs.Add(Path.GetFullPath(dirPath));
        }
    }

    internal string[] DrainStagingDirectories()
    {
        using (_gate.EnterScope())
        {
            string[] dirs = [.. _stagingDirs];
            _stagingDirs.Clear();
            return dirs;
        }
    }

    internal SpiderVersionId? SwapCurrentVersion(SpiderVersionId next)
    {
        using (_gate.EnterScope())
        {
            SpiderVersionId? previous = _currentVersion;
            _currentVersion = next;
            _history.Add(next);
            return previous;
        }
    }

    internal SpiderVersionId? ClearCurrentVersion()
    {
        using (_gate.EnterScope())
        {
            SpiderVersionId? previous = _currentVersion;
            _currentVersion = null;
            return previous;
        }
    }
}

/// <summary>
/// Manages isolated <see cref="DevelopmentSession"/> lifecycles, <c>dev.&lt;session&gt;.&lt;sequence&gt;</c>
/// package staging, collectible ALC swap, and TTL cleanup (<c>07-DEVELOPMENT.md</c> §2–3).
/// </summary>
public sealed class DevelopmentSessionManager
{
    /// <summary>
    /// Default global cap on concurrent active development sessions per host.
    /// </summary>
    public const int DefaultMaxGlobalActiveSessions = 64;

    /// <summary>
    /// Default per-tenant cap on concurrent active development sessions per host.
    /// </summary>
    public const int DefaultMaxActiveSessionsPerTenant = 8;

    private readonly IPluginRegistryStore _store;
    private readonly CollectibleAlcPluginLoader _loader;
    private readonly SpiderPackageSecurityOptions _securityOptions;
    private readonly SpiderPackageInstaller _installer;
    private readonly TimeProvider _timeProvider;
    private readonly int _maxGlobalActiveSessions;
    private readonly int _maxActiveSessionsPerTenant;
    private readonly Lock _capGate = new();
    private readonly ConcurrentDictionary<string, DevelopmentSession> _sessions = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new <see cref="DevelopmentSessionManager"/>.
    /// </summary>
    public DevelopmentSessionManager(
        IPluginRegistryStore store,
        CollectibleAlcPluginLoader loader,
        SpiderPackageSecurityOptions? securityOptions = null,
        TimeProvider? timeProvider = null,
        int maxGlobalActiveSessions = DefaultMaxGlobalActiveSessions,
        int maxActiveSessionsPerTenant = DefaultMaxActiveSessionsPerTenant)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(loader);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxGlobalActiveSessions);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxActiveSessionsPerTenant);

        _store = store;
        _loader = loader;
        _securityOptions = securityOptions ?? new SpiderPackageSecurityOptions();
        _installer = new SpiderPackageInstaller(_securityOptions, store);
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maxGlobalActiveSessions = maxGlobalActiveSessions;
        _maxActiveSessionsPerTenant = maxActiveSessionsPerTenant;
    }

    /// <summary>
    /// Gets the maximum allowed global active development sessions.
    /// </summary>
    public int MaxGlobalActiveSessions => _maxGlobalActiveSessions;

    /// <summary>
    /// Gets the maximum allowed active development sessions per tenant.
    /// </summary>
    public int MaxActiveSessionsPerTenant => _maxActiveSessionsPerTenant;

    /// <summary>
    /// Creates or retrieves an active isolated <see cref="DevelopmentSession"/>.
    /// </summary>
    public DevelopmentSession CreateSession(DevelopmentSessionOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.SessionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.PackageId);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(options.Ttl, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxConcurrency);

        string sid = SanitizeSessionSegment(options.SessionId);
        DateTimeOffset now = _timeProvider.GetUtcNow();

        using (_capGate.EnterScope())
        {
            // Prune expired sessions opportunistically before evaluating global/per-tenant caps.
            foreach ((string existingId, DevelopmentSession existingSession) in _sessions)
            {
                if (existingSession.ExpiresAtUtc <= now)
                {
                    existingSession.MarkClosed();
                    _sessions.TryRemove(existingId, out _);
                }
            }

            if (_sessions.ContainsKey(sid))
            {
                throw new InvalidOperationException($"Development session '{sid}' already exists.");
            }

            if (_sessions.Count >= _maxGlobalActiveSessions)
            {
                throw new DevSessionQuotaExceededException(
                    $"Global active development session limit ({_maxGlobalActiveSessions}) reached.");
            }

            if (options.OwnerTenantId.HasValue)
            {
                int tenantCount = _sessions.Values.Count(s =>
                    s.OwnerTenantId.HasValue &&
                    string.Equals(s.OwnerTenantId.Value.Value, options.OwnerTenantId.Value.Value, StringComparison.Ordinal));
                if (tenantCount >= _maxActiveSessionsPerTenant)
                {
                    throw new DevSessionQuotaExceededException(
                        $"Per-tenant active development session limit ({_maxActiveSessionsPerTenant}) reached for tenant '{options.OwnerTenantId.Value.Value}'.");
                }
            }

            DevelopmentSession session = new(sid, options.PackageId.Trim(), options.MaxConcurrency, now, now + options.Ttl, options.OwnerTenantId);
            if (!_sessions.TryAdd(sid, session))
            {
                throw new InvalidOperationException($"Development session '{sid}' already exists.");
            }

            return session;
        }
    }

    /// <summary>
    /// Looks up a session by identifier.
    /// </summary>
    public DevelopmentSession? GetSession(string sessionId) =>
        _sessions.TryGetValue(sessionId, out DevelopmentSession? session) && !session.IsClosed ? session : null;

    /// <summary>
    /// Lists all active non-expired development sessions.
    /// </summary>
    public IReadOnlyList<DevelopmentSession> ListSessions()
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        return _sessions.Values
            .Where(s => !s.IsClosed && s.ExpiresAtUtc > now)
            .OrderBy(static s => s.CreatedAtUtc)
            .ToArray();
    }

    /// <summary>
    /// Closes a development session, unloading its active collectible ALC, expiring its registry record,
    /// and removing its per-session staging directories on disk.
    /// </summary>
    public async ValueTask<bool> CloseSessionAsync(string sessionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sessionId);
        if (!_sessions.TryRemove(sessionId.Trim(), out DevelopmentSession? session))
        {
            return false;
        }

        await CloseSessionCoreAsync(session, "dev session closed", ct).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Extracts a validated <c>.spider</c> ZIP archive and deploys it into <paramref name="session"/> under
    /// <c>dev.&lt;session&gt;.&lt;sequence&gt;</c>.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> DeployArchiveAsync(
        DevelopmentSession session,
        string archivePath,
        string devPackagesRoot,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentException.ThrowIfNullOrWhiteSpace(archivePath);
        ArgumentException.ThrowIfNullOrWhiteSpace(devPackagesRoot);

        if (session.IsClosed)
        {
            throw new ObjectDisposedException(nameof(DevelopmentSession), $"Development session '{session.SessionId}' has been closed.");
        }

        string tempExtractDir = Path.Combine(
            Path.GetFullPath(devPackagesRoot),
            ".extract",
            $"{session.SessionId}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempExtractDir);
        try
        {
            SpiderPackageInstaller tempInstaller = new(_securityOptions);
            InstalledSpiderPackage validated = await tempInstaller
                .InstallFromArchiveAsync(archivePath, tempExtractDir, ct: ct)
                .ConfigureAwait(false);
            return await DeployBuildOutputAsync(session, validated.StagedDirectoryPath, devPackagesRoot, ct)
                .ConfigureAwait(false);
        }
        finally
        {
            TryDeleteDirectory(tempExtractDir);
        }
    }

    /// <summary>
    /// Stages a compiled build output directory into a new immutable <c>dev.&lt;session&gt;.&lt;sequence&gt;</c>
    /// directory, loads and verifies it in a collectible ALC, updates <see cref="DevelopmentSession.CurrentVersion"/>
    /// ONLY on success, and cooperatively unloads the previous dev version.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> DeployBuildOutputAsync(
        DevelopmentSession session,
        string buildOutputDirectory,
        string devPackagesRoot,
        CancellationToken ct = default) =>
        await DeployBuildOutputAsync(session, buildOutputDirectory, devPackagesRoot, onStageCompleted: null, onLoadCompleted: null, ct)
            .ConfigureAwait(false);

    /// <summary>
    /// Stages and deploys a compiled build output directory while reporting separated stage and load/verify timings.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> DeployBuildOutputAsync(
        DevelopmentSession session,
        string buildOutputDirectory,
        string devPackagesRoot,
        Action<double>? onStageCompleted,
        Action<double>? onLoadCompleted,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentException.ThrowIfNullOrWhiteSpace(buildOutputDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(devPackagesRoot);

        if (session.IsClosed)
        {
            throw new ObjectDisposedException(nameof(DevelopmentSession), $"Development session '{session.SessionId}' has been closed.");
        }

        long stageStart = System.Diagnostics.Stopwatch.GetTimestamp();
        if (!Directory.Exists(buildOutputDirectory))
        {
            throw new SpiderPackageValidationException($"Build output directory '{buildOutputDirectory}' does not exist.");
        }

        SpiderPackagePathValidator.RejectAnySymlinkOrReparsePoint(buildOutputDirectory);

        string sourceManifestPath = Path.Combine(buildOutputDirectory, "spider.json");
        if (!File.Exists(sourceManifestPath))
        {
            throw new SpiderPackageValidationException($"Build output '{buildOutputDirectory}' is missing spider.json.");
        }

        long seq = session.NextSequence();
        string devVersion = $"dev.{session.SessionId}.{seq}";

        // Materialize an isolated temporary copy with the rewritten dev.<session>.<seq> manifest version
        // so the original build output is never mutated and shared framework DLLs are excluded cleanly.
        string fullDevRoot = Path.GetFullPath(devPackagesRoot);
        string sessionStagingRoot = Path.Combine(fullDevRoot, session.SessionId);
        string tempPrepDir = Path.Combine(fullDevRoot, ".prep", $"{session.SessionId}-{seq}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempPrepDir);

        try
        {
            CopyBuildOutputExcludingFrameworkAssemblies(buildOutputDirectory, tempPrepDir, _securityOptions);
            RewriteManifestVersion(Path.Combine(tempPrepDir, "spider.json"), session.PackageId, devVersion);
            string prepManifestPath = Path.Combine(tempPrepDir, "spider.json");
            SpiderPackageManifest devManifest = SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(prepManifestPath));
            if (devManifest.JsBundles is { Count: > 0 })
            {
                SpiderPackageManifest stamped = SpiderPackageJsValidator.StampBundleHashes(tempPrepDir, devManifest, _securityOptions);
                File.WriteAllText(prepManifestPath, stamped.ToJson(), new System.Text.UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
            }

            await session.LifecycleGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (session.IsClosed)
                {
                    throw new ObjectDisposedException(nameof(DevelopmentSession), $"Development session '{session.SessionId}' was closed during deployment.");
                }

                Directory.CreateDirectory(sessionStagingRoot);
                session.TrackStagingDirectory(sessionStagingRoot);

                InstalledSpiderPackage installed = await _installer.InstallFromDirectoryAsync(
                    tempPrepDir,
                    sessionStagingRoot,
                    isDevSession: true,
                    devSessionId: session.SessionId,
                    expiresAtUtc: session.ExpiresAtUtc,
                    ct).ConfigureAwait(false);
                onStageCompleted?.Invoke(System.Diagnostics.Stopwatch.GetElapsedTime(stageStart).TotalMilliseconds);

                long loadStart = System.Diagnostics.Stopwatch.GetTimestamp();
                await _loader.LoadPackageAsync(installed, ct).ConfigureAwait(false);
                try
                {
                    if (session.IsClosed)
                    {
                        await _loader.UnloadAsync(installed.VersionId, ct).ConfigureAwait(false);
                        throw new ObjectDisposedException(nameof(DevelopmentSession), $"Development session '{session.SessionId}' was closed during deployment.");
                    }

                    await _store.TransitionStateAsync(installed.VersionId, PluginLifecycleState.Loaded, ct: ct).ConfigureAwait(false);
                    await _store.TransitionStateAsync(installed.VersionId, PluginLifecycleState.Active, ct: ct).ConfigureAwait(false);

                    SpiderVersionId? previous = session.SwapCurrentVersion(installed.VersionId);
                    if (previous is not null)
                    {
                        await _store.TransitionStateAsync(previous, PluginLifecycleState.Draining, ct: ct).ConfigureAwait(false);
                        await _store.TransitionStateAsync(previous, PluginLifecycleState.Unloading, ct: ct).ConfigureAwait(false);
                        PluginLifecycleState unloadResult = await _loader.UnloadAsync(previous, ct).ConfigureAwait(false);
                        await _store.TransitionStateAsync(previous, unloadResult, ct: ct).ConfigureAwait(false);
                    }

                    onLoadCompleted?.Invoke(System.Diagnostics.Stopwatch.GetElapsedTime(loadStart).TotalMilliseconds);
                    return installed;
                }
                catch
                {
                    onLoadCompleted?.Invoke(System.Diagnostics.Stopwatch.GetElapsedTime(loadStart).TotalMilliseconds);
                    if (_loader.IsLoaded(installed.VersionId) &&
                        !Equals(session.CurrentVersion, installed.VersionId))
                    {
                        try
                        {
                            await _loader.UnloadAsync(installed.VersionId, CancellationToken.None).ConfigureAwait(false);
                        }
                        catch
                        {
                        }
                    }

                    throw;
                }
            }
            finally
            {
                session.LifecycleGate.Release();
            }
        }
        finally
        {
            TryDeleteDirectory(tempPrepDir);
        }
    }

    /// <summary>
    /// Expires and cleans up development sessions whose TTL has elapsed, unloading their active ALCs,
    /// deleting their staged directories, and removing expired rows from <see cref="IPluginRegistryStore"/>.
    /// </summary>
    public async ValueTask<int> CleanupExpiredAsync(CancellationToken ct = default)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        foreach ((string sid, DevelopmentSession session) in _sessions)
        {
            if ((session.ExpiresAtUtc <= now || session.IsClosed) && _sessions.TryRemove(sid, out _))
            {
                await CloseSessionCoreAsync(session, "dev session expired", ct).ConfigureAwait(false);
            }
        }

        return await _store.CleanupExpiredDevSessionsAsync(now, ct).ConfigureAwait(false);
    }

    private async ValueTask CloseSessionCoreAsync(DevelopmentSession session, string reason, CancellationToken ct)
    {
        session.MarkClosed();
        await session.LifecycleGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            SpiderVersionId? active = session.ClearCurrentVersion();
            if (active is not null)
            {
                try
                {
                    await _store.TransitionStateAsync(active, PluginLifecycleState.Draining, reason, ct: ct).ConfigureAwait(false);
                    await _store.TransitionStateAsync(active, PluginLifecycleState.Unloading, reason, ct: ct).ConfigureAwait(false);
                }
                catch
                {
                }

                if (_loader.IsLoaded(active))
                {
                    PluginLifecycleState unloadState = await _loader.UnloadAsync(active, ct).ConfigureAwait(false);
                    try
                    {
                        await _store.TransitionStateAsync(active, unloadState, reason, ct: ct).ConfigureAwait(false);
                    }
                    catch
                    {
                    }
                }
            }

            foreach (string stagingDir in session.DrainStagingDirectories())
            {
                TryDeleteDirectory(stagingDir);
            }
        }
        finally
        {
            session.LifecycleGate.Release();
        }
    }

    private static void CopyBuildOutputExcludingFrameworkAssemblies(
        string sourceDir,
        string destDir,
        SpiderPackageSecurityOptions securityOptions)
    {
        string srcFull = Path.GetFullPath(sourceDir);
        SpiderPackagePathValidator.RejectAnySymlinkOrReparsePoint(srcFull);

        Stack<string> pendingDirs = new();
        pendingDirs.Push(srcFull);

        HashSet<string> seenEntries = new(StringComparer.OrdinalIgnoreCase);
        int entryCount = 0;
        long totalBytes = 0;

        while (pendingDirs.Count > 0)
        {
            string currentDir = pendingDirs.Pop();
            foreach (string entryPath in Directory.EnumerateFileSystemEntries(currentDir))
            {
                // Reject ALL symlinks/reparse points (files, directories, junctions, dangling links) before traversal or copy.
                SpiderPackagePathValidator.RejectAnySymlinkOrReparsePoint(entryPath);
                SpiderPackagePathValidator.EnsureNoSymlinkEscape(srcFull, entryPath);

                string entryName = Path.GetFileName(entryPath);
                string relRaw = Path.GetRelativePath(srcFull, entryPath);

                if (Directory.Exists(entryPath))
                {
                    entryCount++;
                    if (entryCount > securityOptions.MaxEntryCount)
                    {
                        throw new SpiderPackageValidationException(
                            $"Dev build output exceeds MaxEntryCount ({securityOptions.MaxEntryCount}).");
                    }

                    _ = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(relRaw);
                    pendingDirs.Push(entryPath);
                    continue;
                }

                if (SpiderPackagePathValidator.IsIncompleteMarker(entryName) ||
                    SpiderPackagePathValidator.IsIgnoredNoiseFile(entryName))
                {
                    continue;
                }

                if (string.Equals(entryName, "Maguire.Abstractions.dll", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(entryName, "Maguire.Abstractions.pdb", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(entryName, "Maguire.Abstractions.xml", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(entryName, "Maguire.Sdk.dll", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(entryName, "Maguire.Sdk.pdb", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(entryName, "Maguire.Sdk.xml", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                entryCount++;
                if (entryCount > securityOptions.MaxEntryCount)
                {
                    throw new SpiderPackageValidationException(
                        $"Dev build output exceeds MaxEntryCount ({securityOptions.MaxEntryCount}).");
                }

                string normalizedRel = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(relRaw);
                if (!seenEntries.Add(normalizedRel))
                {
                    throw new SpiderPackageValidationException(
                        $"Dev build output contains case-colliding entry '{normalizedRel}'.");
                }

                FileInfo fi = new(entryPath);
                long fileLen = fi.Length;
                if (fileLen > securityOptions.MaxEntryBytes)
                {
                    throw new SpiderPackageValidationException(
                        $"Dev build output file '{normalizedRel}' ({fileLen} bytes) exceeds MaxEntryBytes ({securityOptions.MaxEntryBytes}).");
                }

                totalBytes += fileLen;
                if (totalBytes > securityOptions.MaxUncompressedBytes)
                {
                    throw new SpiderPackageValidationException(
                        $"Dev build output total size ({totalBytes} bytes) exceeds MaxUncompressedBytes ({securityOptions.MaxUncompressedBytes}).");
                }

                string dest = SpiderPackagePathValidator.ResolveSafeDestinationPath(destDir, normalizedRel);
                Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
                File.Copy(entryPath, dest, overwrite: true);
            }
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }

    private static void RewriteManifestVersion(string manifestPath, string packageId, string devVersion)
    {
        JsonNode? root = JsonNode.Parse(File.ReadAllBytes(manifestPath));
        if (root is not JsonObject obj)
        {
            throw new SpiderPackageValidationException("spider.json root must be a JSON object.");
        }

        obj["packageId"] = packageId;
        obj["version"] = devVersion;
        File.WriteAllText(manifestPath, obj.ToJsonString(new JsonSerializerOptions { WriteIndented = true }));
    }

    private static string SanitizeSessionSegment(string raw)
    {
        char[] chars = raw.Trim().ToCharArray();
        for (int i = 0; i < chars.Length; i++)
        {
            char c = chars[i];
            if (!(char.IsLetterOrDigit(c) || c is '-' or '_'))
            {
                chars[i] = '-';
            }
        }

        return new string(chars);
    }
}
