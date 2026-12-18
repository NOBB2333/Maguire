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
}

/// <summary>
/// Isolated developer session owning a <c>dev.&lt;session&gt;.&lt;sequence&gt;</c> version namespace,
/// isolated tenant/solution identifiers, dedicated quota ceiling, and TTL cleanup (<c>07-DEVELOPMENT.md</c> §2).
/// Never claims production tasks, never writes production results, and never overwrites production default routing.
/// </summary>
public sealed class DevelopmentSession
{
    private readonly Lock _gate = new();
    private long _sequence;
    private SpiderVersionId? _currentVersion;
    private readonly List<SpiderVersionId> _history = [];

    internal DevelopmentSession(
        string sessionId,
        string packageId,
        int maxConcurrency,
        DateTimeOffset createdAtUtc,
        DateTimeOffset expiresAtUtc)
    {
        SessionId = sessionId;
        PackageId = packageId;
        TenantId = new TenantId($"dev-tenant-{sessionId}");
        SolutionId = new SolutionId($"dev-sol-{sessionId}");
        AuthorizationScope = $"dev-scope-{sessionId}";
        MaxConcurrency = maxConcurrency;
        CreatedAtUtc = createdAtUtc;
        ExpiresAtUtc = expiresAtUtc;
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

    internal long NextSequence() => Interlocked.Increment(ref _sequence);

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
}

/// <summary>
/// Manages isolated <see cref="DevelopmentSession"/> lifecycles, <c>dev.&lt;session&gt;.&lt;sequence&gt;</c>
/// package staging, collectible ALC swap, and TTL cleanup (<c>07-DEVELOPMENT.md</c> §2–3).
/// </summary>
public sealed class DevelopmentSessionManager
{
    private readonly IPluginRegistryStore _store;
    private readonly CollectibleAlcPluginLoader _loader;
    private readonly SpiderPackageInstaller _installer;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, DevelopmentSession> _sessions = new(StringComparer.Ordinal);

    /// <summary>
    /// Initializes a new <see cref="DevelopmentSessionManager"/>.
    /// </summary>
    public DevelopmentSessionManager(
        IPluginRegistryStore store,
        CollectibleAlcPluginLoader loader,
        SpiderPackageSecurityOptions? securityOptions = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(loader);

        _store = store;
        _loader = loader;
        _installer = new SpiderPackageInstaller(securityOptions, store);
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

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
        DevelopmentSession session = new(sid, options.PackageId.Trim(), options.MaxConcurrency, now, now + options.Ttl);

        if (!_sessions.TryAdd(sid, session))
        {
            throw new InvalidOperationException($"Development session '{sid}' already exists.");
        }

        return session;
    }

    /// <summary>
    /// Looks up a session by identifier.
    /// </summary>
    public DevelopmentSession? GetSession(string sessionId) =>
        _sessions.TryGetValue(sessionId, out DevelopmentSession? session) ? session : null;

    /// <summary>
    /// Stages a compiled build output directory into a new immutable <c>dev.&lt;session&gt;.&lt;sequence&gt;</c>
    /// directory, loads and verifies it in a collectible ALC, updates <see cref="DevelopmentSession.CurrentVersion"/>
    /// ONLY on success, and cooperatively unloads the previous dev version.
    /// </summary>
    public async ValueTask<InstalledSpiderPackage> DeployBuildOutputAsync(
        DevelopmentSession session,
        string buildOutputDirectory,
        string devPackagesRoot,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentException.ThrowIfNullOrWhiteSpace(buildOutputDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(devPackagesRoot);

        if (!Directory.Exists(buildOutputDirectory))
        {
            throw new SpiderPackageValidationException($"Build output directory '{buildOutputDirectory}' does not exist.");
        }

        string sourceManifestPath = Path.Combine(buildOutputDirectory, "spider.json");
        if (!File.Exists(sourceManifestPath))
        {
            throw new SpiderPackageValidationException($"Build output '{buildOutputDirectory}' is missing spider.json.");
        }

        long seq = session.NextSequence();
        string devVersion = $"dev.{session.SessionId}.{seq}";

        // Materialize an isolated temporary copy with the rewritten dev.<session>.<seq> manifest version
        // so the original build output is never mutated and shared framework DLLs are excluded cleanly.
        string tempPrepDir = Path.Combine(Path.GetFullPath(devPackagesRoot), ".prep", $"{session.SessionId}-{seq}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempPrepDir);

        try
        {
            CopyBuildOutputExcludingFrameworkAssemblies(buildOutputDirectory, tempPrepDir);
            RewriteManifestVersion(Path.Combine(tempPrepDir, "spider.json"), session.PackageId, devVersion);

            InstalledSpiderPackage installed = await _installer.InstallFromDirectoryAsync(
                tempPrepDir,
                devPackagesRoot,
                isDevSession: true,
                devSessionId: session.SessionId,
                expiresAtUtc: session.ExpiresAtUtc,
                ct).ConfigureAwait(false);

            await _loader.LoadPackageAsync(installed, ct).ConfigureAwait(false);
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

            return installed;
        }
        finally
        {
            try
            {
                if (Directory.Exists(tempPrepDir))
                {
                    Directory.Delete(tempPrepDir, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    /// <summary>
    /// Expires and cleans up development sessions whose TTL has elapsed, unloading their active ALCs
    /// and removing expired rows from <see cref="IPluginRegistryStore"/>.
    /// </summary>
    public async ValueTask<int> CleanupExpiredAsync(CancellationToken ct = default)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        foreach ((string sid, DevelopmentSession session) in _sessions)
        {
            if (session.ExpiresAtUtc <= now && _sessions.TryRemove(sid, out _))
            {
                SpiderVersionId? active = session.CurrentVersion;
                if (active is not null && _loader.IsLoaded(active))
                {
                    await _loader.UnloadAsync(active, ct).ConfigureAwait(false);
                }
            }
        }

        return await _store.CleanupExpiredDevSessionsAsync(now, ct).ConfigureAwait(false);
    }

    private static void CopyBuildOutputExcludingFrameworkAssemblies(string sourceDir, string destDir)
    {
        string srcFull = Path.GetFullPath(sourceDir);
        foreach (string filePath in Directory.EnumerateFiles(srcFull, "*", SearchOption.AllDirectories))
        {
            string fileName = Path.GetFileName(filePath);
            if (SpiderPackagePathValidator.IsIncompleteMarker(fileName) ||
                SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
            {
                continue;
            }

            if (string.Equals(fileName, "Maguire.Abstractions.dll", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(fileName, "Maguire.Abstractions.pdb", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(fileName, "Maguire.Abstractions.xml", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(fileName, "Maguire.Sdk.dll", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(fileName, "Maguire.Sdk.pdb", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(fileName, "Maguire.Sdk.xml", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string rel = Path.GetRelativePath(srcFull, filePath);
            string dest = Path.Combine(destDir, rel);
            Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
            File.Copy(filePath, dest, overwrite: true);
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
