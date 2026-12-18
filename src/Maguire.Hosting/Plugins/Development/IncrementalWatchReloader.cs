using System.Diagnostics;
using System.Text;
using System.Threading.Channels;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Hosting.Plugins.Development;

/// <summary>
/// Result of compiling a Spider project during incremental watch reload (<c>07-DEVELOPMENT.md</c> §3).
/// </summary>
/// <param name="Succeeded">Whether compilation succeeded.</param>
/// <param name="OutputDirectory">Build output directory containing compiled DLL, PDB, deps.json, and spider.json.</param>
/// <param name="Diagnostics">Compiler output/diagnostics captured on success or failure.</param>
public sealed record DevBuildResult(
    bool Succeeded,
    string OutputDirectory,
    string Diagnostics);

/// <summary>
/// Separated phase timing breakdown and outcome for a single incremental watch reload cycle (<c>D07</c>).
/// </summary>
public sealed record DevReloadResult(
    bool Succeeded,
    SpiderVersionId ActiveVersion,
    SpiderVersionId? AttemptedVersion,
    double CompileMs,
    double SyncStageMs,
    double LoadVerifyMs,
    double TotalMs,
    string? Diagnostics);

/// <summary>
/// Options configuring <see cref="IncrementalWatchReloader"/> (<c>07-DEVELOPMENT.md</c> §3).
/// </summary>
public sealed class IncrementalWatchReloaderOptions
{
    /// <summary>
    /// Gets the debounce window coalescing rapid source edits (defaults to 100 ms).
    /// </summary>
    public TimeSpan DebounceWindow { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Gets the MSBuild configuration used by default <c>dotnet build --no-restore</c> invocations (defaults to <c>Release</c>).
    /// </summary>
    public string Configuration { get; init; } = "Release";

    /// <summary>
    /// Gets an optional custom build delegate replacing <c>dotnet build --no-restore</c> (used for testing or custom toolchains).
    /// </summary>
    public Func<CancellationToken, ValueTask<DevBuildResult>>? BuildDelegate { get; init; }
}

/// <summary>
/// Debounced source watch reloader running incremental builds (<c>dotnet build --no-restore</c>),
/// staging compiled artifacts + <c>.pdb</c> symbols into immutable <c>dev.&lt;session&gt;.&lt;seq&gt;</c>
/// directories, verifying &amp; swapping collectible ALCs, and preserving the prior working version on compile errors
/// (<c>07-DEVELOPMENT.md</c> §3, <c>D07</c>).
/// </summary>
public sealed class IncrementalWatchReloader : IAsyncDisposable
{
    private readonly string _projectPath;
    private readonly SpiderDevHost _devHost;
    private readonly IncrementalWatchReloaderOptions _options;
    private readonly Channel<byte> _changeSignals;
    private readonly SemaphoreSlim _reloadGate = new(1, 1);
    private FileSystemWatcher? _watcher;
    private CancellationTokenSource? _loopCts;
    private Task? _loopTask;

    /// <summary>
    /// Initializes a new <see cref="IncrementalWatchReloader"/>.
    /// </summary>
    public IncrementalWatchReloader(
        string projectPath,
        SpiderDevHost devHost,
        IncrementalWatchReloaderOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(projectPath);
        ArgumentNullException.ThrowIfNull(devHost);

        _projectPath = Path.GetFullPath(projectPath);
        _devHost = devHost;
        _options = options ?? new IncrementalWatchReloaderOptions();

        _changeSignals = Channel.CreateBounded<byte>(new BoundedChannelOptions(1)
        {
            FullMode = BoundedChannelFullMode.DropWrite,
            SingleReader = true,
            SingleWriter = false,
        });
    }

    /// <summary>
    /// Occurs whenever a debounced watch reload completes (either succeeding or preserving the prior version on failure).
    /// </summary>
    public event Action<DevReloadResult>? ReloadCompleted;

    /// <summary>
    /// Starts watching the directory containing the Spider project for <c>.cs</c>, <c>.csproj</c>, and <c>spider.json</c> changes.
    /// </summary>
    public void StartWatching()
    {
        string? watchDir = Path.GetDirectoryName(_projectPath);
        if (string.IsNullOrWhiteSpace(watchDir) || !Directory.Exists(watchDir))
        {
            throw new DirectoryNotFoundException($"Project directory for '{_projectPath}' does not exist.");
        }

        _loopCts = new CancellationTokenSource();
        _loopTask = Task.Run(() => RunDebouncedLoopAsync(_loopCts.Token), CancellationToken.None);

        _watcher = new FileSystemWatcher(watchDir)
        {
            IncludeSubdirectories = true,
            NotifyFilter = NotifyFilters.FileName | NotifyFilters.LastWrite | NotifyFilters.CreationTime,
            EnableRaisingEvents = true,
        };
        _watcher.Changed += OnWatchedFileChanged;
        _watcher.Created += OnWatchedFileChanged;
        _watcher.Renamed += OnWatchedFileChanged;
    }

    /// <summary>
    /// Executes one full incremental build -> stage -> collectible ALC verify/swap cycle with separated phase timings.
    /// If compilation or verification fails, preserves the previous <see cref="DevelopmentSession.CurrentVersion"/> untouched.
    /// </summary>
    public async ValueTask<DevReloadResult> TriggerReloadAsync(CancellationToken ct = default)
    {
        await _reloadGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            long totalStart = Stopwatch.GetTimestamp();
            SpiderVersionId? previousActive = _devHost.Session.CurrentVersion;

            long compileStart = Stopwatch.GetTimestamp();
            DevBuildResult build;
            try
            {
                build = _options.BuildDelegate is not null
                    ? await _options.BuildDelegate(ct).ConfigureAwait(false)
                    : await RunDotnetBuildNoRestoreAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                double compileFailMs = Stopwatch.GetElapsedTime(totalStart).TotalMilliseconds;
                SpiderVersionId preserved = previousActive
                    ?? new SpiderVersionId(_devHost.Session.PackageId, "dev.none", "none");
                DevReloadResult exceptionFail = new(
                    Succeeded: false,
                    ActiveVersion: preserved,
                    AttemptedVersion: null,
                    CompileMs: Stopwatch.GetElapsedTime(compileStart).TotalMilliseconds,
                    SyncStageMs: 0,
                    LoadVerifyMs: 0,
                    TotalMs: compileFailMs,
                    Diagnostics: $"{ex.GetType().Name}: {ex.Message}");
                ReloadCompleted?.Invoke(exceptionFail);
                return exceptionFail;
            }
            double compileMs = Stopwatch.GetElapsedTime(compileStart).TotalMilliseconds;

            if (!build.Succeeded)
            {
                double totalFailMs = Stopwatch.GetElapsedTime(totalStart).TotalMilliseconds;
                SpiderVersionId preserved = previousActive
                    ?? new SpiderVersionId(_devHost.Session.PackageId, "dev.none", "none");
                DevReloadResult failResult = new(
                    Succeeded: false,
                    ActiveVersion: preserved,
                    AttemptedVersion: null,
                    CompileMs: compileMs,
                    SyncStageMs: 0,
                    LoadVerifyMs: 0,
                    TotalMs: totalFailMs,
                    Diagnostics: build.Diagnostics);
                ReloadCompleted?.Invoke(failResult);
                return failResult;
            }

            // Stage + Load/Verify measured explicitly as separated phases.
            long stageStart = Stopwatch.GetTimestamp();
            (Packaging.InstalledSpiderPackage Package, string DevVersion) staged;
            try
            {
                staged = await StageDevBuildAsync(build.OutputDirectory, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                double stageFailMs = Stopwatch.GetElapsedTime(totalStart).TotalMilliseconds;
                SpiderVersionId preserved = previousActive
                    ?? new SpiderVersionId(_devHost.Session.PackageId, "dev.none", "none");
                DevReloadResult stageFailResult = new(
                    Succeeded: false,
                    ActiveVersion: preserved,
                    AttemptedVersion: null,
                    CompileMs: compileMs,
                    SyncStageMs: Stopwatch.GetElapsedTime(stageStart).TotalMilliseconds,
                    LoadVerifyMs: 0,
                    TotalMs: stageFailMs,
                    Diagnostics: $"{ex.GetType().Name}: {ex.Message}");
                ReloadCompleted?.Invoke(stageFailResult);
                return stageFailResult;
            }
            double stageMs = Stopwatch.GetElapsedTime(stageStart).TotalMilliseconds;

            long loadStart = Stopwatch.GetTimestamp();
            try
            {
                await _devHost.Loader.LoadPackageAsync(staged.Package, ct).ConfigureAwait(false);
                await _devHost.RegistryStore.TransitionStateAsync(staged.Package.VersionId, Abstractions.Lifecycle.PluginLifecycleState.Loaded, ct: ct).ConfigureAwait(false);
                await _devHost.RegistryStore.TransitionStateAsync(staged.Package.VersionId, Abstractions.Lifecycle.PluginLifecycleState.Active, ct: ct).ConfigureAwait(false);

                SpiderVersionId? superseded = _devHost.Session.SwapCurrentVersion(staged.Package.VersionId);
                if (superseded is not null)
                {
                    await _devHost.RegistryStore.TransitionStateAsync(superseded, Abstractions.Lifecycle.PluginLifecycleState.Draining, ct: ct).ConfigureAwait(false);
                    await _devHost.RegistryStore.TransitionStateAsync(superseded, Abstractions.Lifecycle.PluginLifecycleState.Unloading, ct: ct).ConfigureAwait(false);
                    var unloadState = await _devHost.Loader.UnloadAsync(superseded, ct).ConfigureAwait(false);
                    await _devHost.RegistryStore.TransitionStateAsync(superseded, unloadState, ct: ct).ConfigureAwait(false);
                }

                double loadMs = Stopwatch.GetElapsedTime(loadStart).TotalMilliseconds;
                double totalMs = Stopwatch.GetElapsedTime(totalStart).TotalMilliseconds;
                DevReloadResult okResult = new(
                    Succeeded: true,
                    ActiveVersion: staged.Package.VersionId,
                    AttemptedVersion: staged.Package.VersionId,
                    CompileMs: compileMs,
                    SyncStageMs: stageMs,
                    LoadVerifyMs: loadMs,
                    TotalMs: totalMs,
                    Diagnostics: build.Diagnostics);
                ReloadCompleted?.Invoke(okResult);
                return okResult;
            }
            catch (Exception ex)
            {
                double loadMs = Stopwatch.GetElapsedTime(loadStart).TotalMilliseconds;
                double totalMs = Stopwatch.GetElapsedTime(totalStart).TotalMilliseconds;
                SpiderVersionId preserved = previousActive ?? staged.Package.VersionId;
                DevReloadResult failResult = new(
                    Succeeded: false,
                    ActiveVersion: preserved,
                    AttemptedVersion: staged.Package.VersionId,
                    CompileMs: compileMs,
                    SyncStageMs: stageMs,
                    LoadVerifyMs: loadMs,
                    TotalMs: totalMs,
                    Diagnostics: ex.Message);
                ReloadCompleted?.Invoke(failResult);
                return failResult;
            }
        }
        finally
        {
            _reloadGate.Release();
        }
    }

    private async ValueTask<(Packaging.InstalledSpiderPackage Package, string Version)> StageDevBuildAsync(
        string outputDirectory,
        CancellationToken ct)
    {
        long seq = _devHost.Session.NextSequence();
        string devVersion = $"dev.{_devHost.Session.SessionId}.{seq}";
        string prepDir = Path.Combine(_devHost.DevPackagesRoot, ".prep", $"{_devHost.Session.SessionId}-{seq}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(prepDir);

        try
        {
            string srcFull = Path.GetFullPath(outputDirectory);
            foreach (string filePath in Directory.EnumerateFiles(srcFull, "*", SearchOption.AllDirectories))
            {
                string fileName = Path.GetFileName(filePath);
                if (Packaging.SpiderPackagePathValidator.IsIncompleteMarker(fileName) ||
                    Packaging.SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName) ||
                    string.Equals(fileName, "Maguire.Abstractions.dll", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(fileName, "Maguire.Abstractions.pdb", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(fileName, "Maguire.Abstractions.xml", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(fileName, "Maguire.Sdk.dll", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(fileName, "Maguire.Sdk.pdb", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(fileName, "Maguire.Sdk.xml", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                string rel = Path.GetRelativePath(srcFull, filePath);
                string dest = Path.Combine(prepDir, rel);
                Directory.CreateDirectory(Path.GetDirectoryName(dest)!);
                File.Copy(filePath, dest, overwrite: true);
            }

            string manifestPath = Path.Combine(prepDir, "spider.json");
            if (!File.Exists(manifestPath))
            {
                throw new Packaging.SpiderPackageValidationException($"Build output '{outputDirectory}' is missing spider.json.");
            }

            var jsonNode = System.Text.Json.Nodes.JsonNode.Parse(await File.ReadAllBytesAsync(manifestPath, ct).ConfigureAwait(false))
                as System.Text.Json.Nodes.JsonObject
                ?? throw new Packaging.SpiderPackageValidationException("spider.json must be a JSON object.");
            jsonNode["packageId"] = _devHost.Session.PackageId;
            jsonNode["version"] = devVersion;
            await File.WriteAllTextAsync(
                manifestPath,
                jsonNode.ToJsonString(new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
                ct).ConfigureAwait(false);

            Packaging.SpiderPackageInstaller installer = new(registryStore: _devHost.RegistryStore);
            Packaging.InstalledSpiderPackage installed = await installer.InstallFromDirectoryAsync(
                prepDir,
                _devHost.DevPackagesRoot,
                isDevSession: true,
                devSessionId: _devHost.Session.SessionId,
                expiresAtUtc: _devHost.Session.ExpiresAtUtc,
                ct).ConfigureAwait(false);

            return (installed, devVersion);
        }
        finally
        {
            try
            {
                if (Directory.Exists(prepDir))
                {
                    Directory.Delete(prepDir, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    private async ValueTask<DevBuildResult> RunDotnetBuildNoRestoreAsync(CancellationToken ct)
    {
        string outputDir = Path.Combine(
            Path.GetDirectoryName(_projectPath)!,
            "bin",
            _options.Configuration,
            "net11.0");

        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        psi.ArgumentList.Add("build");
        psi.ArgumentList.Add(_projectPath);
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add(_options.Configuration);
        psi.ArgumentList.Add("--no-restore");
        psi.ArgumentList.Add("-v:q");
        psi.ArgumentList.Add("-nologo");

        using Process process = Process.Start(psi)
            ?? throw new InvalidOperationException("Failed to start dotnet build process.");

        StringBuilder stdout = new();
        StringBuilder stderr = new();
        Task outTask = ReadStreamAsync(process.StandardOutput, stdout, ct);
        Task errTask = ReadStreamAsync(process.StandardError, stderr, ct);

        await process.WaitForExitAsync(ct).ConfigureAwait(false);
        await Task.WhenAll(outTask, errTask).ConfigureAwait(false);

        string diagnostics = string.Concat(stdout.ToString(), Environment.NewLine, stderr.ToString()).Trim();
        return new DevBuildResult(process.ExitCode == 0, outputDir, diagnostics);
    }

    private static async Task ReadStreamAsync(StreamReader reader, StringBuilder sb, CancellationToken ct)
    {
        while (await reader.ReadLineAsync(ct).ConfigureAwait(false) is { } line)
        {
            sb.AppendLine(line);
        }
    }

    private void OnWatchedFileChanged(object sender, FileSystemEventArgs e)
    {
        string ext = Path.GetExtension(e.Name ?? string.Empty);
        if (ext.Equals(".cs", StringComparison.OrdinalIgnoreCase) ||
            ext.Equals(".csproj", StringComparison.OrdinalIgnoreCase) ||
            string.Equals(Path.GetFileName(e.Name), "spider.json", StringComparison.OrdinalIgnoreCase))
        {
            _changeSignals.Writer.TryWrite(1);
        }
    }

    private async Task RunDebouncedLoopAsync(CancellationToken ct)
    {
        try
        {
            while (await _changeSignals.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (_changeSignals.Reader.TryRead(out _))
                {
                }

                await Task.Delay(_options.DebounceWindow, ct).ConfigureAwait(false);
                while (_changeSignals.Reader.TryRead(out _))
                {
                }

                try
                {
                    await TriggerReloadAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    SpiderVersionId preserved = _devHost.Session.CurrentVersion
                        ?? new SpiderVersionId(_devHost.Session.PackageId, "dev.none", "none");
                    ReloadCompleted?.Invoke(new DevReloadResult(
                        Succeeded: false,
                        ActiveVersion: preserved,
                        AttemptedVersion: null,
                        CompileMs: 0,
                        SyncStageMs: 0,
                        LoadVerifyMs: 0,
                        TotalMs: 0,
                        Diagnostics: $"{ex.GetType().Name}: {ex.Message}"));
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_watcher is not null)
        {
            _watcher.EnableRaisingEvents = false;
            _watcher.Changed -= OnWatchedFileChanged;
            _watcher.Created -= OnWatchedFileChanged;
            _watcher.Renamed -= OnWatchedFileChanged;
            _watcher.Dispose();
            _watcher = null;
        }

        _changeSignals.Writer.TryComplete();

        if (_loopCts is not null)
        {
            await _loopCts.CancelAsync().ConfigureAwait(false);
            if (_loopTask is not null)
            {
                try
                {
                    await _loopTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }

            _loopCts.Dispose();
            _loopCts = null;
        }

        _reloadGate.Dispose();
    }
}
