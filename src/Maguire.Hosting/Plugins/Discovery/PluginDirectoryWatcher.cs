using System.Collections.Concurrent;
using System.Threading.Channels;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;

namespace Maguire.Hosting.Plugins.Discovery;

/// <summary>
/// Options configuring <see cref="PluginDirectoryWatcher"/> (<c>05-SPIDER-PACKAGE.md</c> §3).
/// </summary>
public sealed class PluginDirectoryWatcherOptions
{
    /// <summary>
    /// Gets the debounce window applied after file system events before triggering reconciliation (defaults to 150 ms).
    /// </summary>
    public TimeSpan DebounceWindow { get; init; } = TimeSpan.FromMilliseconds(150);

    /// <summary>
    /// Gets a value indicating whether newly discovered packages should also be activated automatically
    /// (defaults to <see langword="false"/> for production safety per <c>05-SPIDER-PACKAGE.md</c> §3).
    /// </summary>
    public bool AutoActivateOnDiscover { get; init; }
}

/// <summary>
/// Summary of a single idempotent directory reconciliation pass.
/// </summary>
public sealed record PluginDiscoveryReconcileResult(
    int DiscoveredCount,
    int InstalledCount,
    int SkippedLooseFilesCount,
    IReadOnlyList<string> Errors);

/// <summary>
/// Watches a drop-in plugin directory with debounced file system notifications and idempotent full
/// reconciliation scans (<c>05-SPIDER-PACKAGE.md</c> §3). Never executes arbitrary loose <c>.dll</c> files;
/// only processes valid <c>.spider</c> archives and manifest-verified directory packages.
/// </summary>
public sealed class PluginDirectoryWatcher : IAsyncDisposable
{
    private readonly string _watchDirectory;
    private readonly string _packagesRoot;
    private readonly AuthoritativePluginRegistry _registry;
    private readonly PluginDirectoryWatcherOptions _options;
    private readonly Channel<byte> _reconcileSignals;
    private readonly SemaphoreSlim _reconcileGate = new(1, 1);
    private readonly ConcurrentQueue<string> _recentErrors = new();
    private FileSystemWatcher? _watcher;
    private CancellationTokenSource? _loopCts;
    private Task? _backgroundLoop;

    /// <summary>
    /// Initializes a new <see cref="PluginDirectoryWatcher"/>.
    /// </summary>
    public PluginDirectoryWatcher(
        string watchDirectory,
        string packagesRoot,
        AuthoritativePluginRegistry registry,
        PluginDirectoryWatcherOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(watchDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(packagesRoot);
        ArgumentNullException.ThrowIfNull(registry);

        _watchDirectory = Path.GetFullPath(watchDirectory);
        _packagesRoot = Path.GetFullPath(packagesRoot);
        _registry = registry;
        _options = options ?? new PluginDirectoryWatcherOptions();

        _reconcileSignals = Channel.CreateBounded<byte>(new BoundedChannelOptions(1)
        {
            FullMode = BoundedChannelFullMode.DropWrite,
            SingleReader = true,
            SingleWriter = false,
        });
    }

    /// <summary>
    /// Gets recent discovery or validation error messages recorded without crashing the host.
    /// </summary>
    public IReadOnlyList<string> RecentErrors => _recentErrors.ToArray();

    /// <summary>
    /// Starts watching <c>watchDirectory</c> and performs an initial idempotent reconciliation pass.
    /// </summary>
    public async ValueTask StartAsync(CancellationToken ct = default)
    {
        Directory.CreateDirectory(_watchDirectory);
        Directory.CreateDirectory(_packagesRoot);

        await ReconcileOnceAsync(ct).ConfigureAwait(false);

        _loopCts = new CancellationTokenSource();
        _backgroundLoop = Task.Run(() => RunDebouncedLoopAsync(_loopCts.Token), CancellationToken.None);

        _watcher = new FileSystemWatcher(_watchDirectory)
        {
            IncludeSubdirectories = false,
            NotifyFilter = NotifyFilters.FileName | NotifyFilters.DirectoryName | NotifyFilters.LastWrite,
            EnableRaisingEvents = true,
        };

        _watcher.Created += OnFileSystemChanged;
        _watcher.Changed += OnFileSystemChanged;
        _watcher.Renamed += OnFileSystemChanged;
    }

    /// <summary>
    /// Performs an idempotent directory scan, validating and staging <c>.spider</c> archives and manifest-bearing
    /// subdirectories while ignoring loose <c>.dll</c> files and incomplete <c>.writing</c> markers.
    /// </summary>
    public async ValueTask<PluginDiscoveryReconcileResult> ReconcileOnceAsync(CancellationToken ct = default)
    {
        if (!Directory.Exists(_watchDirectory))
        {
            return new PluginDiscoveryReconcileResult(0, 0, 0, Array.Empty<string>());
        }

        await _reconcileGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            int discovered = 0;
            int installed = 0;
            int skippedLoose = 0;
            List<string> errors = [];

            foreach (string filePath in Directory.EnumerateFiles(_watchDirectory, "*", SearchOption.TopDirectoryOnly))
            {
                ct.ThrowIfCancellationRequested();
                string fileName = Path.GetFileName(filePath);
                if (SpiderPackagePathValidator.IsIncompleteMarker(fileName) ||
                    SpiderPackagePathValidator.IsIgnoredNoiseFile(fileName))
                {
                    continue;
                }

                if (!fileName.EndsWith(".spider", StringComparison.OrdinalIgnoreCase))
                {
                    // Never execute arbitrary loose .dll or unknown files!
                    skippedLoose++;
                    continue;
                }

                discovered++;
                try
                {
                    await _registry.InstallAndLoadArchiveAsync(
                        filePath,
                        _packagesRoot,
                        activate: _options.AutoActivateOnDiscover,
                        PluginActivationMode.GracefulDrain,
                        ct).ConfigureAwait(false);
                    installed++;
                }
                catch (Exception ex)
                {
                    RecordError(errors, $"{fileName}: {ex.Message}");
                }
            }

            foreach (string dirPath in Directory.EnumerateDirectories(_watchDirectory, "*", SearchOption.TopDirectoryOnly))
            {
                ct.ThrowIfCancellationRequested();
                string dirName = Path.GetFileName(dirPath);
                if (dirName.StartsWith('.'))
                {
                    continue;
                }

                if (!File.Exists(Path.Combine(dirPath, "spider.json")))
                {
                    skippedLoose++;
                    continue;
                }

                discovered++;
                try
                {
                    await _registry.InstallAndLoadDirectoryAsync(
                        dirPath,
                        _packagesRoot,
                        activate: _options.AutoActivateOnDiscover,
                        PluginActivationMode.GracefulDrain,
                        ct).ConfigureAwait(false);
                    installed++;
                }
                catch (Exception ex)
                {
                    RecordError(errors, $"{dirName}: {ex.Message}");
                }
            }

            return new PluginDiscoveryReconcileResult(discovered, installed, skippedLoose, errors);
        }
        finally
        {
            _reconcileGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_watcher is not null)
        {
            _watcher.EnableRaisingEvents = false;
            _watcher.Created -= OnFileSystemChanged;
            _watcher.Changed -= OnFileSystemChanged;
            _watcher.Renamed -= OnFileSystemChanged;
            _watcher.Dispose();
            _watcher = null;
        }

        _reconcileSignals.Writer.TryComplete();

        if (_loopCts is not null)
        {
            await _loopCts.CancelAsync().ConfigureAwait(false);
            if (_backgroundLoop is not null)
            {
                try
                {
                    await _backgroundLoop.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }

            _loopCts.Dispose();
            _loopCts = null;
        }

        _reconcileGate.Dispose();
    }

    private void OnFileSystemChanged(object sender, FileSystemEventArgs e) =>
        _reconcileSignals.Writer.TryWrite(1);

    private async Task RunDebouncedLoopAsync(CancellationToken ct)
    {
        try
        {
            while (await _reconcileSignals.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
            {
                while (_reconcileSignals.Reader.TryRead(out _))
                {
                }

                await Task.Delay(_options.DebounceWindow, ct).ConfigureAwait(false);
                while (_reconcileSignals.Reader.TryRead(out _))
                {
                }

                await ReconcileOnceAsync(ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private void RecordError(List<string> errors, string message)
    {
        errors.Add(message);
        _recentErrors.Enqueue(message);
        while (_recentErrors.Count > 128 && _recentErrors.TryDequeue(out _))
        {
        }
    }
}
