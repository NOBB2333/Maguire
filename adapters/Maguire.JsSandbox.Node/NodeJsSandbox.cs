using System.Diagnostics;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.JsSandbox.Node;

/// <summary>
/// Out-of-process bounded Node.js implementation of <see cref="IJsSandbox"/> (<c>ADR-0018</c>).
/// Runs each invocation in an isolated Node.js child process with scrubbed environment variables,
/// V8 heap limits, optional <c>--permission</c> read-only allowlists, and strict timeout termination.
/// </summary>
public sealed class NodeJsSandbox : IJsSandbox, IJsSandboxMetricsSource
{
    private readonly NodeJsSandboxOptions _options;
    private readonly Action<string>? _diagnosticLog;
    private readonly SemaphoreSlim _slots;
    private readonly Lock _lifecycleGate = new();
    private readonly Dictionary<string, VersionRegistration> _registrations = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly string? _runnerScriptPath;
    private readonly string[] _supportedProfiles;
    private readonly NodeProcessWorker? _worker;
    private int _totalActive;
    private TaskCompletionSource? _allDrainedTcs;
    private bool _disposed;
    private bool _primitivesDisposed;

    /// <summary>
    /// Initializes a new <see cref="NodeJsSandbox"/>.
    /// Probes the configured Node.js binary once; if absent or disabled, exposes empty <see cref="SupportedProfiles"/>.
    /// </summary>
    public NodeJsSandbox(
        NodeJsSandboxOptions? options = null,
        Action<string>? diagnosticLog = null)
    {
        _options = options ?? new NodeJsSandboxOptions();
        _options.Validate();
        _diagnosticLog = diagnosticLog;
        _slots = new SemaphoreSlim(_options.MaxProcesses, _options.MaxProcesses);

        if (_options.Enabled)
        {
            string candidateRunner = ResolveRunnerPath(_options.RunnerScriptPath);
            if (File.Exists(candidateRunner) &&
                ProbeNodeRuntime(_options.NodeExecutable, candidateRunner, _options.EnablePermissionFlag, out string? versionText))
            {
                _runnerScriptPath = candidateRunner;
                _worker = new NodeProcessWorker(_options, candidateRunner);
                _supportedProfiles = [_options.ProfileId];
                _diagnosticLog?.Invoke(
                    $"NodeJsSandbox enabled: executable={_options.NodeExecutable}, version={versionText}, maxProcesses={_options.MaxProcesses}, permissionFlag={_options.EnablePermissionFlag}.");
            }
            else
            {
                _supportedProfiles = [];
                _diagnosticLog?.Invoke(
                    $"NodeJsSandbox disabled at runtime: Node executable '{_options.NodeExecutable}' (requires Node.js 24+ LTS) or runner script '{candidateRunner}' failed readiness probe.");
            }
        }
        else
        {
            _supportedProfiles = [];
        }
    }

    /// <inheritdoc />
    public IReadOnlyCollection<string> SupportedProfiles => _supportedProfiles;

    /// <inheritdoc />
    public JsSandboxPoolStats GetPoolStats()
    {
        int active;
        bool isDisposed;
        lock (_lifecycleGate)
        {
            active = _totalActive;
            isDisposed = _disposed;
        }

        return new JsSandboxPoolStats(
            Enabled: !isDisposed && _supportedProfiles.Length > 0,
            SupportedProfiles: _supportedProfiles,
            ActiveProcesses: active,
            MaxProcesses: _options.MaxProcesses,
            MaxTimeoutMs: _options.MaxTimeoutMs,
            MaxMemoryMb: _options.MaxMemoryMb,
            PermissionFlag: _options.EnablePermissionFlag);
    }

    /// <inheritdoc />
    public void RegisterBundles(SpiderVersionId versionId, IReadOnlyList<JsBundleDescriptor> bundles)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        ArgumentNullException.ThrowIfNull(bundles);

        Dictionary<string, JsBundleDescriptor> map = new(bundles.Count, StringComparer.Ordinal);
        foreach (JsBundleDescriptor bundle in bundles)
        {
            ValidateBundleDescriptor(bundle);
            map[bundle.BundleId] = bundle;
        }

        string vKey = VersionKey(versionId);
        lock (_lifecycleGate)
        {
            if (_disposed)
            {
                return;
            }

            if (_registrations.TryGetValue(vKey, out VersionRegistration? previous))
            {
                previous.IsEvicting = true;
            }

            _registrations[vKey] = new VersionRegistration(map);
        }
    }

    /// <inheritdoc />
    public async ValueTask EvictVersionAsync(SpiderVersionId versionId, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        string vKey = VersionKey(versionId);
        Task? waitTask = null;

        lock (_lifecycleGate)
        {
            if (_registrations.Remove(vKey, out VersionRegistration? reg))
            {
                reg.IsEvicting = true;
                if (reg.ActiveCount > 0)
                {
                    reg.DrainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    waitTask = reg.DrainedTcs.Task;
                }
            }
        }

        if (waitTask is not null)
        {
            try
            {
                await waitTask.WaitAsync(TimeSpan.FromMilliseconds(_options.MaxTimeoutMs + 500), ct).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Bounded drain elapsed; caller proceeds knowing no new leases can be rented for this registration.
            }
        }
    }

    /// <inheritdoc />
    public ValueTask<JsRentResult> TryRentAsync(JsBundleKey bundle, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        lock (_lifecycleGate)
        {
            if (_disposed || _worker is null || _supportedProfiles.Length == 0)
            {
                return ValueTask.FromResult(new JsRentResult(JsRentStatus.Unavailable, Lease: null, RetryAfter: null));
            }

            string vKey = VersionKey(bundle.VersionId);
            if (!_registrations.TryGetValue(vKey, out VersionRegistration? reg) ||
                reg.IsEvicting ||
                !reg.Bundles.TryGetValue(bundle.BundleId, out JsBundleDescriptor? descriptor))
            {
                return ValueTask.FromResult(new JsRentResult(JsRentStatus.Unsupported, Lease: null, RetryAfter: null));
            }

            if (!string.Equals(descriptor.EnvProfile, _options.ProfileId, StringComparison.Ordinal))
            {
                return ValueTask.FromResult(new JsRentResult(JsRentStatus.Unsupported, Lease: null, RetryAfter: null));
            }

            if (!_slots.Wait(0))
            {
                return ValueTask.FromResult(new JsRentResult(JsRentStatus.Busy, Lease: null, RetryAfter: TimeSpan.FromMilliseconds(25)));
            }

            reg.ActiveCount++;
            _totalActive++;
            IJsExecutionLease lease = new NodeExecutionLease(this, reg, descriptor, _worker, _shutdownCts.Token);
            return ValueTask.FromResult(new JsRentResult(JsRentStatus.Ready, lease, RetryAfter: null));
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        Task? waitDrained = null;
        lock (_lifecycleGate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            foreach (VersionRegistration reg in _registrations.Values)
            {
                reg.IsEvicting = true;
            }

            _registrations.Clear();
            if (_totalActive > 0)
            {
                _allDrainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                waitDrained = _allDrainedTcs.Task;
            }
        }

        try
        {
            await _shutdownCts.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }

        if (waitDrained is not null)
        {
            try
            {
                await waitDrained.WaitAsync(TimeSpan.FromMilliseconds(_options.MaxTimeoutMs + 1000)).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Avoid hanging shutdown indefinitely if a lease holder never disposed its lease.
            }
        }

        TryDisposeSyncPrimitivesIfIdle();
    }

    private bool CanStartEvaluation(VersionRegistration reg)
    {
        lock (_lifecycleGate)
        {
            return !_disposed && !reg.IsEvicting;
        }
    }

    private void ReleaseSlot(VersionRegistration reg)
    {
        bool shouldReleaseSlot;
        TaskCompletionSource? regDrained = null;
        TaskCompletionSource? allDrained = null;

        lock (_lifecycleGate)
        {
            if (reg.ActiveCount > 0)
            {
                reg.ActiveCount--;
            }

            if (reg.ActiveCount == 0 && reg.IsEvicting)
            {
                regDrained = reg.DrainedTcs;
            }

            if (_totalActive > 0)
            {
                _totalActive--;
            }

            if (_totalActive == 0 && _disposed)
            {
                allDrained = _allDrainedTcs;
            }

            shouldReleaseSlot = !_disposed;
        }

        regDrained?.TrySetResult();
        allDrained?.TrySetResult();

        if (shouldReleaseSlot)
        {
            try
            {
                _slots.Release();
            }
            catch (ObjectDisposedException)
            {
                // Ignore race during shutdown.
            }
        }
        else
        {
            TryDisposeSyncPrimitivesIfIdle();
        }
    }

    private void TryDisposeSyncPrimitivesIfIdle()
    {
        bool disposeNow = false;
        lock (_lifecycleGate)
        {
            if (_disposed && _totalActive == 0 && !_primitivesDisposed)
            {
                _primitivesDisposed = true;
                disposeNow = true;
            }
        }

        if (disposeNow)
        {
            _slots.Dispose();
            _shutdownCts.Dispose();
        }
    }

    private static string VersionKey(SpiderVersionId versionId) =>
        $"{versionId.PackageId}@{versionId.Version}#{versionId.ContentHash}";

    private static string ResolveRunnerPath(string? configured)
    {
        if (!string.IsNullOrWhiteSpace(configured))
        {
            return Path.GetFullPath(configured);
        }

        return Path.Combine(AppContext.BaseDirectory, "runner", "maguire-js-runner.mjs");
    }

    private static void ValidateBundleDescriptor(JsBundleDescriptor bundle)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bundle.BundleId);
        ArgumentException.ThrowIfNullOrWhiteSpace(bundle.RootDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(bundle.EntryPath);
        ArgumentException.ThrowIfNullOrWhiteSpace(bundle.ExportName);

        if (bundle.Format is not ("commonjs" or "esm"))
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.Unsupported,
                $"Unsupported JS bundle format '{bundle.Format}' for bundle '{bundle.BundleId}'.");
        }

        string rootFull = Path.GetFullPath(bundle.RootDirectory);
        string entryFull = Path.GetFullPath(bundle.EntryPath);
        string rootPrefix = rootFull.EndsWith(Path.DirectorySeparatorChar)
            ? rootFull
            : rootFull + Path.DirectorySeparatorChar;
        if (!entryFull.StartsWith(rootPrefix, StringComparison.Ordinal))
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.BundleError,
                $"JS bundle entry '{bundle.EntryPath}' escapes root '{bundle.RootDirectory}'.");
        }

        if (!File.Exists(entryFull))
        {
            throw new JsSandboxException(
                JsSandboxErrorKind.BundleError,
                $"JS bundle entry '{entryFull}' does not exist.");
        }
    }

    private static bool ProbeNodeRuntime(
        string nodeExecutable,
        string runnerScriptPath,
        bool enablePermissionFlag,
        out string? versionText)
    {
        versionText = null;
        try
        {
            string? output = RunProbeProcess(nodeExecutable, ["--version"], closeStdinImmediately: true);
            if (string.IsNullOrWhiteSpace(output) || !TryParseNodeMajorVersion(output, out int major) || major < 24)
            {
                return false;
            }

            string canonicalRunner = NodeProcessWorker.ResolveCanonicalPath(runnerScriptPath);
            string canonicalRunnerDir = Path.GetDirectoryName(canonicalRunner)
                ?? throw new InvalidOperationException("Cannot resolve runner directory.");

            // Perform a real runner handshake (empty stdin -> EOF exit 0) confirming --permission and ESM parsing work.
            List<string> probeArgs = [];
            if (enablePermissionFlag)
            {
                probeArgs.Add("--permission");
                probeArgs.Add($"--allow-fs-read={canonicalRunnerDir}");
            }

            probeArgs.Add(canonicalRunner);
            if (RunProbeProcess(nodeExecutable, probeArgs, closeStdinImmediately: true) is null)
            {
                return false;
            }

            versionText = output;
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static bool TryParseNodeMajorVersion(string rawVersion, out int major)
    {
        major = 0;
        string trimmed = rawVersion.Trim();
        if (trimmed.StartsWith('v') || trimmed.StartsWith('V'))
        {
            trimmed = trimmed[1..];
        }

        int dotIndex = trimmed.IndexOf('.');
        string majorPart = dotIndex > 0 ? trimmed[..dotIndex] : trimmed;
        return int.TryParse(majorPart, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out major);
    }

    private static string? RunProbeProcess(string executable, IReadOnlyList<string> arguments, bool closeStdinImmediately)
    {
        ProcessStartInfo psi = new()
        {
            FileName = executable,
            UseShellExecute = false,
            RedirectStandardInput = closeStdinImmediately,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            CreateNoWindow = true,
        };
        psi.Environment.Clear();
        foreach (string arg in arguments)
        {
            psi.ArgumentList.Add(arg);
        }

        using Process? p = Process.Start(psi);
        if (p is null)
        {
            return null;
        }

        if (closeStdinImmediately)
        {
            try
            {
                p.StandardInput.Close();
            }
            catch
            {
            }
        }

        if (!p.WaitForExit(3000))
        {
            try
            {
                p.Kill(entireProcessTree: true);
                p.WaitForExit(1000);
            }
            catch
            {
            }

            return null;
        }

        string stdout = p.StandardOutput.ReadToEnd().Trim();
        return p.ExitCode == 0 ? stdout : null;
    }

    private sealed class VersionRegistration(IReadOnlyDictionary<string, JsBundleDescriptor> bundles)
    {
        public IReadOnlyDictionary<string, JsBundleDescriptor> Bundles { get; } = bundles;
        public bool IsEvicting { get; set; }
        public int ActiveCount { get; set; }
        public TaskCompletionSource? DrainedTcs { get; set; }
    }

    private sealed class NodeExecutionLease(
        NodeJsSandbox owner,
        VersionRegistration registration,
        JsBundleDescriptor descriptor,
        NodeProcessWorker worker,
        CancellationToken shutdownToken) : IDeferredReleaseJsLease
    {
        private readonly Lock _gate = new();
        private readonly CancellationTokenSource _leaseCts = new();
        private readonly TaskCompletionSource _evalFinished = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ExitConfirmation _exitConfirmation = new();
        private IResourcePermit? _attachedPermit;
        private bool _evalStarted;
        private bool _disposed;
        private int _released;

        public void AttachResourcePermit(IResourcePermit permit)
        {
            ArgumentNullException.ThrowIfNull(permit);
            IResourcePermit? previous = Interlocked.Exchange(ref _attachedPermit, permit);
            if (previous is not null && !ReferenceEquals(previous, permit))
            {
                previous.Dispose();
            }
        }

        public async ValueTask<JsExecutionResult> EvaluateAsync(
            Guid invocationId,
            JsonElement input,
            CancellationToken ct = default)
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_evalStarted)
                {
                    throw new InvalidOperationException("Each V1 JS execution lease may be evaluated only once.");
                }

                _evalStarted = true;
            }

            try
            {
                if (!owner.CanStartEvaluation(registration))
                {
                    throw new JsSandboxException(
                        JsSandboxErrorKind.Unavailable,
                        $"JS bundle '{descriptor.BundleId}' registration has been evicted.");
                }

                using CancellationTokenSource linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _leaseCts.Token, shutdownToken);
                return await worker.ExecuteSingleCallAsync(descriptor, invocationId, input, linked.Token, _exitConfirmation).ConfigureAwait(false);
            }
            finally
            {
                _evalFinished.TrySetResult();
            }
        }

        public async ValueTask DisposeAsync()
        {
            bool waitEval;
            lock (_gate)
            {
                if (_disposed)
                {
                    waitEval = _evalStarted;
                }
                else
                {
                    _disposed = true;
                    waitEval = _evalStarted;
                }
            }

            if (waitEval)
            {
                try
                {
                    await _leaseCts.CancelAsync().ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                }

                await _evalFinished.Task.ConfigureAwait(false);
            }

            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                _leaseCts.Dispose();
                IResourcePermit? attachedPermit = Interlocked.Exchange(ref _attachedPermit, null);
                if (!_exitConfirmation.Confirmed && _exitConfirmation.PendingReapProcess is Process stuck)
                {
                    // Defer returning BOTH the pool slot and any attached governor permit until the OS process terminates.
                    owner._diagnosticLog?.Invoke($"JS bundle '{descriptor.BundleId}' child process {stuck.Id} has not confirmed exit; deferring slot and quota permit release.");
                    _ = Task.Run(async () =>
                    {
                        bool exitConfirmed = false;
                        try
                        {
                            while (!exitConfirmed)
                            {
                                try
                                {
                                    if (stuck.HasExited)
                                    {
                                        exitConfirmed = true;
                                        break;
                                    }

                                    await stuck.WaitForExitAsync().ConfigureAwait(false);
                                    exitConfirmed = true;
                                }
                                catch (InvalidOperationException)
                                {
                                    // Process handle already terminated or unassociated.
                                    exitConfirmed = true;
                                }
                                catch (Exception ex)
                                {
                                    owner._diagnosticLog?.Invoke($"Waiting for stuck JS child process {stuck.Id} failed ({ex.GetType().Name}); retaining slot and quota permit until exit is confirmed.");
                                    await Task.Delay(500).ConfigureAwait(false);
                                }
                            }
                        }
                        finally
                        {
                            stuck.Dispose();
                            if (attachedPermit is not null)
                            {
                                try
                                {
                                    await attachedPermit.DisposeAsync().ConfigureAwait(false);
                                }
                                catch
                                {
                                    // Ignore permit release failures during background reap.
                                }
                            }

                            owner.ReleaseSlot(registration);
                        }
                    });
                }
                else
                {
                    if (attachedPermit is not null)
                    {
                        await attachedPermit.DisposeAsync().ConfigureAwait(false);
                    }

                    owner.ReleaseSlot(registration);
                }
            }
        }
    }
}
