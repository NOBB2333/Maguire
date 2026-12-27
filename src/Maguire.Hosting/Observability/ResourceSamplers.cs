using System.Diagnostics;
using Maguire.Abstractions.Observability;
using Maguire.Runtime.Observability;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Maguire.Hosting.Observability;

/// <summary>
/// Non-overlapping periodic sampler runner shared by <c>M01</c> and <c>M02</c> samplers.
/// Skips ticks while a previous probe is still running, never blocks heartbeats or lease renewals,
/// and marks samples stale after <c>2</c> consecutive missed/failed intervals.
/// </summary>
public sealed class NonOverlappingSamplerRunner : IDisposable
{
    private readonly TimeSpan _interval;
    private readonly Func<CancellationToken, ValueTask<bool>> _probeAsync;
    private readonly Action _onMarkedStale;
    private readonly ILogger? _logger;
    private readonly string _samplerName;
    private CancellationTokenSource? _cts;
    private Task? _loopTask;
    private int _probeRunning;
    private int _consecutiveMissedOrFailed;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="NonOverlappingSamplerRunner"/>.
    /// </summary>
    public NonOverlappingSamplerRunner(
        string samplerName,
        TimeSpan interval,
        Func<CancellationToken, ValueTask<bool>> probeAsync,
        Action onMarkedStale,
        ILogger? logger = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(samplerName);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);
        ArgumentNullException.ThrowIfNull(probeAsync);
        ArgumentNullException.ThrowIfNull(onMarkedStale);

        _samplerName = samplerName;
        _interval = interval;
        _probeAsync = probeAsync;
        _onMarkedStale = onMarkedStale;
        _logger = logger;
    }

    /// <summary>
    /// Gets the count of consecutive skipped (hung) or failed sampling intervals.
    /// </summary>
    public int ConsecutiveMissedIntervals => Volatile.Read(ref _consecutiveMissedOrFailed);

    /// <summary>
    /// Gets whether <c>2</c> or more consecutive intervals have been missed or failed.
    /// </summary>
    public bool IsStale => Volatile.Read(ref _consecutiveMissedOrFailed) >= 2;

    /// <summary>
    /// Starts the background periodic loop.
    /// </summary>
    public void Start()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (_loopTask is not null)
        {
            return;
        }

        _cts = new CancellationTokenSource();
        CancellationToken ct = _cts.Token;
        _loopTask = Task.Run(() => RunLoopAsync(ct), CancellationToken.None);
    }

    /// <summary>
    /// Triggers a single non-overlapping tick immediately (used by hosted startup and deterministic tests).
    /// Returns <see langword="false"/> if a previous probe is still executing or the probe failed.
    /// </summary>
    public Task<bool> TriggerTickAsync(CancellationToken ct = default)
    {
        if (Interlocked.CompareExchange(ref _probeRunning, 1, 0) != 0)
        {
            int missed = Interlocked.Increment(ref _consecutiveMissedOrFailed);
            if (missed >= 2)
            {
                _onMarkedStale();
            }

            return Task.FromResult(false);
        }

        _ = Task.Run(() => ExecuteProbeCoreAsync(ct), CancellationToken.None);
        return Task.FromResult(true);
    }

    /// <summary>
    /// Executes one synchronous-awaitable non-overlapping probe directly (useful when caller awaits completion).
    /// </summary>
    public async ValueTask<bool> ExecuteSingleProbeAsync(CancellationToken ct = default)
    {
        if (Interlocked.CompareExchange(ref _probeRunning, 1, 0) != 0)
        {
            int missed = Interlocked.Increment(ref _consecutiveMissedOrFailed);
            if (missed >= 2)
            {
                _onMarkedStale();
            }

            return false;
        }

        return await ExecuteProbeCoreAsync(ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Stops the background loop without blocking indefinitely on a hung external probe.
    /// </summary>
    public async Task StopAsync(TimeSpan graceTimeout)
    {
        CancellationTokenSource? cts = _cts;
        if (cts is not null)
        {
            try
            {
                await cts.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
            }
        }

        Task? loop = _loopTask;
        if (loop is not null)
        {
            try
            {
                await loop.WaitAsync(graceTimeout).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    private async Task RunLoopAsync(CancellationToken ct)
    {
        // Initial sample immediately on startup so telemetry has baseline metrics right away.
        await TriggerTickAsync(ct).ConfigureAwait(false);

        using PeriodicTimer timer = new(_interval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
            {
                await TriggerTickAsync(ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
        }
    }

    private async Task<bool> ExecuteProbeCoreAsync(CancellationToken ct)
    {
        try
        {
            bool succeeded = await _probeAsync(ct).ConfigureAwait(false);
            if (succeeded)
            {
                Volatile.Write(ref _consecutiveMissedOrFailed, 0);
                return true;
            }

            int missed = Interlocked.Increment(ref _consecutiveMissedOrFailed);
            if (missed >= 2)
            {
                _onMarkedStale();
            }

            return false;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception ex)
        {
            int missed = Interlocked.Increment(ref _consecutiveMissedOrFailed);
            if (missed >= 2)
            {
                _onMarkedStale();
            }

            _logger?.LogWarning("Sampler {SamplerName} probe failed: {Error}", _samplerName, LogRedactor.SanitizeException(ex, 256));
            return false;
        }
        finally
        {
            Volatile.Write(ref _probeRunning, 0);
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _cts?.Cancel();
            _cts?.Dispose();
        }
    }
}

/// <summary>
/// Non-overlapping <c>M01</c> .NET <see cref="Process"/> &amp; GC diagnostic sampler.
/// Reports <see cref="ProcessResourceSample.ProcessCpuPercent"/> as <see langword="null"/> on the first sample
/// and NEVER calls <see cref="GC.Collect()"/>.
/// </summary>
public sealed class ProcessResourceSampler : IProcessResourceMetricsSource, IHostedService, IDisposable
{
    private readonly NonOverlappingSamplerRunner _runner;
    private readonly Func<CancellationToken, ValueTask<(long WorkingSetBytes, TimeSpan CpuTime, long HeapBytes, long TotalAllocatedBytes, int Gen0, int Gen1, int Gen2)>> _probe;
    private readonly Func<(long? CgroupMemoryBytes, long? CgroupMemoryLimitBytes, long? ChildProcessTreeRssBytes)> _containerMemoryProbe;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _sampleLock = new();
    private ProcessResourceSample? _latest;
    private bool _hasBaseline;
    private TimeSpan _lastCpuTime;
    private long _lastMonotonicTicks;
    private int _lastGen0;
    private int _lastGen1;
    private int _lastGen2;

    /// <summary>
    /// Initializes a new <see cref="ProcessResourceSampler"/>.
    /// </summary>
    public ProcessResourceSampler(
        TimeSpan? interval = null,
        TimeProvider? timeProvider = null,
        ILogger<ProcessResourceSampler>? logger = null,
        Func<CancellationToken, ValueTask<(long WorkingSetBytes, TimeSpan CpuTime, long HeapBytes, long TotalAllocatedBytes, int Gen0, int Gen1, int Gen2)>>? customProbe = null,
        Func<(long? CgroupMemoryBytes, long? CgroupMemoryLimitBytes, long? ChildProcessTreeRssBytes)>? customContainerMemoryProbe = null)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _probe = customProbe ?? DefaultProbeAsync;
        _containerMemoryProbe = customContainerMemoryProbe ?? SampleContainerAndChildMemorySafe;
        _runner = new NonOverlappingSamplerRunner(
            "process-m01",
            interval ?? TimeSpan.FromSeconds(30),
            SampleOnceCoreAsync,
            MarkStale,
            logger);
    }

    /// <inheritdoc />
    public ProcessResourceSample? GetLatestSample() => Volatile.Read(ref _latest);

    /// <summary>
    /// Executes a single non-overlapping sample tick directly (useful for deterministic tests).
    /// </summary>
    public ValueTask<bool> SampleOnceAsync(CancellationToken ct = default) => _runner.ExecuteSingleProbeAsync(ct);

    /// <summary>
    /// Attempts to trigger a background non-overlapping tick (returns <see langword="false"/> if prior probe is hung).
    /// </summary>
    public Task<bool> TriggerTickAsync(CancellationToken ct = default) => _runner.TriggerTickAsync(ct);

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _runner.Start();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken) =>
        _runner.StopAsync(TimeSpan.FromSeconds(2));

    private async ValueTask<bool> SampleOnceCoreAsync(CancellationToken ct)
    {
        (long workingSet, TimeSpan cpuTime, long heapBytes, long totalAllocated, int gen0, int gen1, int gen2) =
            await _probe(ct).ConfigureAwait(false);
        (long? cgroupMemBytes, long? cgroupLimitBytes, long? childTreeRssBytes) = _containerMemoryProbe();

        long nowTicks = Stopwatch.GetTimestamp();
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        int processors = Math.Max(1, Environment.ProcessorCount);

        using (_sampleLock.EnterScope())
        {
            double? cpuPct = null;
            long? g0Delta = null;
            long? g1Delta = null;
            long? g2Delta = null;

            if (_hasBaseline)
            {
                double elapsedSec = (double)Math.Max(1L, nowTicks - _lastMonotonicTicks) / Stopwatch.Frequency;
                double cpuDeltaSec = (cpuTime - _lastCpuTime).TotalSeconds;
                if (elapsedSec > 0.0 && cpuDeltaSec >= 0.0)
                {
                    cpuPct = Math.Clamp((cpuDeltaSec / (elapsedSec * processors)) * 100.0, 0.0, 100.0);
                }

                g0Delta = Math.Max(0, gen0 - _lastGen0);
                g1Delta = Math.Max(0, gen1 - _lastGen1);
                g2Delta = Math.Max(0, gen2 - _lastGen2);
            }

            _hasBaseline = true;
            _lastCpuTime = cpuTime;
            _lastMonotonicTicks = nowTicks;
            _lastGen0 = gen0;
            _lastGen1 = gen1;
            _lastGen2 = gen2;

            Volatile.Write(ref _latest, new ProcessResourceSample(
                nowUtc,
                workingSet,
                cpuPct,
                processors,
                heapBytes,
                totalAllocated,
                g0Delta,
                g1Delta,
                g2Delta,
                IsStale: false,
                CgroupMemoryBytes: cgroupMemBytes,
                CgroupMemoryLimitBytes: cgroupLimitBytes,
                ChildProcessTreeRssBytes: childTreeRssBytes));
        }

        return true;
    }

    private void MarkStale()
    {
        using (_sampleLock.EnterScope())
        {
            if (_latest is not null && !_latest.IsStale)
            {
                Volatile.Write(ref _latest, _latest with { IsStale = true });
            }
        }
    }

    private static ValueTask<(long WorkingSetBytes, TimeSpan CpuTime, long HeapBytes, long TotalAllocatedBytes, int Gen0, int Gen1, int Gen2)> DefaultProbeAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        using Process current = Process.GetCurrentProcess();
        long workingSet = current.WorkingSet64;
        TimeSpan cpuTime = current.TotalProcessorTime;
        GCMemoryInfo gcInfo = GC.GetGCMemoryInfo();
        long heapBytes = gcInfo.HeapSizeBytes;
        long totalAllocated = GC.GetTotalAllocatedBytes(precise: false);
        return ValueTask.FromResult((
            workingSet,
            cpuTime,
            heapBytes,
            totalAllocated,
            GC.CollectionCount(0),
            GC.CollectionCount(1),
            GC.CollectionCount(2)));
    }

    internal static (long? CgroupMemoryBytes, long? CgroupMemoryLimitBytes, long? ChildProcessTreeRssBytes) SampleContainerAndChildMemorySafe()
    {
        long? cgroupBytes = null;
        long? cgroupLimit = null;
        long? childRssBytes = null;

        if (OperatingSystem.IsLinux())
        {
            (cgroupBytes, cgroupLimit) = TryReadLinuxCgroupMemory("/sys/fs/cgroup");
            childRssBytes = TrySampleLinuxChildProcessTreeRss("/proc", Environment.ProcessId, Environment.SystemPageSize);
        }

        return (cgroupBytes, cgroupLimit, childRssBytes);
    }

    internal static (long? CurrentBytes, long? LimitBytes) TryReadLinuxCgroupMemory(string cgroupRoot)
    {
        const long UnboundedCgroupLimitThreshold = 1L << 60;
        try
        {
            string v2CurrentPath = Path.Combine(cgroupRoot, "memory.current");
            string v2MaxPath = Path.Combine(cgroupRoot, "memory.max");
            if (File.Exists(v2CurrentPath))
            {
                long? current = TryReadInt64File(v2CurrentPath);
                long? limit = File.Exists(v2MaxPath) ? TryReadInt64File(v2MaxPath) : null;
                if (limit is >= UnboundedCgroupLimitThreshold)
                {
                    limit = null;
                }

                return (current, limit);
            }

            string v1UsagePath = Path.Combine(cgroupRoot, "memory", "memory.usage_in_bytes");
            string v1LimitPath = Path.Combine(cgroupRoot, "memory", "memory.limit_in_bytes");
            if (File.Exists(v1UsagePath))
            {
                long? current = TryReadInt64File(v1UsagePath);
                long? limit = File.Exists(v1LimitPath) ? TryReadInt64File(v1LimitPath) : null;
                if (limit is >= UnboundedCgroupLimitThreshold)
                {
                    limit = null;
                }

                return (current, limit);
            }
        }
        catch
        {
            // Best-effort cgroup sampling never fails the process sampler.
        }

        return (null, null);
    }

    internal static long? TrySampleLinuxChildProcessTreeRss(string procRoot, int rootPid, int pageSize)
    {
        try
        {
            if (!Directory.Exists(procRoot) || rootPid <= 0 || pageSize <= 0)
            {
                return null;
            }

            Dictionary<int, List<int>> childrenByParent = new();
            Dictionary<int, long> rssBytesByPid = new();

            foreach (string entry in Directory.EnumerateDirectories(procRoot))
            {
                ReadOnlySpan<char> dirName = Path.GetFileName(entry.AsSpan());
                if (!int.TryParse(dirName, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int pid) || pid <= 0)
                {
                    continue;
                }

                string statPath = Path.Combine(entry, "stat");
                string statText;
                try
                {
                    statText = File.ReadAllText(statPath);
                }
                catch
                {
                    continue;
                }

                // /proc/<pid>/stat format: "<pid> (<comm>) <state> <ppid> ... <rss is field 24>"
                int closeParen = statText.LastIndexOf(')');
                if (closeParen < 0 || closeParen + 2 >= statText.Length)
                {
                    continue;
                }

                string[] fields = statText[(closeParen + 2)..].Split(' ', StringSplitOptions.RemoveEmptyEntries);
                // After ')': [0]=state, [1]=ppid, ..., [21]=rss (in pages)
                if (fields.Length <= 21)
                {
                    continue;
                }

                if (!int.TryParse(fields[1], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out int ppid))
                {
                    continue;
                }

                if (!long.TryParse(fields[21], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out long rssPages) || rssPages < 0)
                {
                    continue;
                }

                if (!childrenByParent.TryGetValue(ppid, out List<int>? list))
                {
                    list = [];
                    childrenByParent[ppid] = list;
                }

                list.Add(pid);
                rssBytesByPid[pid] = rssPages * pageSize;
            }

            long totalChildRss = 0;
            Queue<int> queue = new();
            HashSet<int> visited = [rootPid];
            if (childrenByParent.TryGetValue(rootPid, out List<int>? directChildren))
            {
                foreach (int child in directChildren)
                {
                    if (visited.Add(child))
                    {
                        queue.Enqueue(child);
                    }
                }
            }

            while (queue.Count > 0)
            {
                int cur = queue.Dequeue();
                if (rssBytesByPid.TryGetValue(cur, out long rss))
                {
                    totalChildRss += rss;
                }

                if (childrenByParent.TryGetValue(cur, out List<int>? nextChildren))
                {
                    foreach (int child in nextChildren)
                    {
                        if (visited.Add(child))
                        {
                            queue.Enqueue(child);
                        }
                    }
                }
            }

            return totalChildRss;
        }
        catch
        {
            return null;
        }
    }

    private static long? TryReadInt64File(string path)
    {
        try
        {
            string raw = File.ReadAllText(path).Trim();
            if (string.Equals(raw, "max", StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }

            return long.TryParse(raw, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out long val) && val >= 0
                ? val
                : null;
        }
        catch
        {
            return null;
        }
    }

    /// <inheritdoc />
    public void Dispose() => _runner.Dispose();
}

/// <summary>
/// Non-overlapping <c>M01</c> .NET <see cref="DriveInfo"/> sampler monitoring ONLY a single configured
/// local staging volume root (never enumerating all drives or traversing network shares).
/// </summary>
public sealed class LocalVolumeSampler : ILocalVolumeMetricsSource, IHostedService, IDisposable
{
    private readonly string _volumeRoot;
    private readonly NonOverlappingSamplerRunner _runner;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _sampleLock = new();
    private LocalVolumeSample? _latest;

    /// <summary>
    /// Initializes a new <see cref="LocalVolumeSampler"/> for <paramref name="configuredPath"/>.
    /// </summary>
    public LocalVolumeSampler(
        string configuredPath,
        TimeSpan? interval = null,
        TimeProvider? timeProvider = null,
        ILogger<LocalVolumeSampler>? logger = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(configuredPath);
        string full = Path.GetFullPath(configuredPath);
        _volumeRoot = Path.GetPathRoot(full) ?? full;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _runner = new NonOverlappingSamplerRunner(
            "volume-m01",
            interval ?? TimeSpan.FromSeconds(60),
            SampleOnceCoreAsync,
            MarkStale,
            logger);
    }

    /// <inheritdoc />
    public LocalVolumeSample? GetLatestSample() => Volatile.Read(ref _latest);

    /// <summary>
    /// Executes one non-overlapping volume sample directly.
    /// </summary>
    public ValueTask<bool> SampleOnceAsync(CancellationToken ct = default) => _runner.ExecuteSingleProbeAsync(ct);

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _runner.Start();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task StopAsync(CancellationToken cancellationToken) =>
        _runner.StopAsync(TimeSpan.FromSeconds(2));

    private ValueTask<bool> SampleOnceCoreAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        try
        {
            DriveInfo info = new(_volumeRoot);
            if (!info.IsReady)
            {
                using (_sampleLock.EnterScope())
                {
                    Volatile.Write(ref _latest, new LocalVolumeSample(
                        nowUtc,
                        _volumeRoot,
                        AvailableFreeBytes: null,
                        TotalSizeBytes: null,
                        IsStale: true,
                        SanitizedError: "Volume is not ready."));
                }

                return ValueTask.FromResult(false);
            }

            using (_sampleLock.EnterScope())
            {
                Volatile.Write(ref _latest, new LocalVolumeSample(
                    nowUtc,
                    _volumeRoot,
                    info.AvailableFreeSpace,
                    info.TotalSize,
                    IsStale: false,
                    SanitizedError: null));
            }

            return ValueTask.FromResult(true);
        }
        catch (Exception ex)
        {
            string err = LogRedactor.SanitizeException(ex, 256);
            using (_sampleLock.EnterScope())
            {
                LocalVolumeSample? prev = _latest;
                Volatile.Write(ref _latest, new LocalVolumeSample(
                    prev?.SampledAtUtc ?? nowUtc,
                    _volumeRoot,
                    prev?.AvailableFreeBytes,
                    prev?.TotalSizeBytes,
                    IsStale: true,
                    SanitizedError: err));
            }

            return ValueTask.FromResult(false);
        }
    }

    private void MarkStale()
    {
        using (_sampleLock.EnterScope())
        {
            if (_latest is not null && !_latest.IsStale)
            {
                Volatile.Write(ref _latest, _latest with { IsStale = true });
            }
        }
    }

    /// <inheritdoc />
    public void Dispose() => _runner.Dispose();
}
