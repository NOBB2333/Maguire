using System.Collections.Concurrent;
using System.Text.Json.Serialization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;

namespace Maguire.Abstractions.Observability;

/// <summary>
/// Sanitized snapshot metadata for an active isolated browser session (<c>F03</c>).
/// Never contains site cookies, headers, <c>isolationKey</c>, or session credentials.
/// </summary>
public sealed record ActiveBrowserSessionInfo(
    string SessionHandleId,
    WorkerId WorkerId,
    long WorkerIncarnation,
    TenantId? TenantId,
    RunId? RunId,
    SpiderId? SpiderId,
    DateTimeOffset StartedAtUtc);

/// <summary>
/// Point-in-time snapshot emitted by <see cref="IBrowserSessionTracker"/> (<c>F03</c>).
/// Tracks established browser sessions separately from <see cref="ResourceStageKind.Browser"/> stage slots.
/// </summary>
public sealed record BrowserSessionTrackerSnapshot(
    int ActiveSessionCount,
    IReadOnlyList<ActiveBrowserSessionInfo> Sessions,
    long TotalCreatedCount,
    long TotalCreateFailures,
    long TotalCloseFailures,
    string? LastSanitizedCloseError,
    DateTimeOffset? LastCloseErrorAtUtc);

/// <summary>
/// Tracks live isolated headless browser sessions independently of governor stage slots (<c>F03</c>).
/// Implementations must register sessions strictly AFTER session creation succeeds and remove them idempotently.
/// </summary>
public interface IBrowserSessionTracker
{
    /// <summary>
    /// Registers an established browser session and returns an idempotent <see cref="IDisposable"/> handle
    /// that removes the session exactly once when disposed.
    /// </summary>
    IDisposable RegisterActiveSession(
        WorkerIdentity worker,
        TenantId? tenantId,
        RunId? runId,
        SpiderId? spiderId,
        DateTimeOffset startedAtUtc);

    /// <summary>
    /// Records a browser session creation failure without modifying the active session count.
    /// </summary>
    void RecordCreateFailure();

    /// <summary>
    /// Records a sanitized diagnostic message for a browser session close/dispose failure.
    /// </summary>
    void RecordCloseFailure(string sanitizedReason);

    /// <summary>
    /// Returns a read-only point-in-time snapshot of active browser sessions and counters.
    /// </summary>
    BrowserSessionTrackerSnapshot GetSnapshot();
}

/// <summary>
/// Thread-safe default <see cref="IBrowserSessionTracker"/> guaranteeing non-negative active counts
/// and idempotent unregister handles (<c>F03</c>).
/// </summary>
public sealed class BrowserSessionRegistry : IBrowserSessionTracker
{
    private readonly ConcurrentDictionary<string, ActiveBrowserSessionInfo> _sessions = new(StringComparer.Ordinal);
    private int _activeCount;
    private long _totalCreatedCount;
    private long _totalCreateFailures;
    private long _totalCloseFailures;
    private string? _lastSanitizedCloseError;
    private long _lastCloseErrorTicks;

    /// <inheritdoc />
    public IDisposable RegisterActiveSession(
        WorkerIdentity worker,
        TenantId? tenantId,
        RunId? runId,
        SpiderId? spiderId,
        DateTimeOffset startedAtUtc)
    {
        string handleId = Guid.NewGuid().ToString("N");
        ActiveBrowserSessionInfo info = new(
            handleId,
            worker.WorkerId,
            worker.Incarnation,
            tenantId,
            runId,
            spiderId,
            startedAtUtc.ToUniversalTime());

        _sessions[handleId] = info;
        Interlocked.Increment(ref _activeCount);
        Interlocked.Increment(ref _totalCreatedCount);
        return new SessionRegistrationHandle(this, handleId);
    }

    /// <inheritdoc />
    public void RecordCreateFailure() =>
        Interlocked.Increment(ref _totalCreateFailures);

    /// <inheritdoc />
    public void RecordCloseFailure(string sanitizedReason)
    {
        Interlocked.Increment(ref _totalCloseFailures);
        Volatile.Write(ref _lastSanitizedCloseError, string.IsNullOrWhiteSpace(sanitizedReason) ? "Session dispose failed." : sanitizedReason);
        Volatile.Write(ref _lastCloseErrorTicks, DateTimeOffset.UtcNow.UtcTicks);
    }

    /// <inheritdoc />
    public BrowserSessionTrackerSnapshot GetSnapshot()
    {
        ActiveBrowserSessionInfo[] sessions = _sessions.Values.ToArray();
        int count = Math.Max(0, Volatile.Read(ref _activeCount));
        long errTicks = Volatile.Read(ref _lastCloseErrorTicks);
        DateTimeOffset? errAt = errTicks > 0 ? new DateTimeOffset(errTicks, TimeSpan.Zero) : null;
        return new BrowserSessionTrackerSnapshot(
            count,
            sessions,
            Interlocked.Read(ref _totalCreatedCount),
            Interlocked.Read(ref _totalCreateFailures),
            Interlocked.Read(ref _totalCloseFailures),
            Volatile.Read(ref _lastSanitizedCloseError),
            errAt);
    }

    private void Unregister(string handleId)
    {
        if (_sessions.TryRemove(handleId, out _))
        {
            while (true)
            {
                int current = Volatile.Read(ref _activeCount);
                if (current <= 0)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _activeCount, current - 1, current) == current)
                {
                    return;
                }
            }
        }
    }

    private sealed class SessionRegistrationHandle(BrowserSessionRegistry owner, string handleId) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                owner.Unregister(handleId);
            }
        }
    }
}

/// <summary>
/// Tracks active file download transfers across <c>AssetEngine</c> and <c>MeteredMultipartDownloaderTransport</c> (<c>F04</c>).
/// Nested calls on the same async flow share a single logical download count.
/// </summary>
public interface IActiveDownloadTracker
{
    /// <summary>
    /// Begins tracking an active file download transfer and returns an idempotent <see cref="IDisposable"/> handle.
    /// </summary>
    IDisposable BeginDownload(TenantId? tenantId, RunId? runId, SpiderId? spiderId);

    /// <summary>
    /// Gets the current total number of active file downloads.
    /// </summary>
    int ActiveDownloadCount { get; }

    /// <summary>
    /// Gets active download counts grouped by Run ID (when known).
    /// </summary>
    IReadOnlyDictionary<long, int> GetActiveCountsByRun();
}

/// <summary>
/// Thread-safe default <see cref="IActiveDownloadTracker"/> with async-flow nesting protection (<c>F04</c>).
/// </summary>
public sealed class ActiveDownloadRegistry : IActiveDownloadTracker
{
    private static readonly AsyncLocal<int> AmbientDepth = new();
    private readonly ConcurrentDictionary<string, long?> _active = new(StringComparer.Ordinal);
    private int _activeCount;

    /// <inheritdoc />
    public int ActiveDownloadCount => Math.Max(0, Volatile.Read(ref _activeCount));

    /// <inheritdoc />
    public IDisposable BeginDownload(TenantId? tenantId, RunId? runId, SpiderId? spiderId)
    {
        int priorDepth = AmbientDepth.Value;
        AmbientDepth.Value = priorDepth + 1;
        if (priorDepth > 0)
        {
            return new NestedDownloadHandle();
        }

        string id = Guid.NewGuid().ToString("N");
        _active[id] = runId?.Value;
        Interlocked.Increment(ref _activeCount);
        return new RootDownloadHandle(this, id);
    }

    /// <inheritdoc />
    public IReadOnlyDictionary<long, int> GetActiveCountsByRun()
    {
        Dictionary<long, int> counts = new();
        foreach (long? runId in _active.Values)
        {
            if (runId.HasValue)
            {
                counts[runId.Value] = counts.TryGetValue(runId.Value, out int cur) ? cur + 1 : 1;
            }
        }

        return counts;
    }

    private void EndDownload(string id)
    {
        if (_active.TryRemove(id, out _))
        {
            while (true)
            {
                int current = Volatile.Read(ref _activeCount);
                if (current <= 0)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _activeCount, current - 1, current) == current)
                {
                    return;
                }
            }
        }
    }

    private sealed class NestedDownloadHandle : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                AmbientDepth.Value = Math.Max(0, AmbientDepth.Value - 1);
            }
        }
    }

    private sealed class RootDownloadHandle(ActiveDownloadRegistry owner, string id) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                AmbientDepth.Value = Math.Max(0, AmbientDepth.Value - 1);
                owner.EndDownload(id);
            }
        }
    }
}

/// <summary>
/// Known deterministic wait condition recorded when a caller actually blocks inside resource admission (<c>F03</c>).
/// Never inferred from CPU utilization.
/// </summary>
[JsonConverter(typeof(JsonStringEnumConverter<KnownWaitCondition>))]
public enum KnownWaitCondition
{
    /// <summary>No waiting condition observed.</summary>
    None = 0,

    /// <summary>Waiting for concurrency quota permits.</summary>
    QuotaConcurrency = 1,

    /// <summary>Waiting for rate-limiter token refill.</summary>
    QuotaRate = 2,

    /// <summary>Waiting for a local execution stage slot.</summary>
    StageSlot = 3,

    /// <summary>Waiting for worker or scope buffered byte budget.</summary>
    BufferedBytes = 4,

    /// <summary>Blocked because the distributed quota authority is unavailable or worker is fenced.</summary>
    GrantUnavailable = 5,
}

/// <summary>
/// Read-only waiter statistics separating current waiters, cumulative wait entries, and cumulative wait duration (<c>F03</c>).
/// </summary>
public sealed record WaiterMetricsSnapshot(
    long CurrentWaiting,
    long TotalWaitCount,
    double CumulativeWaitMs,
    KnownWaitCondition LastWaitCondition);

/// <summary>
/// Read-only snapshot for a single local execution stage limiter (<c>F03</c>).
/// </summary>
public sealed record StageResourceSnapshot(
    ResourceStageKind Stage,
    int? Limit,
    int InUse,
    int? Available,
    WaiterMetricsSnapshot Waiters);

/// <summary>
/// Read-only snapshot for a single quota scope preserving unclamped target vs draining granted/in-use values (<c>F03</c>).
/// </summary>
public sealed record ResourceScopeSnapshotEntry(
    ResourceScopeKind ScopeKind,
    string ScopeId,
    long PolicyRevision,
    int? MaxConcurrency,
    int? GrantedConcurrency,
    int? InUseConcurrency,
    int? FrozenConcurrency,
    int? AvailableConcurrency,
    double? MaxRequestsPerSecond,
    double? AvailableRateTokens,
    long? MaxBufferedBytes,
    long? CurrentBufferedBytes,
    string EnforcementState,
    KnownWaitCondition PrimaryWaitCondition,
    WaiterMetricsSnapshot? Waiters);

/// <summary>
/// Read-only point-in-time governor, stage, waiter, and browser session snapshot (<c>F03</c>).
/// <see cref="TotalHttpInUse"/> counts each acquired HTTP request permit once and never sums across quota scopes.
/// </summary>
public sealed record ResourceGovernorSnapshot(
    DateTimeOffset AsOfUtc,
    string Coverage,
    WorkerId? WorkerId,
    long? WorkerIncarnation,
    long? MaxBufferedBytesPerWorker,
    long CurrentWorkerBufferedBytes,
    int CachedUnusedCredits,
    long? TotalHttpInUse,
    long? TotalHttpWaiters,
    IReadOnlyList<ResourceScopeSnapshotEntry> Scopes,
    IReadOnlyList<StageResourceSnapshot> Stages,
    BrowserSessionTrackerSnapshot? BrowserSessions,
    WaiterMetricsSnapshot? HttpWaiters,
    WaiterMetricsSnapshot? ByteWaiters);

/// <summary>
/// Optional read-only snapshot surface implemented by <see cref="IResourceGovernor"/> implementations (<c>F03</c>).
/// Reading snapshots must never acquire permits or consume rate tokens.
/// </summary>
public interface IResourceGovernorSnapshotProvider
{
    /// <summary>
    /// Captures a read-only point-in-time snapshot of policies, occupancy, stage slots, waiters, and browser sessions.
    /// </summary>
    ValueTask<ResourceGovernorSnapshot> GetSnapshotAsync(CancellationToken ct = default);
}

/// <summary>
/// Per-worker plugin version load/unload diagnostic status reported via <c>F04</c>.
/// </summary>
public sealed record WorkerPluginStatusRecord(
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<string> SpiderIds,
    PluginLifecycleState State,
    string? SanitizedError,
    DateTimeOffset ConfirmedAtUtc);

/// <summary>
/// Live per-(Run, Tenant, Spider, Version, Stage) activity counts reported by a Worker incarnation (<c>F04</c>).
/// </summary>
public sealed record WorkerRunActivityItem(
    long RunId,
    string TenantId,
    string SpiderId,
    string SpiderVersion,
    string Stage,
    int LeasedPending,
    int Executing,
    int ActiveBrowserSessions,
    int ActiveDownloads,
    DateTimeOffset LastActivityAtUtc);

/// <summary>
/// Non-overlapping .NET <c>Process</c>, cgroup memory, child process tree RSS, and optional GC delta sample (<c>M01</c>).
/// <see cref="ProcessCpuPercent"/> is <see langword="null"/> on the first sample.
/// </summary>
public sealed record ProcessResourceSample(
    DateTimeOffset SampledAtUtc,
    long WorkingSetBytes,
    double? ProcessCpuPercent,
    int ProcessorCount,
    long? GcHeapSizeBytes,
    long? GcTotalAllocatedBytes,
    long? GcGen0Delta,
    long? GcGen1Delta,
    long? GcGen2Delta,
    bool IsStale,
    long? CgroupMemoryBytes = null,
    long? CgroupMemoryLimitBytes = null,
    long? ChildProcessTreeRssBytes = null);

/// <summary>
/// Optional configured local staging volume disk capacity sample (<c>M01</c>).
/// </summary>
public sealed record LocalVolumeSample(
    DateTimeOffset SampledAtUtc,
    string VolumeRoot,
    long? AvailableFreeBytes,
    long? TotalSizeBytes,
    bool IsStale,
    string? SanitizedError = null);

/// <summary>
/// Optional default-off host CPU &amp; physical memory sample (<c>M02</c>).
/// </summary>
public sealed record HostHardwareSample(
    DateTimeOffset SampledAtUtc,
    double? CpuLoadPercent,
    long? TotalPhysicalMemoryBytes,
    long? AvailablePhysicalMemoryBytes,
    bool IsStale,
    string? SanitizedError = null);

/// <summary>
/// Fenced telemetry snapshot persisted in <c>cluster.worker.activity_json</c> (<c>F04</c>, <c>M01</c>, <c>M02</c>).
/// </summary>
public sealed record WorkerTelemetryReport(
    WorkerId WorkerId,
    long Incarnation,
    long TelemetrySequence,
    DateTimeOffset ReportedAtUtc,
    IReadOnlyList<WorkerRunActivityItem> Activities,
    IReadOnlyList<WorkerPluginStatusRecord> Plugins,
    int ActiveBrowserSessions,
    int ActiveDownloads,
    ProcessResourceSample? ProcessSample = null,
    LocalVolumeSample? VolumeSample = null,
    HostHardwareSample? HardwareSample = null,
    int? HttpInUse = null,
    int? BrowserSlotsInUse = null,
    int? BrowserActiveSessions = null,
    int? BrowserProcessCount = null,
    long? BrowserCrashRestartCount = null,
    int? DownloadsInUse = null,
    long? CurrentWorkerBufferedBytes = null,
    long? MaxBufferedBytesPerWorker = null,
    WaiterMetricsSnapshot? HttpWaiters = null,
    WaiterMetricsSnapshot? ByteWaiters = null,
    KnownWaitCondition? PrimaryWaitCondition = null,
    long? CgroupMemoryBytes = null,
    long? CgroupMemoryLimitBytes = null,
    long? ChildProcessTreeRssBytes = null,
    IReadOnlyList<StageResourceSnapshot>? StageSnapshots = null,
    string? HostRole = null,
    int? WorkerConcurrency = null);

/// <summary>
/// Read-only source exposing live headless browser process count and crash/restart counters.
/// </summary>
public interface IBrowserRuntimeMetricsSource
{
    /// <summary>Gets the number of active connected headless browser processes managed by this worker.</summary>
    int BrowserProcessCount { get; }

    /// <summary>Gets the cumulative count of headless browser crashes that triggered a relaunch.</summary>
    long BrowserCrashRestartCount { get; }
}

/// <summary>
/// Read-only source exposing the latest <see cref="ProcessResourceSample"/> (<c>M01</c>).
/// </summary>
public interface IProcessResourceMetricsSource
{
    /// <summary>Gets the latest process sample, or <see langword="null"/> before the first sample completes.</summary>
    ProcessResourceSample? GetLatestSample();
}

/// <summary>
/// Read-only source exposing the latest <see cref="LocalVolumeSample"/> (<c>M01</c>).
/// </summary>
public interface ILocalVolumeMetricsSource
{
    /// <summary>Gets the latest local volume sample, or <see langword="null"/> if not enabled or not yet collected.</summary>
    LocalVolumeSample? GetLatestSample();
}

/// <summary>
/// Read-only source exposing the latest <see cref="HostHardwareSample"/> (<c>M02</c>).
/// </summary>
public interface IHostHardwareMetricsSource
{
    /// <summary>Gets the latest hardware sample, or <see langword="null"/> if disabled or not yet collected.</summary>
    HostHardwareSample? GetLatestSample();
}
