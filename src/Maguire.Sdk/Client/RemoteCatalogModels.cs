namespace Maguire.Sdk.Client;

/// <summary>
/// Lightweight per-Run task summary counts returned inside <c>GET /v1/runs</c> (<c>F01</c>).
/// </summary>
public sealed record RemoteRunCatalogTaskCounts(
    long SucceededCount,
    long DeadCount,
    long ActiveTaskCount,
    long TotalMaterializedTaskCount,
    DateTimeOffset CountsSampledAtUtc);

/// <summary>
/// Single catalog entry inside <see cref="RemoteRunsCatalogPage"/> (<c>F01</c>).
/// </summary>
public sealed record RemoteRunCatalogEntry(
    RemoteRunRecord Run,
    RemoteRunCatalogTaskCounts TaskCounts);

/// <summary>
/// Cursor-paginated global Run catalog response returned by <c>GET /v1/runs</c> (<c>F01</c>).
/// </summary>
public sealed record RemoteRunsCatalogPage(
    IReadOnlyList<RemoteRunCatalogEntry> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc,
    string Coverage);

/// <summary>
/// Per-Spider rollup returned inside <see cref="RemoteRunsSummary"/> (<c>F01</c>).
/// </summary>
public sealed record RemoteSpiderRunSummary(
    string SpiderId,
    long TotalRunCount,
    long ActiveRunCount,
    long PausedRunCount,
    DateTimeOffset? LastStartedAtUtc,
    DateTimeOffset? LastSucceededTerminalAtUtc,
    string? LatestState,
    string? LatestRunId);

/// <summary>
/// Range-wide Run summary returned by <c>GET /v1/runs/summary</c> (<c>F01</c>).
/// </summary>
public sealed record RemoteRunsSummary(
    IReadOnlyDictionary<string, long> StateCounts,
    long TotalRunCount,
    long ActiveRunCount,
    long ActiveSpiderCount,
    long PausedOnlySpiderCount,
    IReadOnlyList<RemoteSpiderRunSummary> Spiders,
    DateTimeOffset AsOfUtc,
    string Coverage);

/// <summary>
/// Single failure entry returned by <c>GET /v1/failures</c> (<c>F01</c>).
/// </summary>
public sealed record RemoteFailureCatalogEntry(
    long? FailureEventId,
    string EventKind,
    string TenantId,
    string RunId,
    string SpiderId,
    string SpiderVersion,
    string TaskId,
    long AttemptEpoch,
    string? WorkerId,
    long? WorkerIncarnation,
    string? BusinessKey,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset OccurredAtUtc,
    string? CurrentTaskState);

/// <summary>
/// Matching count summary returned alongside <c>GET /v1/failures</c> (<c>F01</c>).
/// </summary>
public sealed record RemoteFailuresCountSummary(
    long TotalCount,
    long AttemptFailedCount,
    long EnteredDeadCount);

/// <summary>
/// Cursor-paginated failure catalog response returned by <c>GET /v1/failures</c> (<c>F01</c>).
/// </summary>
public sealed record RemoteFailuresCatalogPage(
    string Mode,
    IReadOnlyList<RemoteFailureCatalogEntry> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc,
    DateTimeOffset? CoverageFromUtc,
    RemoteFailuresCountSummary? Summary,
    string Coverage);

/// <summary>
/// Trigger plan catalog row returned by <c>GET /v1/plans</c> (<c>F02</c>).
/// </summary>
public sealed record RemotePlanCatalogItem(
    string PlanId,
    string TenantId,
    string SolutionId,
    string SpiderId,
    string? SpiderVersion,
    string? CronExpression,
    long? IntervalMs,
    DateTimeOffset? OneShotAtUtc,
    string TimeZoneId,
    bool Enabled,
    string MisfirePolicy,
    string OverlapPolicy,
    long ScheduleRevision,
    DateTimeOffset? NextFireAtUtc,
    DateTimeOffset? LastFireAtUtc,
    string? ActiveRunId,
    DateTimeOffset UpdatedAtUtc,
    string? LastStatus,
    string? LastReason,
    string? LastRunId,
    DateTimeOffset? LastOccurrenceFiredAtUtc);

/// <summary>
/// Cursor-paginated trigger plan catalog response returned by <c>GET /v1/plans</c> (<c>F02</c>).
/// </summary>
public sealed record RemotePlansCatalogPage(
    IReadOnlyList<RemotePlanCatalogItem> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc);

/// <summary>
/// Trigger plan execution decision row returned by <c>GET /v1/plans/{id}/executions</c> (<c>F02</c>).
/// </summary>
public sealed record RemotePlanExecutionItem(
    string PlanId,
    string FireId,
    DateTimeOffset ScheduledAtUtc,
    DateTimeOffset ActualTriggeredAtUtc,
    string Status,
    string? Reason,
    string? RunId,
    string? ReplacedRunId);

/// <summary>
/// Cursor-paginated plan execution decisions response returned by <c>GET /v1/plans/{id}/executions</c> (<c>F02</c>).
/// </summary>
public sealed record RemotePlanExecutionsPage(
    string PlanId,
    IReadOnlyList<RemotePlanExecutionItem> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc);

/// <summary>
/// Read-only waiter metrics returned inside <see cref="RemoteResourcesSnapshot"/> (<c>F03</c>).
/// </summary>
public sealed record RemoteWaiterMetrics(
    long CurrentWaiting,
    long TotalWaitCount,
    double CumulativeWaitMs,
    string LastWaitCondition);

/// <summary>
/// Read-only quota scope occupancy returned inside <see cref="RemoteResourcesSnapshot"/> (<c>F03</c>).
/// </summary>
public sealed record RemoteResourceScopeSnapshot(
    string Scope,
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
    string PrimaryWaitCondition,
    RemoteWaiterMetrics? Waiters);

/// <summary>
/// Read-only execution stage limiter snapshot returned inside <see cref="RemoteResourcesSnapshot"/> (<c>F03</c>).
/// </summary>
public sealed record RemoteStageResourceSnapshot(
    string Stage,
    int? Limit,
    int InUse,
    int? Available,
    RemoteWaiterMetrics Waiters);

/// <summary>
/// Sanitized active isolated browser session returned inside <see cref="RemoteResourcesSnapshot"/> (<c>F03</c>).
/// </summary>
public sealed record RemoteActiveBrowserSession(
    string SessionHandleId,
    string WorkerId,
    long WorkerIncarnation,
    string? TenantId,
    string? RunId,
    string? SpiderId,
    DateTimeOffset StartedAtUtc);

/// <summary>
/// Browser session tracker summary returned inside <see cref="RemoteResourcesSnapshot"/> (<c>F03</c>).
/// </summary>
public sealed record RemoteBrowserSessionSnapshot(
    int ActiveSessionCount,
    IReadOnlyList<RemoteActiveBrowserSession> Sessions,
    long TotalCreatedCount,
    long TotalCreateFailures,
    long TotalCloseFailures,
    string? LastSanitizedCloseError,
    DateTimeOffset? LastCloseErrorAtUtc);

/// <summary>
/// Read-only resource snapshot returned by <c>GET /v1/resources/snapshot</c> (<c>F03</c>).
/// </summary>
public sealed record RemoteResourcesSnapshot(
    DateTimeOffset AsOfUtc,
    string Coverage,
    string? WorkerId,
    long? WorkerIncarnation,
    long? MaxBufferedBytesPerWorker,
    long? CurrentWorkerBufferedBytes,
    int? CachedUnusedCredits,
    long? TotalHttpInUse,
    long? TotalHttpWaiters,
    IReadOnlyList<RemoteResourceScopeSnapshot> Scopes,
    IReadOnlyList<RemoteStageResourceSnapshot> Stages,
    RemoteBrowserSessionSnapshot? BrowserSessions,
    RemoteWaiterMetrics? HttpWaiters,
    RemoteWaiterMetrics? ByteWaiters);

/// <summary>
/// Worker plugin version load/unload diagnostic returned by <c>GET /v1/workers/{id}/activity</c> (<c>F04</c>).
/// </summary>
public sealed record RemoteWorkerPluginStatus(
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<string> SpiderIds,
    string State,
    string? SanitizedError,
    DateTimeOffset ConfirmedAtUtc);

/// <summary>
/// Per-(Run, Tenant, Spider, Version, Stage) activity row returned by <c>F04</c> endpoints.
/// </summary>
public sealed record RemoteWorkerActivityRow(
    string RunId,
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
/// Process resource sample returned inside <see cref="RemoteWorkerActivityResponse"/> (<c>M01</c>).
/// </summary>
public sealed record RemoteProcessResourceSample(
    DateTimeOffset SampledAtUtc,
    long WorkingSetBytes,
    double? ProcessCpuPercent,
    int ProcessorCount,
    long? GcHeapSizeBytes,
    long? GcTotalAllocatedBytes,
    long? GcGen0Delta,
    long? GcGen1Delta,
    long? GcGen2Delta,
    bool IsStale);

/// <summary>
/// Local staging volume sample returned inside <see cref="RemoteWorkerActivityResponse"/> (<c>M01</c>).
/// </summary>
public sealed record RemoteLocalVolumeSample(
    DateTimeOffset SampledAtUtc,
    string VolumeRoot,
    long? AvailableFreeBytes,
    long? TotalSizeBytes,
    bool IsStale,
    string? SanitizedError);

/// <summary>
/// Optional host hardware CPU/memory sample returned inside <see cref="RemoteWorkerActivityResponse"/> (<c>M02</c>).
/// </summary>
public sealed record RemoteHostHardwareSample(
    DateTimeOffset SampledAtUtc,
    double? CpuLoadPercent,
    long? TotalPhysicalMemoryBytes,
    long? AvailablePhysicalMemoryBytes,
    bool IsStale,
    string? SanitizedError);

/// <summary>
/// Worker activity response returned by <c>GET /v1/workers/{id}/activity</c> (<c>F04</c>).
/// </summary>
public sealed record RemoteWorkerActivityResponse(
    string WorkerId,
    long Incarnation,
    string State,
    bool IsStale,
    DateTimeOffset LastSeenUtc,
    DateTimeOffset? TelemetryUpdatedAtUtc,
    long TelemetrySequence,
    string Coverage,
    int TotalLeasedPending,
    int TotalExecuting,
    int ActiveBrowserSessions,
    int ActiveDownloads,
    IReadOnlyList<RemoteWorkerActivityRow> Activities,
    IReadOnlyList<RemoteWorkerPluginStatus> Plugins,
    RemoteProcessResourceSample? ProcessSample,
    RemoteLocalVolumeSample? VolumeSample,
    RemoteHostHardwareSample? HardwareSample);

/// <summary>
/// Per-worker contribution row returned inside <see cref="RemoteRunWorkersResponse"/> (<c>F04</c>).
/// </summary>
public sealed record RemoteRunWorkerContribution(
    string WorkerId,
    long Incarnation,
    string State,
    bool IsStale,
    DateTimeOffset LastSeenUtc,
    DateTimeOffset? TelemetryUpdatedAtUtc,
    int LeasedPending,
    int Executing,
    int ActiveBrowserSessions,
    int ActiveDownloads,
    DateTimeOffset? LastActivityAtUtc,
    IReadOnlyList<RemoteWorkerActivityRow> Activities);

/// <summary>
/// Run-to-worker activity response returned by <c>GET /v1/runs/{id}/workers</c> (<c>F04</c>).
/// </summary>
public sealed record RemoteRunWorkersResponse(
    string RunId,
    DateTimeOffset AsOfUtc,
    string Coverage,
    int TotalLeasedPending,
    int TotalExecuting,
    int TotalActiveBrowserSessions,
    int TotalActiveDownloads,
    IReadOnlyList<RemoteRunWorkerContribution> Workers);

/// <summary>
/// Sanitized Run asset reference item returned by <c>GET /v1/runs/{id}/assets</c> (<c>F05</c>).
/// </summary>
public sealed record RemoteRunAssetReference(
    long ReferenceId,
    string RunId,
    string? TaskId,
    string? BusinessKey,
    string SafeFileName,
    string ContentType,
    long LengthBytes,
    string Sha256Digest,
    DateTimeOffset CreatedAtUtc,
    string AvailabilityState);

/// <summary>
/// Cursor-paginated Run asset catalog response returned by <c>GET /v1/runs/{id}/assets</c> (<c>F05</c>).
/// </summary>
public sealed record RemoteRunAssetsPage(
    string RunId,
    IReadOnlyList<RemoteRunAssetReference> Items,
    string? NextCursor,
    bool HasMore,
    long TotalReferenceCount,
    long DistinctObjectCount);

/// <summary>
/// Disposable streaming asset content handle returned by <see cref="RemoteMaguireClient.OpenRunAssetContentAsync"/> (<c>F05</c>).
/// </summary>
public sealed class RemoteAssetContentStream : IAsyncDisposable, IDisposable
{
    private readonly HttpResponseMessage _response;
    private readonly Stream _contentStream;
    private int _disposed;

    internal RemoteAssetContentStream(
        HttpResponseMessage response,
        Stream contentStream,
        string contentType,
        string? fileName,
        long? contentLength)
    {
        _response = response;
        _contentStream = contentStream;
        ContentType = contentType;
        FileName = fileName;
        ContentLength = contentLength;
    }

    /// <summary>Gets the underlying read-only content stream.</summary>
    public Stream Stream => _contentStream;

    /// <summary>Gets the MIME content type returned by the Host.</summary>
    public string ContentType { get; }

    /// <summary>Gets the sanitized download filename from <c>Content-Disposition</c>, when present.</summary>
    public string? FileName { get; }

    /// <summary>Gets the reported byte length, when present.</summary>
    public long? ContentLength { get; }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _contentStream.Dispose();
            _response.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            await _contentStream.DisposeAsync().ConfigureAwait(false);
            _response.Dispose();
        }
    }
}

/// <summary>
/// Registered Spider package version receipt returned by <c>POST /v1/packages/uploads</c> (<c>F06</c>).
/// </summary>
public sealed record RemoteSpiderVersionInfo(
    string PackageId,
    string Version,
    string ContentHash,
    string SdkVersion,
    IReadOnlyList<string> SpiderIds,
    string State,
    bool IsDefaultActive,
    long Revision,
    DateTimeOffset UpdatedAtUtc);
