using System.Text.Json;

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
/// Per-worker resource and container telemetry summary returned inside <see cref="RemoteResourcesSnapshot"/>.
/// </summary>
public sealed record RemoteWorkerResourceTelemetry(
    string WorkerId,
    long Incarnation,
    string State,
    bool IsStale,
    DateTimeOffset LastSeenUtc,
    DateTimeOffset? TelemetryUpdatedAtUtc,
    int? HttpInUse,
    int? BrowserSlotsInUse,
    int BrowserActiveSessions,
    int? BrowserProcessCount,
    long? BrowserCrashRestartCount,
    int DownloadsInUse,
    long? CurrentWorkerBufferedBytes,
    long? MaxBufferedBytesPerWorker,
    RemoteWaiterMetrics? HttpWaiters,
    RemoteWaiterMetrics? ByteWaiters,
    string? PrimaryWaitCondition,
    long? CgroupMemoryBytes,
    long? CgroupMemoryLimitBytes,
    long? ChildProcessTreeRssBytes,
    bool IsTelemetryStale = false);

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
    RemoteWaiterMetrics? ByteWaiters,
    IReadOnlyList<RemoteWorkerResourceTelemetry>? Workers = null,
    int? TotalBrowserProcessCount = null,
    long? TotalBrowserCrashRestartCount = null,
    int? TotalDownloadsInUse = null,
    long? TotalCgroupMemoryBytes = null,
    long? TotalCgroupMemoryLimitBytes = null,
    long? TotalChildProcessTreeRssBytes = null);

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
    bool IsStale,
    long? CgroupMemoryBytes = null,
    long? CgroupMemoryLimitBytes = null,
    long? ChildProcessTreeRssBytes = null);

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
    RemoteHostHardwareSample? HardwareSample,
    int? HttpInUse = null,
    int? BrowserSlotsInUse = null,
    int? BrowserProcessCount = null,
    long? BrowserCrashRestartCount = null,
    long? CurrentWorkerBufferedBytes = null,
    long? MaxBufferedBytesPerWorker = null,
    RemoteWaiterMetrics? HttpWaiters = null,
    RemoteWaiterMetrics? ByteWaiters = null,
    string? PrimaryWaitCondition = null,
    long? CgroupMemoryBytes = null,
    long? CgroupMemoryLimitBytes = null,
    long? ChildProcessTreeRssBytes = null,
    bool IsTelemetryStale = false,
    string? HostRole = null,
    int? WorkerConcurrency = null);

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
/// Registered Spider package version receipt returned by <c>POST /v1/packages/uploads</c> and <c>POST /v1/spiders</c> (<c>F06</c>).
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

/// <summary>
/// Result of activating, draining, or unloading a Spider plugin version.
/// </summary>
public sealed record RemoteSpiderVersionControlResult(
    string OperationId,
    string Status,
    string? PackageId = null,
    string? Version = null,
    string? ContentHash = null,
    string? State = null,
    bool? IsDefaultActive = null,
    long? Revision = null,
    string? TargetState = null);

/// <summary>
/// Single task projection row returned by <c>GET /v1/runs/{id}/tasks</c>.
/// </summary>
public sealed record RemoteRunTaskItem(
    string TaskId,
    string RunId,
    string State,
    long AttemptEpoch,
    string Kind,
    string TargetName,
    string? BusinessKey,
    string SourceId,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc);

/// <summary>
/// Keyset-paged response returned by <c>GET /v1/runs/{id}/tasks</c>.
/// </summary>
public sealed record RemoteRunTasksPage(
    IReadOnlyList<RemoteRunTaskItem> Items,
    string? NextCursor,
    bool HasMore);

/// <summary>
/// Resource quota policy snapshot returned by <c>GET</c> and <c>PATCH /v1/resource-policies/{scope}/{id}</c>.
/// </summary>
public sealed record RemoteResourcePolicy(
    string Scope,
    string ScopeId,
    long PolicyRevision,
    int MaxConcurrency,
    double? MaxRequestsPerSecond,
    long? MaxBufferedBytes,
    string EnforcementState,
    int ActiveConcurrency,
    int FrozenConcurrency,
    int? AvailableConcurrency = null,
    double? AvailableRateTokens = null);

/// <summary>
/// Request payload for <see cref="RemoteMaguireClient.CreatePlanAsync"/> (<c>POST /v1/plans</c>).
/// </summary>
public sealed record RemoteCreatePlanRequest(
    string PlanId,
    string SpiderId,
    string? TenantId = null,
    string? SolutionId = null,
    string? CronExpression = null,
    long? IntervalMs = null,
    DateTimeOffset? OneShotAtUtc = null,
    string TimeZoneId = "UTC",
    bool Enabled = true,
    string? MisfirePolicy = null,
    string? OverlapPolicy = null,
    int MaxCatchUpCount = 5,
    string? IdempotencyPrefix = null,
    string? TargetOperation = null,
    object? Input = null,
    string? SourceId = null,
    string? AuthorizationScope = null,
    bool SealInput = true,
    string? SpiderVersion = null);

/// <summary>
/// Request payload for <see cref="RemoteMaguireClient.PatchPlanAsync"/> (<c>PATCH /v1/plans/{id}</c>).
/// </summary>
public sealed record RemotePatchPlanRequest(
    bool? Enabled = null,
    string? CronExpression = null,
    long? IntervalMs = null,
    string? TimeZoneId = null,
    string? MisfirePolicy = null,
    string? OverlapPolicy = null);

/// <summary>
/// Manual trigger receipt returned by <c>POST /v1/plans/{id}/trigger</c>.
/// </summary>
public sealed record RemotePlanTriggerResult(
    string PlanId,
    string FireId,
    DateTimeOffset ScheduledAtUtc,
    DateTimeOffset ActualTriggeredAtUtc,
    string Status,
    string? Reason,
    string? RunId,
    string? ReplacedRunId,
    DateTimeOffset? NextFireAtUtc,
    DateTimeOffset? LastFireAtUtc);

/// <summary>
/// Cluster worker summary row returned by <c>GET /v1/workers</c>.
/// </summary>
public sealed record RemoteWorkerNodeSummary(
    string WorkerId,
    long Incarnation,
    string? Zone,
    string State,
    DateTimeOffset LastSeenUtc,
    long TelemetrySequence);

/// <summary>
/// Worker drain receipt returned by <c>POST /v1/workers/{id}/drain</c>.
/// </summary>
public sealed record RemoteWorkerDrainResult(
    string WorkerId,
    long Incarnation,
    string State,
    DateTimeOffset LastSeenUtc);

/// <summary>
/// Cluster partition ownership row returned by <c>GET /v1/partitions</c>.
/// </summary>
public sealed record RemotePartitionOwnership(
    int PartitionId,
    string OwnerWorkerId,
    long OwnerEpoch,
    DateTimeOffset LeaseExpiresAtUtc,
    string Phase);

/// <summary>
/// Control plane operation status returned by <c>GET /v1/operations/{id}</c>.
/// </summary>
public sealed record RemoteControlOperation(
    string OperationId,
    string TenantId,
    string OperationKind,
    string TargetId,
    string Status,
    string TargetState,
    long? AppliedRevision,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset? CompletedAtUtc);

/// <summary>
/// Request payload for <see cref="RemoteMaguireClient.CreateSubscriptionAsync"/> (<c>POST /v1/subscriptions</c>).
/// </summary>
public sealed record RemoteCreateSubscriptionRequest(
    string SubscriptionId,
    string Kind,
    string Destination,
    string? TenantId = null,
    string? SecretRef = null,
    string? EventTypeFilter = null,
    bool IsActive = true);

/// <summary>
/// Request payload for <see cref="RemoteMaguireClient.PatchSubscriptionAsync"/> (<c>PATCH /v1/subscriptions/{id}</c>).
/// </summary>
public sealed record RemotePatchSubscriptionRequest(
    string? Destination = null,
    string? SecretRef = null,
    string? EventTypeFilter = null,
    bool? IsActive = null);

/// <summary>
/// Delivery subscription representation returned by <c>/v1/subscriptions</c> endpoints.
/// </summary>
public sealed record RemoteSubscription(
    string SubscriptionId,
    string TenantId,
    string Kind,
    string Destination,
    string? EventTypeFilter,
    bool IsActive,
    DateTimeOffset CreatedAtUtc,
    string? SecretRef = null);

/// <summary>
/// Single delivery audit attempt row returned by <c>GET /v1/subscriptions/{id}/deliveries</c>.
/// </summary>
public sealed record RemoteDeliveryAttempt(
    string DeliveryId,
    string EventId,
    string SubscriptionId,
    int AttemptNumber,
    string Status,
    DateTimeOffset AttemptedAtUtc,
    DateTimeOffset? NextRetryAtUtc,
    string? ErrorMessage);

/// <summary>
/// Delivery audit response returned by <c>GET /v1/subscriptions/{id}/deliveries</c>.
/// </summary>
public sealed record RemoteSubscriptionDeliveriesResponse(
    string SubscriptionId,
    IReadOnlyList<RemoteDeliveryAttempt> Items);

/// <summary>
/// Transactional outbox event row returned by <c>GET /v1/outbox</c>.
/// </summary>
public sealed record RemoteOutboxEvent(
    string EventId,
    string RunId,
    string TaskId,
    string? TenantId,
    string EventType,
    string DeliveryState,
    int Attempts,
    DateTimeOffset AvailableAtUtc,
    DateTimeOffset CreatedAtUtc,
    string? LastError,
    long ClaimEpoch,
    JsonElement? Payload);

/// <summary>
/// Replay confirmation returned by <c>POST /v1/outbox/{eventId}/replay</c>.
/// </summary>
public sealed record RemoteOutboxReplayResult(
    string EventId,
    bool Replayed,
    string DeliveryState);

/// <summary>
/// Single wait-age bucket returned inside <see cref="RemoteWaitAgeHistogram"/>.
/// </summary>
public sealed record RemoteWaitAgeBucket(
    string Label,
    long LowerBoundMs,
    long? UpperBoundMs,
    long Count,
    long ReadyCount,
    long RetryWaitCount);

/// <summary>
/// Wait-age histogram returned by <c>GET /v1/runs/{id}/wait-age-histogram</c> and <c>GET /v1/cluster/wait-age-histogram</c>.
/// </summary>
public sealed record RemoteWaitAgeHistogram(
    string? RunId,
    DateTimeOffset AsOfUtc,
    long TotalWaiting,
    long ReadyCount,
    long RetryWaitCount,
    double? OldestWaitingMs,
    IReadOnlyList<RemoteWaitAgeBucket> Buckets);

/// <summary>
/// Per-schema committed result rollup inside <see cref="RemoteOutputsSummary"/>.
/// </summary>
public sealed record RemoteOutputSchemaSummary(
    string SchemaId,
    long RecordCount,
    long TotalJsonBytes);

/// <summary>
/// Per-content-type asset storage rollup inside <see cref="RemoteOutputsSummary"/>.
/// </summary>
public sealed record RemoteOutputContentTypeSummary(
    string ContentType,
    long FileReferenceCount,
    long DistinctObjectCount,
    long TotalLogicalBytes,
    long DeduplicatedPhysicalBytes);

/// <summary>
/// Unified crawl output &amp; storage summary returned by <c>GET /v1/runs/{id}/outputs/summary</c> and <c>GET /v1/outputs/summary</c>.
/// </summary>
public sealed record RemoteOutputsSummary(
    string? RunId,
    DateTimeOffset AsOfUtc,
    long ValidRecordCount,
    long TotalJsonBytes,
    IReadOnlyList<RemoteOutputSchemaSummary> BySchemaId,
    long FileReferenceCount,
    long DistinctObjectCount,
    long TotalLogicalBytes,
    long DeduplicatedPhysicalBytes,
    long DedupSavingsBytes,
    IReadOnlyList<RemoteOutputContentTypeSummary> ByContentType);

/// <summary>
/// Per-worker status cell inside <see cref="RemoteClusterPluginsMatrix"/>.
/// </summary>
public sealed record RemoteClusterPluginWorkerCell(
    string WorkerId,
    long Incarnation,
    string WorkerState,
    bool IsStale,
    string PluginState,
    string? SanitizedError,
    DateTimeOffset? ConfirmedAtUtc,
    bool IsTelemetryStale = false);

/// <summary>
/// Package version row inside <see cref="RemoteClusterPluginsMatrix"/>.
/// </summary>
public sealed record RemoteClusterPluginMatrixRow(
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<string> SpiderIds,
    string AuthoritativeState,
    bool IsDefaultActive,
    long Revision,
    int LoadedWorkerCount,
    int ActiveWorkerCount,
    int FailedWorkerCount,
    int MissingWorkerCount,
    IReadOnlyList<RemoteClusterPluginWorkerCell> WorkerStates);

/// <summary>
/// Worker column inside <see cref="RemoteClusterPluginsMatrix"/>.
/// </summary>
public sealed record RemoteClusterPluginMatrixWorker(
    string WorkerId,
    long Incarnation,
    string? Zone,
    string State,
    bool IsStale,
    DateTimeOffset LastSeenUtc,
    DateTimeOffset? TelemetryUpdatedAtUtc,
    IReadOnlyList<RemoteWorkerPluginStatus> Plugins,
    bool IsTelemetryStale = false);

/// <summary>
/// Cluster-wide Worker x Package/Version matrix returned by <c>GET /v1/cluster/plugins/matrix</c>.
/// </summary>
public sealed record RemoteClusterPluginsMatrix(
    DateTimeOffset AsOfUtc,
    string Coverage,
    IReadOnlyList<RemoteClusterPluginMatrixWorker> Workers,
    IReadOnlyList<RemoteClusterPluginMatrixRow> Versions);

/// <summary>
/// Isolated remote development session descriptor returned by <c>/v1/dev/sessions</c>.
/// </summary>
public sealed record RemoteDevSession(
    string SessionId,
    string PackageId,
    string IsolatedTenantId,
    string? OwnerTenantId,
    int MaxConcurrency,
    long CurrentSequence,
    string? CurrentVersion,
    int DeployedCount,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// Development session deploy receipt returned by <c>POST /v1/dev/sessions/{id}/packages</c>.
/// </summary>
public sealed record RemoteDevDeployResult(
    bool Succeeded,
    string SessionId,
    long Sequence,
    string VersionId,
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<string> SpiderIds);

/// <summary>
/// Development session single-operation invocation result returned by <c>POST /v1/dev/sessions/{id}/invoke</c>.
/// </summary>
public sealed record RemoteDevInvokeResult(
    string SessionId,
    string VersionId,
    string RunId,
    string TaskId,
    string Outcome,
    int ResultsCount,
    int DerivedChildTasksCount,
    JsonElement? Output,
    string? ErrorCategory,
    string? ErrorMessage);

/// <summary>
/// Run-level distributed worker routing policy returned and submitted via Open Control API.
/// </summary>
public sealed record RemoteRunRoutingPolicy(
    string Strategy,
    IReadOnlyList<string>? TargetZones = null,
    IReadOnlyList<string>? TargetWorkerIds = null);

/// <summary>
/// Result returned by <c>PATCH /v1/runs/{id}/routing</c>.
/// </summary>
public sealed record RemoteUpdateRunRoutingResult(
    string RunId,
    RemoteRunRoutingPolicy RoutingPolicy,
    int ReassignedTaskCount,
    IReadOnlyList<int> EligiblePartitions,
    RemoteRunRecord? Run = null);

/// <summary>
/// Result returned by <c>POST /v1/cluster/rebalance</c>.
/// </summary>
public sealed record RemoteClusterRebalanceResult(
    int RebalancedCount,
    int ActiveWorkerCount,
    int PartitionCount,
    IReadOnlyList<RemotePartitionOwnership> Partitions);
