using Maguire.Abstractions.Observability;

namespace Maguire.Hosting.Api;

/// <summary>
/// Lightweight task summary counts attached to each <c>GET /v1/runs</c> row (<c>F01</c>).
/// </summary>
public sealed record RunCatalogTaskCountsDto(
    long SucceededCount,
    long DeadCount,
    long ActiveTaskCount,
    long TotalMaterializedTaskCount,
    DateTimeOffset CountsSampledAtUtc);

/// <summary>
/// Single row inside <see cref="RunsCatalogPageDto"/> (<c>F01</c>, <c>F02</c>).
/// </summary>
public sealed record RunCatalogEntryDto(
    RunRecordDto Run,
    RunCatalogTaskCountsDto TaskCounts);

/// <summary>
/// Cursor-paginated global Run catalog response for <c>GET /v1/runs</c> (<c>F01</c>).
/// </summary>
public sealed record RunsCatalogPageDto(
    IReadOnlyList<RunCatalogEntryDto> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc,
    string Coverage);

/// <summary>
/// Per-Spider execution summary rollup returned inside <see cref="RunsSummaryDto"/> (<c>F01</c>).
/// </summary>
public sealed record SpiderRunSummaryDto(
    string SpiderId,
    long TotalRunCount,
    long ActiveRunCount,
    long PausedRunCount,
    DateTimeOffset? LastStartedAtUtc,
    DateTimeOffset? LastSucceededTerminalAtUtc,
    string? LatestState,
    string? LatestRunId);

/// <summary>
/// Range-wide summary response for <c>GET /v1/runs/summary</c> (<c>F01</c>).
/// </summary>
public sealed record RunsSummaryDto(
    IReadOnlyDictionary<string, long> StateCounts,
    long TotalRunCount,
    long ActiveRunCount,
    long ActiveSpiderCount,
    long PausedOnlySpiderCount,
    IReadOnlyList<SpiderRunSummaryDto> Spiders,
    DateTimeOffset AsOfUtc,
    string Coverage);

/// <summary>
/// Single failure entry returned by <c>GET /v1/failures</c> (<c>F01</c>).
/// </summary>
public sealed record FailureCatalogEntryDto(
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
public sealed record FailuresCountSummaryDto(
    long TotalCount,
    long AttemptFailedCount,
    long EnteredDeadCount);

/// <summary>
/// Cursor-paginated failure catalog response for <c>GET /v1/failures</c> (<c>F01</c>).
/// </summary>
public sealed record FailuresCatalogPageDto(
    string Mode,
    IReadOnlyList<FailureCatalogEntryDto> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc,
    DateTimeOffset? CoverageFromUtc,
    FailuresCountSummaryDto? Summary,
    string Coverage);

/// <summary>
/// Trigger plan catalog row returned by <c>GET /v1/plans</c> (<c>F02</c>).
/// </summary>
public sealed record PlanCatalogItemDto(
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
/// Cursor-paginated trigger plan catalog response for <c>GET /v1/plans</c> (<c>F02</c>).
/// </summary>
public sealed record PlansCatalogPageDto(
    IReadOnlyList<PlanCatalogItemDto> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc);

/// <summary>
/// Trigger plan execution decision row returned by <c>GET /v1/plans/{id}/executions</c> (<c>F02</c>).
/// </summary>
public sealed record PlanExecutionItemDto(
    string PlanId,
    string FireId,
    DateTimeOffset ScheduledAtUtc,
    DateTimeOffset ActualTriggeredAtUtc,
    string Status,
    string? Reason,
    string? RunId,
    string? ReplacedRunId);

/// <summary>
/// Cursor-paginated trigger plan executions response for <c>GET /v1/plans/{id}/executions</c> (<c>F02</c>).
/// </summary>
public sealed record PlanExecutionsPageDto(
    string PlanId,
    IReadOnlyList<PlanExecutionItemDto> Items,
    string? NextCursor,
    bool HasMore,
    DateTimeOffset AsOfUtc);

/// <summary>
/// Read-only waiter metrics DTO inside <c>GET /v1/resources/snapshot</c> (<c>F03</c>).
/// </summary>
public sealed record WaiterMetricsDto(
    long CurrentWaiting,
    long TotalWaitCount,
    double CumulativeWaitMs,
    string LastWaitCondition);

/// <summary>
/// Read-only resource scope occupancy DTO preserving unclamped target vs draining counts (<c>F03</c>).
/// </summary>
public sealed record ResourceScopeSnapshotDto(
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
    WaiterMetricsDto? Waiters);

/// <summary>
/// Read-only execution stage limiter snapshot DTO (<c>F03</c>).
/// </summary>
public sealed record StageResourceSnapshotDto(
    string Stage,
    int? Limit,
    int InUse,
    int? Available,
    WaiterMetricsDto Waiters);

/// <summary>
/// Sanitized active isolated browser session DTO (<c>F03</c>). Never exposes cookies, headers, or isolationKey.
/// </summary>
public sealed record ActiveBrowserSessionDto(
    string SessionHandleId,
    string WorkerId,
    long WorkerIncarnation,
    string? TenantId,
    string? RunId,
    string? SpiderId,
    DateTimeOffset StartedAtUtc);

/// <summary>
/// Browser session tracker summary DTO (<c>F03</c>).
/// </summary>
public sealed record BrowserSessionSnapshotDto(
    int ActiveSessionCount,
    IReadOnlyList<ActiveBrowserSessionDto> Sessions,
    long TotalCreatedCount,
    long TotalCreateFailures,
    long TotalCloseFailures,
    string? LastSanitizedCloseError,
    DateTimeOffset? LastCloseErrorAtUtc);

/// <summary>
/// Per-worker resource and container telemetry summary attached inside <see cref="ResourcesSnapshotDto"/>.
/// </summary>
public sealed record WorkerResourceTelemetryDto(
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
    WaiterMetricsDto? HttpWaiters,
    WaiterMetricsDto? ByteWaiters,
    string? PrimaryWaitCondition,
    long? CgroupMemoryBytes,
    long? CgroupMemoryLimitBytes,
    long? ChildProcessTreeRssBytes,
    bool IsTelemetryStale = false);

/// <summary>
/// Response payload for <c>GET /v1/resources/snapshot</c> (<c>F03</c>).
/// </summary>
public sealed record ResourcesSnapshotDto(
    DateTimeOffset AsOfUtc,
    string Coverage,
    string? WorkerId,
    long? WorkerIncarnation,
    long? MaxBufferedBytesPerWorker,
    long? CurrentWorkerBufferedBytes,
    int? CachedUnusedCredits,
    long? TotalHttpInUse,
    long? TotalHttpWaiters,
    IReadOnlyList<ResourceScopeSnapshotDto> Scopes,
    IReadOnlyList<StageResourceSnapshotDto> Stages,
    BrowserSessionSnapshotDto? BrowserSessions,
    WaiterMetricsDto? HttpWaiters,
    WaiterMetricsDto? ByteWaiters,
    IReadOnlyList<WorkerResourceTelemetryDto>? Workers = null,
    int? TotalBrowserProcessCount = null,
    long? TotalBrowserCrashRestartCount = null,
    int? TotalDownloadsInUse = null,
    long? TotalCgroupMemoryBytes = null,
    long? TotalCgroupMemoryLimitBytes = null,
    long? TotalChildProcessTreeRssBytes = null);

/// <summary>
/// Worker plugin version load/unload diagnostic DTO (<c>F04</c>).
/// </summary>
public sealed record WorkerPluginStatusDto(
    string PackageId,
    string Version,
    string ContentHash,
    IReadOnlyList<string> SpiderIds,
    string State,
    string? SanitizedError,
    DateTimeOffset ConfirmedAtUtc);

/// <summary>
/// Per-(Run, Tenant, Spider, Version, Stage) activity row DTO (<c>F04</c>).
/// </summary>
public sealed record WorkerActivityRowDto(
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
/// Response payload for <c>GET /v1/workers/{id}/activity</c> (<c>F04</c>, <c>M01</c>, <c>M02</c>).
/// </summary>
public sealed record WorkerActivityResponseDto(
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
    IReadOnlyList<WorkerActivityRowDto> Activities,
    IReadOnlyList<WorkerPluginStatusDto> Plugins,
    ProcessResourceSample? ProcessSample,
    LocalVolumeSample? VolumeSample,
    HostHardwareSample? HardwareSample,
    int? HttpInUse = null,
    int? BrowserSlotsInUse = null,
    int? BrowserProcessCount = null,
    long? BrowserCrashRestartCount = null,
    long? CurrentWorkerBufferedBytes = null,
    long? MaxBufferedBytesPerWorker = null,
    WaiterMetricsDto? HttpWaiters = null,
    WaiterMetricsDto? ByteWaiters = null,
    string? PrimaryWaitCondition = null,
    long? CgroupMemoryBytes = null,
    long? CgroupMemoryLimitBytes = null,
    long? ChildProcessTreeRssBytes = null,
    bool IsTelemetryStale = false,
    string? HostRole = null,
    int? WorkerConcurrency = null);

/// <summary>
/// Per-worker contribution row inside <c>GET /v1/runs/{id}/workers</c> (<c>F04</c>).
/// </summary>
public sealed record RunWorkerContributionDto(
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
    IReadOnlyList<WorkerActivityRowDto> Activities);

/// <summary>
/// Response payload for <c>GET /v1/runs/{id}/workers</c> (<c>F04</c>).
/// </summary>
public sealed record RunWorkersResponseDto(
    string RunId,
    DateTimeOffset AsOfUtc,
    string Coverage,
    int TotalLeasedPending,
    int TotalExecuting,
    int TotalActiveBrowserSessions,
    int TotalActiveDownloads,
    IReadOnlyList<RunWorkerContributionDto> Workers);

/// <summary>
/// Sanitized Run asset reference item DTO (<c>F05</c>). Zero storage keys, disk paths, or signed source URIs.
/// </summary>
public sealed record RunAssetReferenceDto(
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
/// Cursor-paginated Run asset catalog response for <c>GET /v1/runs/{id}/assets</c> (<c>F05</c>).
/// </summary>
public sealed record RunAssetsPageDto(
    string RunId,
    IReadOnlyList<RunAssetReferenceDto> Items,
    string? NextCursor,
    bool HasMore,
    long TotalReferenceCount,
    long DistinctObjectCount);

/// <summary>
/// Single wait-age histogram bucket DTO for <c>GET /v1/runs/{id}/wait-age-histogram</c> and <c>GET /v1/cluster/wait-age-histogram</c>.
/// </summary>
public sealed record WaitAgeBucketDto(
    string Label,
    long LowerBoundMs,
    long? UpperBoundMs,
    long Count,
    long ReadyCount,
    long RetryWaitCount);

/// <summary>
/// Response payload for <c>GET /v1/runs/{id}/wait-age-histogram</c> and <c>GET /v1/cluster/wait-age-histogram</c>.
/// </summary>
public sealed record WaitAgeHistogramDto(
    string? RunId,
    DateTimeOffset AsOfUtc,
    long TotalWaiting,
    long ReadyCount,
    long RetryWaitCount,
    double? OldestWaitingMs,
    IReadOnlyList<WaitAgeBucketDto> Buckets);

/// <summary>
/// Per-schema committed result breakdown DTO inside <see cref="OutputsSummaryDto"/>.
/// </summary>
public sealed record OutputSchemaSummaryDto(
    string SchemaId,
    long RecordCount,
    long TotalJsonBytes);

/// <summary>
/// Per-content-type asset storage breakdown DTO inside <see cref="OutputsSummaryDto"/>.
/// </summary>
public sealed record OutputContentTypeSummaryDto(
    string ContentType,
    long FileReferenceCount,
    long DistinctObjectCount,
    long TotalLogicalBytes,
    long DeduplicatedPhysicalBytes);

/// <summary>
/// Response payload for <c>GET /v1/runs/{id}/outputs/summary</c> and <c>GET /v1/outputs/summary</c>.
/// </summary>
public sealed record OutputsSummaryDto(
    string? RunId,
    DateTimeOffset AsOfUtc,
    long ValidRecordCount,
    long TotalJsonBytes,
    IReadOnlyList<OutputSchemaSummaryDto> BySchemaId,
    long FileReferenceCount,
    long DistinctObjectCount,
    long TotalLogicalBytes,
    long DeduplicatedPhysicalBytes,
    long DedupSavingsBytes,
    IReadOnlyList<OutputContentTypeSummaryDto> ByContentType);

/// <summary>
/// Per-worker status cell for a package version inside <see cref="ClusterPluginsMatrixDto"/>.
/// </summary>
public sealed record ClusterPluginWorkerCellDto(
    string WorkerId,
    long Incarnation,
    string WorkerState,
    bool IsStale,
    string PluginState,
    string? SanitizedError,
    DateTimeOffset? ConfirmedAtUtc,
    bool IsTelemetryStale = false);

/// <summary>
/// Cluster-wide package version row inside <see cref="ClusterPluginsMatrixDto"/>.
/// </summary>
public sealed record ClusterPluginMatrixRowDto(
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
    IReadOnlyList<ClusterPluginWorkerCellDto> WorkerStates);

/// <summary>
/// Worker column summary inside <see cref="ClusterPluginsMatrixDto"/>.
/// </summary>
public sealed record ClusterPluginMatrixWorkerDto(
    string WorkerId,
    long Incarnation,
    string? Zone,
    string State,
    bool IsStale,
    DateTimeOffset LastSeenUtc,
    DateTimeOffset? TelemetryUpdatedAtUtc,
    IReadOnlyList<WorkerPluginStatusDto> Plugins,
    bool IsTelemetryStale = false);

/// <summary>
/// Response payload for <c>GET /v1/cluster/plugins/matrix</c>.
/// </summary>
public sealed record ClusterPluginsMatrixDto(
    DateTimeOffset AsOfUtc,
    string Coverage,
    IReadOnlyList<ClusterPluginMatrixWorkerDto> Workers,
    IReadOnlyList<ClusterPluginMatrixRowDto> Versions);
