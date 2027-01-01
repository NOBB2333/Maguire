using System.Text.Json;
using System.Text.Json.Serialization;

namespace Maguire.Hosting.Api;

/// <summary>
/// Request payload for <c>POST /v1/spiders</c>.
/// </summary>
public sealed record InstallSpiderRequest(
    string SourcePath,
    bool Activate = false,
    string? ActivationMode = null);

/// <summary>
/// Request payload for <c>POST /v1/spiders/{id}/versions/{version}/activate|drain|unload</c>.
/// </summary>
public sealed record SpiderVersionControlRequest(
    string? ActivationMode = null,
    string? Reason = null);

/// <summary>
/// Request payload for <c>POST /v1/spiders/{id}/operations/{operation}/invoke</c>.
/// </summary>
public sealed record InvokeSpiderOperationRequest(
    JsonElement Input,
    string? BusinessKey = null,
    int? WaitTimeoutMs = null,
    string? SolutionId = null,
    string? TenantId = null,
    string? SpiderVersion = null,
    string? SourceId = null,
    string? AuthorizationScope = null,
    string? IdempotencyKey = null);

/// <summary>
/// Request item for submitting a task inside <c>POST /v1/runs</c> or <c>POST /v1/runs/{id}/tasks</c>.
/// </summary>
public sealed record SubmitTaskItemRequest(
    string? Kind = null,
    string? TargetName = null,
    string? Method = null,
    string? Uri = null,
    JsonElement? Input = null,
    string? BusinessKey = null,
    int Priority = 0,
    string? SourceId = null,
    string? AuthorizationScope = null,
    string? SessionAffinityKey = null,
    bool DedupEnabled = true,
    string? DedupScopeKind = null,
    string? SchemaId = null,
    int MaxAttempts = 3);

/// <summary>
/// Distributed worker routing policy DTO for Runs (<c>AutoBalanced</c>, <c>Zone</c>, or <c>PinnedWorkers</c>).
/// </summary>
public sealed record RunRoutingPolicyDto(
    string Strategy,
    IReadOnlyList<string>? TargetZones = null,
    IReadOnlyList<string>? TargetWorkerIds = null);

/// <summary>
/// Request payload for <c>PATCH /v1/runs/{id}/routing</c>.
/// </summary>
public sealed record UpdateRunRoutingHttpRequest(
    string Strategy,
    IReadOnlyList<string>? TargetZones = null,
    IReadOnlyList<string>? TargetWorkerIds = null);

/// <summary>
/// Request payload for <c>POST /v1/runs</c>.
/// </summary>
public sealed record CreateRunHttpRequest(
    string SpiderId,
    string? SolutionId = null,
    string? TenantId = null,
    string? SpiderVersion = null,
    bool SealInput = false,
    string? InitialState = null,
    string? IdempotencyKey = null,
    IReadOnlyList<SubmitTaskItemRequest>? Tasks = null,
    string? SourceKind = null,
    string? PlanId = null,
    RunRoutingPolicyDto? RoutingPolicy = null);

/// <summary>
/// Request payload for <c>POST /v1/runs/{id}/tasks</c>.
/// </summary>
public sealed record SubmitRunTasksHttpRequest(
    IReadOnlyList<SubmitTaskItemRequest> Tasks,
    bool Seal = false);

/// <summary>
/// Request payload for <c>POST /v1/runs/{id}/pause</c>, <c>/resume</c>, and <c>/cancel</c>.
/// </summary>
public sealed record RunControlHttpRequest(
    string? Mode = null,
    long? ExpectedRevision = null,
    string? OperationId = null,
    string? IdempotencyKey = null);

/// <summary>
/// Request payload for <c>POST /v1/runs/{id}/rerun</c>.
/// </summary>
/// <param name="ScrubSecrets">When <see langword="true"/> (default), recursively removes sensitive credentials from cloned root task inputs, headers, query parameters, and form bodies while preserving vault reference pointers.</param>
/// <param name="IdempotencyKey">Optional idempotency key scoping rerun creation.</param>
/// <param name="Reason">Optional audited reason recorded on the <c>run.rerun</c> event.</param>
public sealed record RerunRunHttpRequest(
    bool ScrubSecrets = true,
    string? IdempotencyKey = null,
    string? Reason = null);

/// <summary>
/// Request payload for <c>POST /v1/tasks/{id}/replay</c>.
/// </summary>
public sealed record ReplayTaskHttpRequest(
    string? Reason = null);

/// <summary>
/// Request payload for <c>PATCH /v1/resource-policies/{scope}/{id}</c>.
/// </summary>
public sealed record PatchResourcePolicyHttpRequest(
    int MaxConcurrency,
    double? MaxRequestsPerSecond = null,
    long? MaxBufferedBytes = null,
    long? ExpectedRevision = null);

/// <summary>
/// Request payload for <c>POST /v1/plans</c>.
/// </summary>
public sealed record CreateTriggerPlanHttpRequest(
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
    JsonElement? Input = null,
    string? SourceId = null,
    string? AuthorizationScope = null,
    bool SealInput = true,
    string? SpiderVersion = null);

/// <summary>
/// Request payload for <c>PATCH /v1/plans/{id}</c>.
/// </summary>
public sealed record PatchTriggerPlanHttpRequest(
    bool? Enabled = null,
    string? CronExpression = null,
    long? IntervalMs = null,
    string? TimeZoneId = null,
    string? MisfirePolicy = null,
    string? OverlapPolicy = null);

/// <summary>
/// Request payload for <c>POST /v1/subscriptions</c>.
/// </summary>
public sealed record CreateSubscriptionHttpRequest(
    string SubscriptionId,
    string Kind,
    string Destination,
    string? TenantId = null,
    string? SecretRef = null,
    string? EventTypeFilter = null,
    bool IsActive = true);

/// <summary>
/// Request payload for <c>PATCH /v1/subscriptions/{id}</c>.
/// </summary>
public sealed record PatchSubscriptionHttpRequest(
    string? Destination = null,
    string? SecretRef = null,
    string? EventTypeFilter = null,
    bool? IsActive = null);

/// <summary>
/// Optional request payload for <c>POST /v1/plans/{id}/trigger</c>.
/// </summary>
public sealed record TriggerPlanHttpRequest(
    string? Reason = null);

/// <summary>
/// Live JS sandbox pool status exposed via <c>GET /v1/capabilities</c> (<c>ADR-0018</c>).
/// </summary>
public sealed record JsSandboxStatusDto(
    bool Enabled,
    IReadOnlyCollection<string> SupportedProfiles,
    int ActiveProcesses,
    int MaxProcesses,
    int MaxTimeoutMs,
    int MaxMemoryMb,
    bool PermissionFlag);

/// <summary>
/// Playwright Chromium availability status exposed via <c>GET /v1/capabilities</c>.
/// </summary>
public sealed record PlaywrightStatusDto(
    bool Available,
    string? Detail = null);

/// <summary>
/// Response payload for <c>GET /v1/capabilities</c>.
/// </summary>
public sealed record CapabilitiesDto(
    string Product,
    string TargetFramework,
    string StorageProvider,
    int SchemaVersion,
    string Role,
    IReadOnlyList<string> Protocols,
    IReadOnlyList<string> Features,
    IReadOnlyList<string>? RuntimeCapabilities = null,
    JsSandboxStatusDto? JsSandbox = null,
    PlaywrightStatusDto? Playwright = null);

/// <summary>
/// Pure-data JS bundle metadata exposed per Spider package version.
/// </summary>
public sealed record SpiderJsBundleSummaryDto(
    string Id,
    string Root,
    string Entry,
    string Export,
    string Format,
    string EnvProfile,
    int TimeoutMs,
    int MemoryLimitMb,
    string? Sha256);

/// <summary>
/// Response payload describing a registered Spider package version.
/// </summary>
public sealed record SpiderVersionDto(
    string PackageId,
    string Version,
    string ContentHash,
    string SdkVersion,
    IReadOnlyList<string> SpiderIds,
    string State,
    bool IsDefaultActive,
    long Revision,
    DateTimeOffset UpdatedAtUtc,
    int ManifestVersion = 1,
    IReadOnlyList<string>? RequiredCapabilities = null,
    IReadOnlyList<SpiderJsBundleSummaryDto>? JsBundles = null,
    IReadOnlyDictionary<string, string>? SpiderDisplayNames = null);

/// <summary>
/// Response payload describing an operation exposed by a Spider.
/// </summary>
public sealed record SpiderOperationDto(
    string OperationId,
    string InputType,
    string OutputType,
    bool HasTypedInput,
    bool HasTypedOutput,
    bool IsOpenApi,
    bool IsRetryable,
    string? Description);

/// <summary>
/// Response payload for <c>GET /v1/spiders/{id}/operations</c>.
/// </summary>
public sealed record SpiderOperationsResponseDto(
    string SpiderId,
    string ActivePackageId,
    string ActiveVersion,
    string ContentHash,
    IReadOnlyList<SpiderOperationDto> Operations,
    IReadOnlyList<string> HandlerIds,
    JsonElement? ConfigurationSchema = null);

/// <summary>
/// Response payload for <c>POST .../invoke</c> and <c>GET /v1/invocations/{id}</c>.
/// </summary>
public sealed record InvocationResponseDto(
    string InvocationId,
    string RunId,
    string RootTaskId,
    string SpiderId,
    string OperationId,
    string? BusinessKey,
    string State,
    string StatusUrl,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] JsonElement? Result = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? ResultRef = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? ErrorCategory = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] string? ErrorMessage = null,
    DateTimeOffset? CreatedAtUtc = null);

/// <summary>
/// Response payload describing a Run lifecycle snapshot.
/// </summary>
public sealed record RunRecordDto(
    string RunId,
    string TenantId,
    string SolutionId,
    string SpiderId,
    string PackageId,
    string SpiderVersion,
    string ContentHash,
    string State,
    string? PauseMode,
    long Generation,
    long CommandRevision,
    bool IsInputSealed,
    long DiscoveredCount,
    long DuplicateCount,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    DateTimeOffset? StartedAtUtc = null,
    DateTimeOffset? TerminalAtUtc = null,
    string? SourceKind = null,
    string? PlanId = null,
    RunRoutingPolicyDto? RoutingPolicy = null);

/// <summary>
/// Response payload for <c>GET /v1/runs/{id}/progress</c>.
/// Never fabricates a completion percentage when <see cref="IsInputSealed"/> is <see langword="false"/>.
/// </summary>
public sealed record RunProgressDto(
    string RunId,
    string State,
    long Discovered,
    long Admitted,
    long Duplicate,
    long Ready,
    long Leased,
    long Running,
    long RetryWait,
    long Succeeded,
    long Dead,
    long Cancelled,
    long Unexpanded,
    long TransferPending,
    bool IsInputSealed,
    double? CompletionPercentage,
    double? OldestWaitingMs,
    double? ThroughputPerSecond);

/// <summary>
/// Response payload for <c>GET /v1/tasks/{id}/attempts</c>.
/// </summary>
public sealed record TaskAttemptDto(
    string TaskId,
    long AttemptEpoch,
    string RunId,
    string WorkerId,
    long WorkerIncarnation,
    string? Outcome,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ClaimedAtUtc,
    DateTimeOffset? CompletedAtUtc,
    double? QueueWaitMs = null,
    double? QuotaWaitMs = null,
    double? HttpMs = null,
    double? PlaywrightMs = null,
    double? DownloadMs = null,
    double? ParseMs = null,
    double? CommitMs = null,
    int? HttpStatusCode = null,
    long? ResponseBytes = null);

/// <summary>
/// Request payload for <c>PUT /v1/secrets/{secretRef}</c> (<c>P0-3</c>).
/// </summary>
public sealed record UpsertTenantSecretHttpRequest(
    string? TenantId,
    string Value);
