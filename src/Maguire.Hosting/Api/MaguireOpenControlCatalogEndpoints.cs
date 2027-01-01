using System.Globalization;
using System.IO.Compression;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Runtime.Observability;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;

namespace Maguire.Hosting.Api;

internal static class MaguireOpenControlCatalogEndpoints
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static void MapCatalogEndpoints(RouteGroupBuilder v1)
    {
        // F01: Runs catalog, summary, failures
        v1.MapGet("/runs", QueryRunsCatalogAsync);
        v1.MapGet("/runs/summary", QueryRunsSummaryAsync);
        v1.MapGet("/failures", QueryFailuresAsync);

        // F02: Plans catalog & executions
        v1.MapGet("/plans", QueryPlansCatalogAsync);
        v1.MapGet("/plans/{id}/executions", QueryPlanExecutionsAsync);

        // F03: Read-only resources, quotas, waiters & active browser sessions snapshot
        v1.MapGet("/resources/snapshot", GetResourcesSnapshotAsync);

        // F04: Bidirectional Worker <-> Run activity
        v1.MapGet("/workers/{id}/activity", GetWorkerActivityAsync);
        v1.MapGet("/runs/{id}/workers", GetRunWorkersAsync);

        // F05: Run-scoped asset references & re-authenticated streaming read
        v1.MapGet("/runs/{id}/assets", GetRunAssetsAsync);
        v1.MapGet("/runs/{id}/assets/{referenceId:long}/content", StreamRunAssetContentAsync);

        // F06: Streaming .spider package upload
        v1.MapPost("/packages/uploads", UploadSpiderPackageAsync);

        // Phase 1 Enterprise Telemetry & Query Contracts:
        v1.MapGet("/runs/{id}/wait-age-histogram", GetRunWaitAgeHistogramAsync);
        v1.MapGet("/cluster/wait-age-histogram", GetClusterWaitAgeHistogramAsync);
        v1.MapGet("/cluster/plugins/matrix", GetClusterPluginsMatrixAsync);
        v1.MapGet("/runs/{id}/outputs/summary", GetRunOutputsSummaryAsync);
        v1.MapGet("/outputs/summary", GetOutputsSummaryAsync);
    }

    private static async Task<IResult> QueryRunsCatalogAsync(
        HttpContext ctx,
        string? tenantId,
        string? spiderId,
        string? spiderVersion,
        string? state,
        string? sourceKind,
        string? planId,
        DateTimeOffset? createdFromUtc,
        DateTimeOffset? createdToUtc,
        string? cursor,
        int? limit,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        (IReadOnlyList<string>? allowedTenants, TenantId? tenantFilter, IResult? tenantErr) =
            ResolveTenantScope(caller, tenantId);
        if (tenantErr is not null)
        {
            return tenantErr;
        }

        if (!TryParseRunStates(state, out IReadOnlyList<RunState>? states, out string? stateError))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run State Filter", stateError!);
        }

        RunsCatalogQuery query = new(
            AllowedTenantIds: allowedTenants,
            TenantId: tenantFilter,
            SpiderId: string.IsNullOrWhiteSpace(spiderId) ? null : new SpiderId(spiderId.Trim()),
            SpiderVersion: string.IsNullOrWhiteSpace(spiderVersion) ? null : spiderVersion.Trim(),
            States: states,
            SourceKind: string.IsNullOrWhiteSpace(sourceKind) ? null : sourceKind.Trim(),
            PlanId: string.IsNullOrWhiteSpace(planId) ? null : planId.Trim(),
            CreatedFromUtc: createdFromUtc?.ToUniversalTime(),
            CreatedToUtc: createdToUtc?.ToUniversalTime(),
            Cursor: string.IsNullOrWhiteSpace(cursor) ? null : cursor.Trim(),
            Limit: Math.Clamp(limit ?? 50, 1, 200));

        try
        {
            RunsCatalogPage page = await openControlStore.QueryRunsCatalogAsync(query, ct).ConfigureAwait(false);
            RunCatalogEntryDto[] items = page.Items.Select(static entry => new RunCatalogEntryDto(
                MaguireOpenControlExtensions.ToRunDto(entry.Run),
                new RunCatalogTaskCountsDto(
                    entry.TaskCounts.SucceededCount,
                    entry.TaskCounts.DeadCount,
                    entry.TaskCounts.ActiveTaskCount,
                    entry.TaskCounts.TotalMaterializedTaskCount,
                    entry.TaskCounts.CountsSampledAtUtc))).ToArray();

            return Results.Ok(new RunsCatalogPageDto(
                items,
                page.NextCursor,
                page.HasMore,
                page.AsOfUtc,
                page.Coverage));
        }
        catch (ArgumentException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Query Cursor", ex.Message);
        }
    }

    private static async Task<IResult> QueryRunsSummaryAsync(
        HttpContext ctx,
        string? tenantId,
        string? spiderId,
        string? spiderVersion,
        string? state,
        string? sourceKind,
        string? planId,
        DateTimeOffset? createdFromUtc,
        DateTimeOffset? createdToUtc,
        string? spiderIds,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        (IReadOnlyList<string>? allowedTenants, TenantId? tenantFilter, IResult? tenantErr) =
            ResolveTenantScope(caller, tenantId);
        if (tenantErr is not null)
        {
            return tenantErr;
        }

        if (!TryParseRunStates(state, out IReadOnlyList<RunState>? states, out string? stateError))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run State Filter", stateError!);
        }

        string[]? requestedSpiderIds = SplitCsvValues(spiderIds);
        RunsSummaryQuery query = new(
            AllowedTenantIds: allowedTenants,
            TenantId: tenantFilter,
            SpiderId: string.IsNullOrWhiteSpace(spiderId) ? null : new SpiderId(spiderId.Trim()),
            SpiderVersion: string.IsNullOrWhiteSpace(spiderVersion) ? null : spiderVersion.Trim(),
            States: states,
            SourceKind: string.IsNullOrWhiteSpace(sourceKind) ? null : sourceKind.Trim(),
            PlanId: string.IsNullOrWhiteSpace(planId) ? null : planId.Trim(),
            CreatedFromUtc: createdFromUtc?.ToUniversalTime(),
            CreatedToUtc: createdToUtc?.ToUniversalTime(),
            SpiderIds: requestedSpiderIds);

        RunsSummaryResult summary = await openControlStore.QueryRunsSummaryAsync(query, ct).ConfigureAwait(false);
        Dictionary<string, long> stateCounts = new(summary.StateCounts.Count, StringComparer.Ordinal);
        foreach ((RunState st, long count) in summary.StateCounts)
        {
            stateCounts[st.ToString()] = count;
        }

        SpiderRunSummaryDto[] spiderDtos = summary.Spiders.Select(static s => new SpiderRunSummaryDto(
            s.SpiderId,
            s.TotalRunCount,
            s.ActiveRunCount,
            s.PausedRunCount,
            s.LastStartedAtUtc,
            s.LastSucceededTerminalAtUtc,
            s.LatestState?.ToString(),
            s.LatestRunId?.ToString())).ToArray();

        return Results.Ok(new RunsSummaryDto(
            stateCounts,
            summary.TotalRunCount,
            summary.ActiveRunCount,
            summary.ActiveSpiderCount,
            summary.PausedOnlySpiderCount,
            spiderDtos,
            summary.AsOfUtc,
            summary.Coverage));
    }

    private static async Task<IResult> QueryFailuresAsync(
        HttpContext ctx,
        string? mode,
        string? tenantId,
        string? runId,
        string? spiderId,
        string? businessKey,
        string? eventKind,
        DateTimeOffset? fromUtc,
        DateTimeOffset? toUtc,
        string? cursor,
        int? limit,
        bool? includeSummary,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        (IReadOnlyList<string>? allowedTenants, TenantId? tenantFilter, IResult? tenantErr) =
            ResolveTenantScope(caller, tenantId);
        if (tenantErr is not null)
        {
            return tenantErr;
        }

        FailureQueryMode queryMode = FailureQueryMode.Current;
        if (!string.IsNullOrWhiteSpace(mode))
        {
            if (string.Equals(mode, "history", StringComparison.OrdinalIgnoreCase))
            {
                queryMode = FailureQueryMode.History;
            }
            else if (!string.Equals(mode, "current", StringComparison.OrdinalIgnoreCase))
            {
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status400BadRequest,
                    "Invalid Failures Mode",
                    "mode must be 'current' or 'history'.");
            }
        }

        RunId? parsedRunId = null;
        if (!string.IsNullOrWhiteSpace(runId))
        {
            if (!RunId.TryParse(runId, CultureInfo.InvariantCulture, out RunId r))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "runId must be a positive decimal integer.");
            }

            parsedRunId = r;
        }

        FailuresCatalogQuery query = new(
            Mode: queryMode,
            AllowedTenantIds: allowedTenants,
            TenantId: tenantFilter,
            RunId: parsedRunId,
            SpiderId: string.IsNullOrWhiteSpace(spiderId) ? null : new SpiderId(spiderId.Trim()),
            BusinessKey: string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim(),
            EventKind: string.IsNullOrWhiteSpace(eventKind) ? null : eventKind.Trim(),
            FromUtc: fromUtc?.ToUniversalTime(),
            ToUtc: toUtc?.ToUniversalTime(),
            Cursor: string.IsNullOrWhiteSpace(cursor) ? null : cursor.Trim(),
            Limit: Math.Clamp(limit ?? 50, 1, 200),
            IncludeSummary: includeSummary ?? true);

        try
        {
            FailuresCatalogPage page = await openControlStore.QueryFailuresAsync(query, ct).ConfigureAwait(false);
            FailureCatalogEntryDto[] items = page.Items.Select(static f => new FailureCatalogEntryDto(
                f.FailureEventId,
                f.EventKind,
                f.TenantId.Value,
                f.RunId.ToString(),
                f.SpiderId.Value,
                f.SpiderVersion,
                f.TaskId.ToString(),
                f.AttemptEpoch.Value,
                f.WorkerId,
                f.WorkerIncarnation,
                f.BusinessKey,
                f.ErrorCategory,
                f.ErrorMessage,
                f.OccurredAtUtc,
                f.CurrentTaskState?.ToString())).ToArray();

            FailuresCountSummaryDto? sumDto = page.Summary is null
                ? null
                : new FailuresCountSummaryDto(
                    page.Summary.TotalCount,
                    page.Summary.AttemptFailedCount,
                    page.Summary.EnteredDeadCount);

            return Results.Ok(new FailuresCatalogPageDto(
                page.Mode.ToString().ToLowerInvariant(),
                items,
                page.NextCursor,
                page.HasMore,
                page.AsOfUtc,
                page.CoverageFromUtc,
                sumDto,
                page.Coverage));
        }
        catch (ArgumentException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Query Cursor", ex.Message);
        }
    }

    private static async Task<IResult> QueryPlansCatalogAsync(
        HttpContext ctx,
        string? tenantId,
        string? spiderId,
        bool? enabled,
        string? cursor,
        int? limit,
        ITriggerStore triggerStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:read") &&
            !caller.HasScope("plans:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:read permission.");
        }

        (IReadOnlyList<string>? allowedTenants, TenantId? tenantFilter, IResult? tenantErr) =
            ResolveTenantScope(caller, tenantId);
        if (tenantErr is not null)
        {
            return tenantErr;
        }

        PlansCatalogQuery query = new(
            AllowedTenantIds: allowedTenants,
            TenantId: tenantFilter,
            SpiderId: string.IsNullOrWhiteSpace(spiderId) ? null : new SpiderId(spiderId.Trim()),
            Enabled: enabled,
            Cursor: string.IsNullOrWhiteSpace(cursor) ? null : cursor.Trim(),
            Limit: Math.Clamp(limit ?? 50, 1, 200));

        try
        {
            PagedQueryResult<PlanCatalogEntry> page = await triggerStore.QueryPlansCatalogAsync(query, ct).ConfigureAwait(false);
            PlanCatalogItemDto[] items = page.Items.Select(static e => new PlanCatalogItemDto(
                e.Plan.PlanId,
                e.Plan.TenantId.Value,
                e.Plan.SolutionId?.Value ?? "default",
                e.Plan.SpiderId.Value,
                e.Plan.SpiderVersion?.Version,
                e.Plan.CronExpression,
                e.Plan.Interval.HasValue ? (long)e.Plan.Interval.Value.TotalMilliseconds : null,
                e.Plan.OneShotAtUtc,
                e.Plan.TimeZoneId,
                e.Plan.Enabled,
                e.Plan.MisfirePolicy.ToString(),
                e.Plan.OverlapPolicy.ToString(),
                e.Plan.ScheduleRevision,
                e.NextFireAtUtc,
                e.LastFireAtUtc,
                e.ActiveRunId?.ToString(),
                e.UpdatedAtUtc,
                e.LastStatus,
                e.LastReason,
                e.LastRunId?.ToString(),
                e.LastOccurrenceFiredAtUtc)).ToArray();

            return Results.Ok(new PlansCatalogPageDto(
                items,
                page.NextCursor,
                page.HasMore,
                DateTimeOffset.UtcNow));
        }
        catch (ArgumentException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Query Cursor", ex.Message);
        }
    }

    private static async Task<IResult> QueryPlanExecutionsAsync(
        HttpContext ctx,
        string id,
        DateTimeOffset? fromUtc,
        DateTimeOffset? toUtc,
        string? cursor,
        int? limit,
        ITriggerStore triggerStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:read") &&
            !caller.HasScope("plans:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:read permission.");
        }

        TenantId? ownerTenant = await triggerStore.GetPlanOwnerTenantAsync(id, ct).ConfigureAwait(false);
        if (ownerTenant.HasValue && !caller.CanAccessTenant(ownerTenant.Value))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Plan executions is forbidden.");
        }

        TriggerPlanStateRecord? plan = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        if (plan is null || !ownerTenant.HasValue)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plan Not Found", $"Plan '{id}' was not found.");
        }

        if (ownerTenant.Value != plan.Plan.TenantId || !caller.CanAccessTenant(plan.Plan.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Plan executions is forbidden.");
        }

        try
        {
            PagedQueryResult<PlanExecutionRecord> page = await triggerStore.QueryPlanExecutionsPagedAsync(
                id,
                fromUtc?.ToUniversalTime(),
                toUtc?.ToUniversalTime(),
                string.IsNullOrWhiteSpace(cursor) ? null : cursor.Trim(),
                Math.Clamp(limit ?? 50, 1, 200),
                ct).ConfigureAwait(false);

            PlanExecutionItemDto[] items = page.Items.Select(static r => new PlanExecutionItemDto(
                r.PlanId,
                r.FireId,
                r.ScheduledAtUtc,
                r.ActualTriggeredAtUtc,
                r.Status,
                r.Reason,
                r.RunId?.ToString(),
                r.ReplacedRunId?.ToString())).ToArray();

            return Results.Ok(new PlanExecutionsPageDto(
                id,
                items,
                page.NextCursor,
                page.HasMore,
                DateTimeOffset.UtcNow));
        }
        catch (ArgumentException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Query Cursor", ex.Message);
        }
    }

    private static async Task<IResult> GetResourcesSnapshotAsync(
        HttpContext ctx,
        string? scope,
        string? scopeId,
        string? tenantId,
        string? workerId,
        string? runId,
        string? stage,
        [Microsoft.AspNetCore.Mvc.FromServices] IResourceGovernor? resourceGovernor,
        [Microsoft.AspNetCore.Mvc.FromServices] IQuotaGrantAuthority? quotaAuthority,
        [Microsoft.AspNetCore.Mvc.FromServices] IBrowserSessionTracker? browserTracker,
        [Microsoft.AspNetCore.Mvc.FromServices] IOpenControlStore? openControlStore,
        [Microsoft.AspNetCore.Mvc.FromServices] MaguireServerOptions? serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("resources:read") &&
            !caller.HasScope("policies:read") &&
            !caller.HasScope("policies:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks resources:read permission.");
        }

        if (!string.IsNullOrWhiteSpace(tenantId) && !caller.CanAccessTenant(new TenantId(tenantId.Trim())))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot inspect another tenant's resource snapshot.");
        }

        ResourceScopeKind? scopeFilter = null;
        if (!string.IsNullOrWhiteSpace(scope))
        {
            if (!Enum.TryParse<ResourceScopeKind>(scope, ignoreCase: true, out ResourceScopeKind parsedScope) || !Enum.IsDefined(parsedScope))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Scope", $"Unknown resource scope '{scope}'.");
            }

            scopeFilter = parsedScope;
        }

        ResourceStageKind? stageFilter = null;
        if (!string.IsNullOrWhiteSpace(stage))
        {
            if (!Enum.TryParse<ResourceStageKind>(stage, ignoreCase: true, out ResourceStageKind parsedStage) || !Enum.IsDefined(parsedStage))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Stage", $"Unknown resource stage '{stage}'.");
            }

            stageFilter = parsedStage;
        }

        ResourceGovernorSnapshot? govSnap = null;
        string coverage = "complete";
        if (resourceGovernor is IResourceGovernorSnapshotProvider snapshotProvider)
        {
            govSnap = await snapshotProvider.GetSnapshotAsync(ct).ConfigureAwait(false);
            coverage = govSnap.Coverage;
        }
        else
        {
            coverage = "partial";
        }

        IReadOnlyList<ResourceScopeSnapshotEntry> rawScopes;
        if (govSnap is not null && govSnap.Scopes.Count > 0)
        {
            rawScopes = govSnap.Scopes;
        }
        else if (quotaAuthority is IQuotaScopeInspector inspector)
        {
            IReadOnlyList<QuotaScopeOccupancy> occs = await inspector.ListScopeOccupanciesAsync(scopeFilter, ct).ConfigureAwait(false);
            rawScopes = occs.Select(static o => new ResourceScopeSnapshotEntry(
                o.Scope.Kind,
                o.Scope.ScopeId,
                o.PolicyRevision.Value,
                o.MaxConcurrency,
                o.ActiveConcurrency + o.FrozenConcurrency,
                o.ActiveConcurrency,
                o.FrozenConcurrency,
                o.AvailableConcurrency,
                o.MaxRequestsPerSecond,
                o.AvailableRateTokens,
                o.MaxBufferedBytes,
                CurrentBufferedBytes: o.MaxBufferedBytes.HasValue ? 0 : null,
                o.EnforcementState.ToString(),
                o.AvailableConcurrency == 0 ? KnownWaitCondition.QuotaConcurrency : KnownWaitCondition.None,
                Waiters: null)).ToArray();
        }
        else
        {
            rawScopes = [];
        }

        string? trimmedScopeId = string.IsNullOrWhiteSpace(scopeId) ? null : scopeId.Trim();
        string? trimmedTenant = string.IsNullOrWhiteSpace(tenantId) ? null : tenantId.Trim();
        string? trimmedWorker = string.IsNullOrWhiteSpace(workerId) ? null : workerId.Trim();
        string? trimmedRun = string.IsNullOrWhiteSpace(runId) ? null : runId.Trim();

        List<ResourceScopeSnapshotDto> scopeDtos = [];
        foreach (ResourceScopeSnapshotEntry s in rawScopes)
        {
            if (scopeFilter.HasValue && s.ScopeKind != scopeFilter.Value)
            {
                continue;
            }

            if (trimmedScopeId is not null && !string.Equals(s.ScopeId, trimmedScopeId, StringComparison.Ordinal))
            {
                continue;
            }

            if (!IsScopeVisibleToCaller(caller, s.ScopeKind, s.ScopeId))
            {
                continue;
            }

            if (trimmedTenant is not null &&
                s.ScopeKind == ResourceScopeKind.Tenant &&
                !string.Equals(s.ScopeId, trimmedTenant, StringComparison.Ordinal))
            {
                continue;
            }

            if (trimmedWorker is not null &&
                s.ScopeKind == ResourceScopeKind.Worker &&
                !s.ScopeId.StartsWith("stage:", StringComparison.Ordinal) &&
                !string.Equals(s.ScopeId, trimmedWorker, StringComparison.Ordinal))
            {
                continue;
            }

            if (trimmedRun is not null &&
                s.ScopeKind == ResourceScopeKind.Run &&
                !string.Equals(s.ScopeId, trimmedRun, StringComparison.Ordinal) &&
                !s.ScopeId.EndsWith($":{trimmedRun}", StringComparison.Ordinal))
            {
                continue;
            }

            scopeDtos.Add(new ResourceScopeSnapshotDto(
                s.ScopeKind.ToString(),
                s.ScopeId,
                s.PolicyRevision,
                s.MaxConcurrency,
                s.GrantedConcurrency,
                s.InUseConcurrency,
                s.FrozenConcurrency,
                s.AvailableConcurrency,
                s.MaxRequestsPerSecond,
                s.AvailableRateTokens,
                s.MaxBufferedBytes,
                s.CurrentBufferedBytes,
                s.EnforcementState,
                s.PrimaryWaitCondition.ToString(),
                s.Waiters is null ? null : ToWaiterDto(s.Waiters)));
        }

        bool isAdmin = caller.IsOperatorAdmin;

        StageResourceSnapshotDto[] stageDtos = !isAdmin || govSnap is null
            ? []
            : govSnap.Stages
                .Where(s => !stageFilter.HasValue || s.Stage == stageFilter.Value)
                .Select(static s => new StageResourceSnapshotDto(
                    s.Stage.ToString(),
                    s.Limit,
                    s.InUse,
                    s.Available,
                    ToWaiterDto(s.Waiters)))
                .ToArray();

        BrowserSessionTrackerSnapshot? sessionSnap = govSnap?.BrowserSessions ?? browserTracker?.GetSnapshot();
        BrowserSessionSnapshotDto? sessionDto = null;
        if (sessionSnap is not null)
        {
            ActiveBrowserSessionDto[] filteredSessions = sessionSnap.Sessions
                .Where(s => isAdmin || (s.TenantId.HasValue && caller.CanAccessTenant(s.TenantId.Value)))
                .Where(s => trimmedTenant is null || (s.TenantId.HasValue && string.Equals(s.TenantId.Value.Value, trimmedTenant, StringComparison.Ordinal)))
                .Where(s => trimmedWorker is null || string.Equals(s.WorkerId.Value, trimmedWorker, StringComparison.Ordinal))
                .Where(s => trimmedRun is null || (s.RunId.HasValue && string.Equals(s.RunId.Value.ToString(), trimmedRun, StringComparison.Ordinal)))
                .Select(static s => new ActiveBrowserSessionDto(
                    s.SessionHandleId,
                    s.WorkerId.Value,
                    s.WorkerIncarnation,
                    s.TenantId?.Value,
                    s.RunId?.ToString(),
                    s.SpiderId?.Value,
                    s.StartedAtUtc))
                .ToArray();

            int visibleCount = isAdmin && trimmedTenant is null && trimmedWorker is null && trimmedRun is null
                ? sessionSnap.ActiveSessionCount
                : filteredSessions.Length;

            sessionDto = isAdmin
                ? new BrowserSessionSnapshotDto(
                    visibleCount,
                    filteredSessions,
                    sessionSnap.TotalCreatedCount,
                    sessionSnap.TotalCreateFailures,
                    sessionSnap.TotalCloseFailures,
                    sessionSnap.LastSanitizedCloseError,
                    sessionSnap.LastCloseErrorAtUtc)
                : new BrowserSessionSnapshotDto(
                    visibleCount,
                    filteredSessions,
                    TotalCreatedCount: 0,
                    TotalCreateFailures: 0,
                    TotalCloseFailures: 0,
                    LastSanitizedCloseError: null,
                    LastCloseErrorAtUtc: null);
        }

        long? totalHttpInUse = govSnap?.TotalHttpInUse;
        long? totalHttpWaiters = govSnap?.TotalHttpWaiters;
        long? currentBufferedBytes = govSnap?.CurrentWorkerBufferedBytes;
        long? maxBufferedBytes = govSnap?.MaxBufferedBytesPerWorker;
        WaiterMetricsDto? httpWaitersDto = govSnap?.HttpWaiters is not null ? ToWaiterDto(govSnap.HttpWaiters) : null;
        WaiterMetricsDto? byteWaitersDto = govSnap?.ByteWaiters is not null ? ToWaiterDto(govSnap.ByteWaiters) : null;
        List<WorkerResourceTelemetryDto>? workerTelemetryDtos = null;
        int? totalBrowserProcessCount = null;
        long? totalBrowserCrashRestartCount = null;
        int? totalDownloadsInUse = null;
        long? totalCgroupMemoryBytes = null;
        long? totalCgroupMemoryLimitBytes = null;
        long? totalChildProcessTreeRssBytes = null;

        if (isAdmin && openControlStore is not null)
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            TimeSpan staleThreshold = serverOptions?.WorkerStaleThreshold ?? TimeSpan.FromSeconds(15);
            IReadOnlyList<WorkerNodeRecord> registeredWorkers = await openControlStore.ListWorkersAsync(ct).ConfigureAwait(false);
            List<WorkerNodeRecord> candidateWorkers = registeredWorkers
                .Where(w => trimmedWorker is null || string.Equals(w.WorkerId.Value, trimmedWorker, StringComparison.Ordinal))
                .ToList();

            bool isSplitApiNode = serverOptions?.Role == MaguireHostRole.Api;
            string? localWorkerId = govSnap?.WorkerId?.Value;
            bool hasRemoteWorkers = candidateWorkers.Any(w =>
                w.State is not WorkerState.Offline and not WorkerState.Expired &&
                (isSplitApiNode || !string.Equals(w.WorkerId.Value, localWorkerId, StringComparison.Ordinal)));

            if (candidateWorkers.Count > 0)
            {
                workerTelemetryDtos = [];
                int freshWorkerCount = 0;
                int nonOfflineCount = 0;
                bool anyStaleOrMissingTelemetry = false;

                long aggHttpInUse = 0;
                long aggBufferedBytes = 0;
                long aggMaxBufferedBytes = 0;
                bool anyMaxBuffered = false;
                int aggBrowserActiveSessions = 0;
                int aggBrowserProcessCount = 0;
                bool anyBrowserProc = false;
                long aggBrowserCrashRestarts = 0;
                bool anyBrowserCrash = false;
                int aggDownloads = 0;
                long aggCgroupBytes = 0;
                bool anyCgroupBytes = false;
                long aggCgroupLimit = 0;
                bool anyCgroupLimit = false;
                long aggChildRss = 0;
                bool anyChildRss = false;

                long aggHttpWaitCurrent = 0, aggHttpWaitTotal = 0;
                double aggHttpWaitMs = 0.0;
                KnownWaitCondition aggHttpLastCond = KnownWaitCondition.None;
                bool anyHttpWaiter = false;

                long aggByteWaitCurrent = 0, aggByteWaitTotal = 0;
                double aggByteWaitMs = 0.0;
                KnownWaitCondition aggByteLastCond = KnownWaitCondition.None;
                bool anyByteWaiter = false;

                Dictionary<ResourceStageKind, (int Limit, bool HasLimit, int InUse, long WaitCur, long WaitTot, double WaitMs, KnownWaitCondition LastCond)> aggStages = new();

                foreach (WorkerNodeRecord w in candidateWorkers)
                {
                    bool isStale = IsWorkerStale(w, now, staleThreshold);
                    bool isTelemetryStale = IsWorkerTelemetryStale(w, now, staleThreshold);
                    bool isUnavailable = isStale || isTelemetryStale;
                    WorkerTelemetryReport? report = ParseTelemetryReport(w.ActivityJson, w.Incarnation);
                    if (w.State is not WorkerState.Offline and not WorkerState.Expired)
                    {
                        nonOfflineCount++;
                        if (isUnavailable || report is null)
                        {
                            anyStaleOrMissingTelemetry = true;
                        }
                    }

                    int activeBrowsers = isUnavailable || report is null ? 0 : (report.BrowserActiveSessions ?? report.ActiveBrowserSessions);
                    int activeDownloads = isUnavailable || report is null ? 0 : (report.DownloadsInUse ?? report.ActiveDownloads);
                    long? wCgroup = report?.CgroupMemoryBytes ?? report?.ProcessSample?.CgroupMemoryBytes;
                    long? wCgroupLimit = report?.CgroupMemoryLimitBytes ?? report?.ProcessSample?.CgroupMemoryLimitBytes;
                    long? wChildRss = report?.ChildProcessTreeRssBytes ?? report?.ProcessSample?.ChildProcessTreeRssBytes;

                    workerTelemetryDtos.Add(new WorkerResourceTelemetryDto(
                        w.WorkerId.Value,
                        w.Incarnation,
                        w.State.ToString(),
                        isStale,
                        w.LastSeenUtc,
                        w.TelemetryUpdatedAtUtc,
                        isUnavailable ? 0 : report?.HttpInUse,
                        isUnavailable ? 0 : report?.BrowserSlotsInUse,
                        activeBrowsers,
                        isUnavailable ? 0 : report?.BrowserProcessCount,
                        report?.BrowserCrashRestartCount,
                        activeDownloads,
                        isUnavailable ? 0 : report?.CurrentWorkerBufferedBytes,
                        report?.MaxBufferedBytesPerWorker,
                        isUnavailable || report?.HttpWaiters is null ? null : ToWaiterDto(report.HttpWaiters),
                        isUnavailable || report?.ByteWaiters is null ? null : ToWaiterDto(report.ByteWaiters),
                        report?.PrimaryWaitCondition?.ToString(),
                        isUnavailable ? null : wCgroup,
                        isUnavailable ? null : wCgroupLimit,
                        isUnavailable ? null : wChildRss,
                        IsTelemetryStale: isTelemetryStale));

                    if (isUnavailable || report is null)
                    {
                        continue;
                    }

                    freshWorkerCount++;
                    aggHttpInUse += report.HttpInUse ?? report.Activities.Sum(static a => a.Executing);
                    aggBufferedBytes += report.CurrentWorkerBufferedBytes ?? 0;
                    if (report.MaxBufferedBytesPerWorker is long maxB)
                    {
                        aggMaxBufferedBytes += maxB;
                        anyMaxBuffered = true;
                    }

                    aggBrowserActiveSessions += activeBrowsers;
                    aggDownloads += activeDownloads;
                    if (report.BrowserProcessCount is int bpc)
                    {
                        aggBrowserProcessCount += bpc;
                        anyBrowserProc = true;
                    }

                    if (report.BrowserCrashRestartCount is long bcr)
                    {
                        aggBrowserCrashRestarts += bcr;
                        anyBrowserCrash = true;
                    }

                    if (wCgroup is long cg)
                    {
                        aggCgroupBytes += cg;
                        anyCgroupBytes = true;
                    }

                    if (wCgroupLimit is long cgl)
                    {
                        aggCgroupLimit += cgl;
                        anyCgroupLimit = true;
                    }

                    if (wChildRss is long crss)
                    {
                        aggChildRss += crss;
                        anyChildRss = true;
                    }

                    if (report.HttpWaiters is { } hw)
                    {
                        anyHttpWaiter = true;
                        aggHttpWaitCurrent += hw.CurrentWaiting;
                        aggHttpWaitTotal += hw.TotalWaitCount;
                        aggHttpWaitMs += hw.CumulativeWaitMs;
                        if (aggHttpLastCond == KnownWaitCondition.None && hw.LastWaitCondition != KnownWaitCondition.None)
                        {
                            aggHttpLastCond = hw.LastWaitCondition;
                        }
                    }

                    if (report.ByteWaiters is { } bw)
                    {
                        anyByteWaiter = true;
                        aggByteWaitCurrent += bw.CurrentWaiting;
                        aggByteWaitTotal += bw.TotalWaitCount;
                        aggByteWaitMs += bw.CumulativeWaitMs;
                        if (aggByteLastCond == KnownWaitCondition.None && bw.LastWaitCondition != KnownWaitCondition.None)
                        {
                            aggByteLastCond = bw.LastWaitCondition;
                        }
                    }

                    if (report.StageSnapshots is { Count: > 0 })
                    {
                        foreach (StageResourceSnapshot st in report.StageSnapshots)
                        {
                            if (!aggStages.TryGetValue(st.Stage, out var cur))
                            {
                                cur = (0, false, 0, 0, 0, 0.0, KnownWaitCondition.None);
                            }

                            int nextLim = st.Limit.HasValue ? cur.Limit + st.Limit.Value : cur.Limit;
                            bool hasLim = cur.HasLimit || st.Limit.HasValue;
                            KnownWaitCondition cond = cur.LastCond != KnownWaitCondition.None ? cur.LastCond : st.Waiters.LastWaitCondition;
                            aggStages[st.Stage] = (
                                nextLim,
                                hasLim,
                                cur.InUse + st.InUse,
                                cur.WaitCur + st.Waiters.CurrentWaiting,
                                cur.WaitTot + st.Waiters.TotalWaitCount,
                                cur.WaitMs + st.Waiters.CumulativeWaitMs,
                                cond);
                        }
                    }
                    else if (report.BrowserSlotsInUse is int browserSlots)
                    {
                        if (!aggStages.TryGetValue(ResourceStageKind.Browser, out var cur))
                        {
                            cur = (0, false, 0, 0, 0, 0.0, KnownWaitCondition.None);
                        }

                        aggStages[ResourceStageKind.Browser] = (
                            cur.Limit,
                            cur.HasLimit,
                            cur.InUse + browserSlots,
                            cur.WaitCur,
                            cur.WaitTot,
                            cur.WaitMs,
                            cur.LastCond);
                    }
                }

                if (freshWorkerCount > 0)
                {
                    totalDownloadsInUse = aggDownloads;
                    if (anyBrowserProc)
                    {
                        totalBrowserProcessCount = aggBrowserProcessCount;
                    }

                    if (anyBrowserCrash)
                    {
                        totalBrowserCrashRestartCount = aggBrowserCrashRestarts;
                    }

                    if (anyCgroupBytes)
                    {
                        totalCgroupMemoryBytes = aggCgroupBytes;
                    }

                    if (anyCgroupLimit)
                    {
                        totalCgroupMemoryLimitBytes = aggCgroupLimit;
                    }

                    if (anyChildRss)
                    {
                        totalChildProcessTreeRssBytes = aggChildRss;
                    }
                }

                if (isSplitApiNode || hasRemoteWorkers)
                {
                    if (anyStaleOrMissingTelemetry || (isSplitApiNode && (nonOfflineCount == 0 || freshWorkerCount == 0)))
                    {
                        coverage = "partial";
                    }

                    if (freshWorkerCount > 0)
                    {
                        totalHttpInUse = aggHttpInUse;
                        currentBufferedBytes = aggBufferedBytes;
                        if (anyMaxBuffered)
                        {
                            maxBufferedBytes = aggMaxBufferedBytes;
                        }

                        if (anyHttpWaiter)
                        {
                            totalHttpWaiters = aggHttpWaitCurrent;
                            httpWaitersDto = new WaiterMetricsDto(aggHttpWaitCurrent, aggHttpWaitTotal, aggHttpWaitMs, aggHttpLastCond.ToString());
                        }

                        if (anyByteWaiter)
                        {
                            byteWaitersDto = new WaiterMetricsDto(aggByteWaitCurrent, aggByteWaitTotal, aggByteWaitMs, aggByteLastCond.ToString());
                        }

                        if (aggStages.Count > 0)
                        {
                            stageDtos = aggStages
                                .Where(kv => !stageFilter.HasValue || kv.Key == stageFilter.Value)
                                .OrderBy(static kv => (int)kv.Key)
                                .Select(static kv =>
                                {
                                    int? lim = kv.Value.HasLimit ? kv.Value.Limit : null;
                                    int? avail = lim.HasValue ? Math.Max(0, lim.Value - kv.Value.InUse) : null;
                                    return new StageResourceSnapshotDto(
                                        kv.Key.ToString(),
                                        lim,
                                        kv.Value.InUse,
                                        avail,
                                        new WaiterMetricsDto(kv.Value.WaitCur, kv.Value.WaitTot, kv.Value.WaitMs, kv.Value.LastCond.ToString()));
                                })
                                .ToArray();
                        }

                        if (isSplitApiNode || (sessionDto is null || aggBrowserActiveSessions > sessionDto.ActiveSessionCount))
                        {
                            sessionDto = new BrowserSessionSnapshotDto(
                                aggBrowserActiveSessions,
                                sessionDto?.Sessions ?? [],
                                sessionDto?.TotalCreatedCount ?? 0,
                                sessionDto?.TotalCreateFailures ?? 0,
                                sessionDto?.TotalCloseFailures ?? 0,
                                sessionDto?.LastSanitizedCloseError,
                                sessionDto?.LastCloseErrorAtUtc);
                        }
                    }
                }
            }
            else if (isSplitApiNode)
            {
                coverage = "partial";
            }
        }

        return Results.Ok(new ResourcesSnapshotDto(
            govSnap?.AsOfUtc ?? DateTimeOffset.UtcNow,
            coverage,
            isAdmin ? govSnap?.WorkerId?.Value : null,
            isAdmin ? govSnap?.WorkerIncarnation : null,
            isAdmin ? maxBufferedBytes : null,
            isAdmin ? currentBufferedBytes : null,
            isAdmin ? govSnap?.CachedUnusedCredits : null,
            isAdmin ? totalHttpInUse : null,
            isAdmin ? totalHttpWaiters : null,
            scopeDtos,
            stageDtos,
            sessionDto,
            isAdmin ? httpWaitersDto : null,
            isAdmin ? byteWaitersDto : null,
            isAdmin ? workerTelemetryDtos : null,
            isAdmin ? totalBrowserProcessCount : null,
            isAdmin ? totalBrowserCrashRestartCount : null,
            isAdmin ? totalDownloadsInUse : null,
            isAdmin ? totalCgroupMemoryBytes : null,
            isAdmin ? totalCgroupMemoryLimitBytes : null,
            isAdmin ? totalChildProcessTreeRssBytes : null));
    }

    private static async Task<IResult> GetWorkerActivityAsync(
        HttpContext ctx,
        string id,
        string? stage,
        string? spiderId,
        IOpenControlStore openControlStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.IsOperatorAdmin && !caller.HasScope("cluster:read") && !caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Inspecting cluster worker activity requires operator admin or cluster:read permission.");
        }

        WorkerNodeRecord? worker = await openControlStore.GetWorkerAsync(new WorkerId(id.Trim()), ct).ConfigureAwait(false);
        if (worker is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Worker Not Found", $"Worker '{id}' was not found.");
        }

        DateTimeOffset now = DateTimeOffset.UtcNow;
        bool isStale = IsWorkerStale(worker, now, serverOptions.WorkerStaleThreshold);
        bool isTelemetryStale = IsWorkerTelemetryStale(worker, now, serverOptions.WorkerStaleThreshold);
        bool isUnavailable = isStale || isTelemetryStale;
        WorkerTelemetryReport? report = ParseTelemetryReport(worker.ActivityJson, worker.Incarnation);
        string coverage = isUnavailable || report is null ? "partial" : "complete";

        WorkerActivityRowDto[] rows = FilterActivityRows(report, caller, runIdFilter: null, stage, spiderId);
        WorkerPluginStatusDto[] plugins = report is null
            ? []
            : report.Plugins.Select(static p => new WorkerPluginStatusDto(
                p.PackageId,
                p.Version,
                p.ContentHash,
                p.SpiderIds,
                p.State.ToString(),
                p.SanitizedError,
                p.ConfirmedAtUtc)).ToArray();

        int totalLeased = isUnavailable ? 0 : rows.Sum(static r => r.LeasedPending);
        int totalExecuting = isUnavailable ? 0 : rows.Sum(static r => r.Executing);
        int activeBrowsers = isUnavailable || report is null
            ? 0
            : (caller.IsOperatorAdmin && string.IsNullOrWhiteSpace(stage) && string.IsNullOrWhiteSpace(spiderId)
                ? report.ActiveBrowserSessions
                : rows.Sum(static r => r.ActiveBrowserSessions));
        int activeDownloads = isUnavailable || report is null
            ? 0
            : (caller.IsOperatorAdmin && string.IsNullOrWhiteSpace(stage) && string.IsNullOrWhiteSpace(spiderId)
                ? report.ActiveDownloads
                : rows.Sum(static r => r.ActiveDownloads));

        return Results.Ok(new WorkerActivityResponseDto(
            worker.WorkerId.Value,
            worker.Incarnation,
            worker.State.ToString(),
            isStale,
            worker.LastSeenUtc,
            worker.TelemetryUpdatedAtUtc,
            worker.TelemetrySequence,
            coverage,
            totalLeased,
            totalExecuting,
            activeBrowsers,
            activeDownloads,
            rows,
            plugins,
            report?.ProcessSample,
            report?.VolumeSample,
            report?.HardwareSample,
            HttpInUse: isUnavailable ? 0 : report?.HttpInUse,
            BrowserSlotsInUse: isUnavailable ? 0 : report?.BrowserSlotsInUse,
            BrowserProcessCount: isUnavailable ? 0 : report?.BrowserProcessCount,
            BrowserCrashRestartCount: report?.BrowserCrashRestartCount,
            CurrentWorkerBufferedBytes: isUnavailable ? 0 : report?.CurrentWorkerBufferedBytes,
            MaxBufferedBytesPerWorker: report?.MaxBufferedBytesPerWorker,
            HttpWaiters: isUnavailable || report?.HttpWaiters is null ? null : ToWaiterDto(report.HttpWaiters),
            ByteWaiters: isUnavailable || report?.ByteWaiters is null ? null : ToWaiterDto(report.ByteWaiters),
            PrimaryWaitCondition: report?.PrimaryWaitCondition?.ToString(),
            CgroupMemoryBytes: isUnavailable ? null : (report?.CgroupMemoryBytes ?? report?.ProcessSample?.CgroupMemoryBytes),
            CgroupMemoryLimitBytes: isUnavailable ? null : (report?.CgroupMemoryLimitBytes ?? report?.ProcessSample?.CgroupMemoryLimitBytes),
            ChildProcessTreeRssBytes: isUnavailable ? null : (report?.ChildProcessTreeRssBytes ?? report?.ProcessSample?.ChildProcessTreeRssBytes),
            IsTelemetryStale: isTelemetryStale,
            HostRole: report?.HostRole,
            WorkerConcurrency: report?.WorkerConcurrency));
    }

    private static async Task<IResult> GetRunWorkersAsync(
        HttpContext ctx,
        string id,
        string? stage,
        string? spiderId,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run worker activity is forbidden.");
        }

        DateTimeOffset now = DateTimeOffset.UtcNow;
        IReadOnlyList<WorkerNodeRecord> workers = await openControlStore.ListWorkersAsync(ct).ConfigureAwait(false);
        List<RunWorkerContributionDto> contributions = [];
        bool anyPartial = false;
        int totalLeased = 0;
        int totalExecuting = 0;
        int totalBrowsers = 0;
        int totalDownloads = 0;

        foreach (WorkerNodeRecord worker in workers)
        {
            bool isStale = IsWorkerStale(worker, now, serverOptions.WorkerStaleThreshold);
            WorkerTelemetryReport? report = ParseTelemetryReport(worker.ActivityJson, worker.Incarnation);
            if (isStale || report is null)
            {
                anyPartial = true;
            }

            WorkerActivityRowDto[] rows = FilterActivityRows(report, caller, runId.Value, stage, spiderId);
            if (rows.Length == 0)
            {
                continue;
            }

            int leased = isStale ? 0 : rows.Sum(static r => r.LeasedPending);
            int executing = isStale ? 0 : rows.Sum(static r => r.Executing);
            int browsers = isStale ? 0 : rows.Sum(static r => r.ActiveBrowserSessions);
            int downloads = isStale ? 0 : rows.Sum(static r => r.ActiveDownloads);
            DateTimeOffset? lastAct = rows.Length > 0 ? rows.Max(static r => r.LastActivityAtUtc) : null;

            totalLeased += leased;
            totalExecuting += executing;
            totalBrowsers += browsers;
            totalDownloads += downloads;

            contributions.Add(new RunWorkerContributionDto(
                worker.WorkerId.Value,
                worker.Incarnation,
                worker.State.ToString(),
                isStale,
                worker.LastSeenUtc,
                worker.TelemetryUpdatedAtUtc,
                leased,
                executing,
                browsers,
                downloads,
                lastAct,
                rows));
        }

        return Results.Ok(new RunWorkersResponseDto(
            run.RunId.ToString(),
            now,
            anyPartial ? "partial" : "complete",
            totalLeased,
            totalExecuting,
            totalBrowsers,
            totalDownloads,
            contributions));
    }

    private static async Task<IResult> GetRunAssetsAsync(
        HttpContext ctx,
        string id,
        string? cursor,
        int? limit,
        IRunStore runStore,
        IAssetCatalogStore assetCatalogStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("assets:read") && !caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks assets:read or runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run assets is forbidden.");
        }

        long? cursorRefId = null;
        if (!string.IsNullOrWhiteSpace(cursor))
        {
            if (!long.TryParse(cursor, NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsedCursor) || parsedCursor < 0)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Cursor", "Asset cursor must be a non-negative integer.");
            }

            cursorRefId = parsedCursor;
        }

        RunAssetsPage page = await assetCatalogStore
            .QueryRunAssetsPagedAsync(run.TenantId, runId, cursorRefId, Math.Clamp(limit ?? 50, 1, 200), ct)
            .ConfigureAwait(false);

        RunAssetReferenceDto[] items = page.Items.Select(static a => new RunAssetReferenceDto(
            a.ReferenceId,
            a.RunId.ToString(),
            a.TaskId?.ToString(),
            a.BusinessKey,
            a.SafeFileName,
            a.ContentType,
            a.LengthBytes,
            a.Sha256Digest.Value,
            a.CreatedAtUtc,
            a.AvailabilityState)).ToArray();

        return Results.Ok(new RunAssetsPageDto(
            run.RunId.ToString(),
            items,
            page.NextCursor?.ToString(CultureInfo.InvariantCulture),
            page.HasMore,
            page.TotalReferenceCount,
            page.DistinctObjectCount));
    }

    private static async Task<IResult> StreamRunAssetContentAsync(
        HttpContext ctx,
        string id,
        long referenceId,
        IRunStore runStore,
        IAssetCatalogStore assetCatalogStore,
        IObjectStore objectStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("assets:read") && !caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks assets:read or runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's asset is forbidden.");
        }

        ResolvedRunAssetReadDescriptor? descriptor = await assetCatalogStore
            .ResolveRunAssetForReadAsync(run.TenantId, runId, referenceId, ct)
            .ConfigureAwait(false);
        if (descriptor is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Asset Not Found", $"Asset reference '{referenceId}' was not found in Run '{id}'.");
        }

        ObjectMetadata? head = await objectStore
            .HeadAsync(descriptor.ObjectRef.Bucket, descriptor.ObjectRef.Key, ct)
            .ConfigureAwait(false);
        if (head is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Asset Content Unavailable", "Referenced asset payload is no longer available.");
        }

        string safeName = AssetFileNameSanitizer.DeriveSafeFileName(descriptor.SafeFileName, sourceUri: null, descriptor.ReferenceId);
        string contentType = string.IsNullOrWhiteSpace(descriptor.ContentType) ? "application/octet-stream" : descriptor.ContentType;
        long length = Math.Max(0L, head.LengthBytes);

        ctx.Response.Headers["X-Content-Type-Options"] = "nosniff";
        ctx.Response.Headers.ContentDisposition = $"attachment; filename=\"{SanitizeHeaderFileName(safeName)}\"; filename*=UTF-8''{Uri.EscapeDataString(safeName)}";
        if (length > 0)
        {
            ctx.Response.ContentLength = length;
        }

        Stream readStream;
        try
        {
            readStream = await objectStore
                .OpenReadAsync(descriptor.ObjectRef.Bucket, descriptor.ObjectRef.Key, ct)
                .ConfigureAwait(false);
        }
        catch (FileNotFoundException)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Asset Content Unavailable", "Referenced asset payload is no longer available.");
        }

        return Results.Stream(readStream, contentType, fileDownloadName: null, lastModified: descriptor.CreatedAtUtc, enableRangeProcessing: false);
    }

    private static async Task<IResult> UploadSpiderPackageAsync(
        HttpContext ctx,
        AuthoritativePluginRegistry registry,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:write permission.");
        }

        if (!serverOptions.EnablePackageUploads)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Package Uploads Disabled", "Streaming package uploads are disabled on this host.");
        }

        long maxUploadBytes = Math.Max(1024L, serverOptions.MaxPackageUploadBytes);
        if (ctx.Request.ContentLength is long contentLength && contentLength > maxUploadBytes + (1024 * 1024))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status413PayloadTooLarge,
                "Package Too Large",
                $"Upload payload exceeds maximum permitted size of {maxUploadBytes} bytes.");
        }

        string stagingRoot = Path.Combine(serverOptions.PackagesRoot, ".upload-staging");
        Directory.CreateDirectory(stagingRoot);
        string tempArchivePath = Path.Combine(stagingRoot, $"upload-{Guid.NewGuid():N}.spider");

        bool activate = false;
        if (bool.TryParse(ctx.Request.Query["activate"].FirstOrDefault(), out bool qActivate))
        {
            activate = qActivate;
        }

        string? activationModeRaw = ctx.Request.Query["activationMode"].FirstOrDefault();

        try
        {
            bool receivedFile = false;
            if (ctx.Request.HasFormContentType)
            {
                long maxMultipartBytes = maxUploadBytes + (256 * 1024);
                IHttpMaxRequestBodySizeFeature? bodyLimitFeature = ctx.Features.Get<IHttpMaxRequestBodySizeFeature>();
                if (bodyLimitFeature is { IsReadOnly: false })
                {
                    bodyLimitFeature.MaxRequestBodySize = maxMultipartBytes;
                }

                FormOptions formOptions = new()
                {
                    MultipartBodyLengthLimit = maxMultipartBytes,
                    BufferBodyLengthLimit = maxMultipartBytes,
                    MemoryBufferThreshold = 64 * 1024,
                    ValueCountLimit = 64,
                };
                FormFeature formFeature = new(ctx.Request, formOptions);
                IFormCollection form;
                try
                {
                    form = await formFeature.ReadFormAsync(ct).ConfigureAwait(false);
                }
                catch (InvalidDataException ex) when (
                    ex.Message.Contains("limit", StringComparison.OrdinalIgnoreCase) ||
                    ex.Message.Contains("length", StringComparison.OrdinalIgnoreCase))
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status413PayloadTooLarge,
                        "Package Too Large",
                        $"Uploaded multipart payload exceeds maximum permitted size of {maxUploadBytes} bytes.");
                }
                catch (BadHttpRequestException ex) when (ex.StatusCode == StatusCodes.Status413PayloadTooLarge)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status413PayloadTooLarge,
                        "Package Too Large",
                        $"Uploaded multipart payload exceeds maximum permitted size of {maxUploadBytes} bytes.");
                }

                IFormFile? file = form.Files.Count > 0 ? form.Files[0] : null;
                if (file is null)
                {
                    return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Missing Package File", "Multipart upload must contain a single .spider file.");
                }

                if (form.Files.Count > 1)
                {
                    return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Multiple Files Not Supported", "Upload exactly one .spider archive per request.");
                }

                if (file.Length > maxUploadBytes)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status413PayloadTooLarge,
                        "Package Too Large",
                        $"Uploaded file exceeds maximum permitted size of {maxUploadBytes} bytes.");
                }

                if (form.TryGetValue("activate", out Microsoft.Extensions.Primitives.StringValues formAct) &&
                    bool.TryParse(formAct.FirstOrDefault(), out bool parsedFormAct))
                {
                    activate = parsedFormAct;
                }

                if (form.TryGetValue("activationMode", out Microsoft.Extensions.Primitives.StringValues formMode) &&
                    !string.IsNullOrWhiteSpace(formMode.FirstOrDefault()))
                {
                    activationModeRaw = formMode.FirstOrDefault();
                }

                await using Stream srcStream = file.OpenReadStream();
                bool withinLimit = await CopyStreamBoundedAsync(srcStream, tempArchivePath, maxUploadBytes, ct).ConfigureAwait(false);
                if (!withinLimit)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status413PayloadTooLarge,
                        "Package Too Large",
                        $"Uploaded file exceeds maximum permitted size of {maxUploadBytes} bytes.");
                }

                receivedFile = true;
            }
            else
            {
                bool withinLimit = await CopyStreamBoundedAsync(ctx.Request.Body, tempArchivePath, maxUploadBytes, ct).ConfigureAwait(false);
                if (!withinLimit)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status413PayloadTooLarge,
                        "Package Too Large",
                        $"Upload payload exceeds maximum permitted size of {maxUploadBytes} bytes.");
                }

                receivedFile = new FileInfo(tempArchivePath).Length > 0;
            }

            if (!receivedFile)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Empty Upload", "Uploaded package stream is empty.");
            }

            // Pre-extraction zip-bomb verification against declared entry counts & uncompressed byte ceiling.
            SpiderPackageSecurityOptions secOpts = new();
            (bool zipSafe, string? zipError) = ValidateArchivePreExtraction(tempArchivePath, secOpts);
            if (!zipSafe)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Spider Package", zipError!);
            }

            PluginActivationMode mode = Enum.TryParse<PluginActivationMode>(activationModeRaw, ignoreCase: true, out PluginActivationMode parsedMode)
                ? parsedMode
                : PluginActivationMode.GracefulDrain;

            PluginVersionRecord installed = await registry.InstallAndLoadAsync(
                tempArchivePath,
                serverOptions.PackagesRoot,
                activate: activate,
                activationMode: mode,
                ct).ConfigureAwait(false);

            return Results.Created($"/v1/spiders/{installed.VersionId.PackageId}", MaguireOpenControlExtensions.ToSpiderDto(installed));
        }
        catch (SpiderPackageValidationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Spider Package", ex.Message);
        }
        catch (InvalidDataException)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Spider Package", "Uploaded file is not a valid .spider ZIP archive.");
        }
        catch (PluginDuplicateVersionException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Package Version Conflict", ex.Message);
        }
        catch (PluginVersionConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Version Conflict", ex.Message);
        }
        finally
        {
            try
            {
                if (File.Exists(tempArchivePath))
                {
                    File.Delete(tempArchivePath);
                }
            }
            catch
            {
            }
        }
    }

    private static async ValueTask<bool> CopyStreamBoundedAsync(
        Stream source,
        string destinationPath,
        long maxBytes,
        CancellationToken ct)
    {
        await using FileStream dest = new(destinationPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, useAsync: true);
        byte[] buffer = new byte[64 * 1024];
        long total = 0;

        while (true)
        {
            int read = await source.ReadAsync(buffer, ct).ConfigureAwait(false);
            if (read == 0)
            {
                return true;
            }

            total += read;
            if (total > maxBytes)
            {
                return false;
            }

            await dest.WriteAsync(buffer.AsMemory(0, read), ct).ConfigureAwait(false);
        }
    }

    private static (bool Safe, string? Error) ValidateArchivePreExtraction(string archivePath, SpiderPackageSecurityOptions options)
    {
        try
        {
            using FileStream fs = File.OpenRead(archivePath);
            using ZipArchive zip = new(fs, ZipArchiveMode.Read, leaveOpen: false);
            if (zip.Entries.Count > options.MaxEntryCount)
            {
                return (false, $"Package exceeds MaxEntryCount ({options.MaxEntryCount}).");
            }

            long totalDeclaredBytes = 0;
            int count = 0;
            HashSet<string> seenPaths = new(StringComparer.OrdinalIgnoreCase);

            foreach (ZipArchiveEntry entry in zip.Entries)
            {
                // Increment BEFORE skipping directory entries to defeat directory-entry ZIP bombs.
                count++;
                if (count > options.MaxEntryCount)
                {
                    return (false, $"Package exceeds MaxEntryCount ({options.MaxEntryCount}).");
                }

                if (SpiderPackagePathValidator.IsUnixSymlink(entry))
                {
                    return (false, $"Archive entry '{entry.FullName}' is a Unix symlink, which is forbidden.");
                }

                if (SpiderPackagePathValidator.IsRootDirectoryEntry(entry.FullName))
                {
                    return (false, $"Archive contains illegal root directory entry '{entry.FullName}'.");
                }

                if (entry.FullName.EndsWith('/') || entry.FullName.EndsWith('\\'))
                {
                    string trimmedDir = entry.FullName.TrimEnd('/', '\\');
                    if (!string.IsNullOrEmpty(trimmedDir))
                    {
                        _ = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(trimmedDir);
                    }

                    continue;
                }

                string normalized = SpiderPackagePathValidator.NormalizeAndValidateRelativePath(entry.FullName);
                if (!seenPaths.Add(normalized))
                {
                    return (false, $"Archive contains case-colliding or duplicate entry '{normalized}'.");
                }

                long len = entry.Length;
                if (len < 0 || len > options.MaxEntryBytes)
                {
                    return (false, $"Archive entry exceeds MaxEntryBytes ({options.MaxEntryBytes}).");
                }

                totalDeclaredBytes += len;
                if (totalDeclaredBytes > options.MaxUncompressedBytes)
                {
                    return (false, $"Archive exceeds MaxUncompressedBytes ({options.MaxUncompressedBytes}).");
                }
            }

            return (true, null);
        }
        catch (SpiderPackageValidationException ex)
        {
            return (false, ex.Message);
        }
        catch (InvalidDataException)
        {
            return (false, "Uploaded file is not a valid .spider ZIP archive.");
        }
    }

    private static (IReadOnlyList<string>? AllowedTenants, TenantId? TenantFilter, IResult? Error) ResolveTenantScope(
        CallerPrincipal caller,
        string? requestedTenantId)
    {
        if (!string.IsNullOrWhiteSpace(requestedTenantId))
        {
            TenantId tid = new(requestedTenantId.Trim());
            if (!caller.CanAccessTenant(tid))
            {
                return (null, null, MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot query resources belonging to another tenant."));
            }

            return (caller.IsOperatorAdmin ? null : [caller.TenantId.Value], tid, null);
        }

        return (caller.IsOperatorAdmin ? null : [caller.TenantId.Value], null, null);
    }

    private static bool TryParseRunStates(string? raw, out IReadOnlyList<RunState>? states, out string? error)
    {
        states = null;
        error = null;
        string[]? parts = SplitCsvValues(raw);
        if (parts is null || parts.Length == 0)
        {
            return true;
        }

        List<RunState> parsed = new(parts.Length);
        foreach (string part in parts)
        {
            if (!Enum.TryParse<RunState>(part, ignoreCase: true, out RunState st) || !Enum.IsDefined(st))
            {
                error = $"Unknown Run state '{part}'.";
                return false;
            }

            parsed.Add(st);
        }

        states = parsed;
        return true;
    }

    private static string[]? SplitCsvValues(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return null;
        }

        string[] parts = raw.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        return parts.Length == 0 ? null : parts;
    }

    private static bool IsScopeVisibleToCaller(CallerPrincipal caller, ResourceScopeKind kind, string scopeId)
    {
        if (caller.IsOperatorAdmin)
        {
            return true;
        }

        return kind switch
        {
            ResourceScopeKind.Global => true,
            ResourceScopeKind.Tenant => string.Equals(scopeId, caller.TenantId.Value, StringComparison.Ordinal),
            ResourceScopeKind.Solution or ResourceScopeKind.Spider or ResourceScopeKind.Run or
            ResourceScopeKind.Source or ResourceScopeKind.Domain or ResourceScopeKind.Ip or ResourceScopeKind.Worker =>
                scopeId.StartsWith($"tenant:{caller.TenantId.Value}:", StringComparison.Ordinal),
            _ => false,
        };
    }

    private static WaiterMetricsDto ToWaiterDto(WaiterMetricsSnapshot snap) =>
        new(snap.CurrentWaiting, snap.TotalWaitCount, snap.CumulativeWaitMs, snap.LastWaitCondition.ToString());

    private static bool IsWorkerStale(WorkerNodeRecord worker, DateTimeOffset utcNow, TimeSpan staleThreshold) =>
        worker.State is WorkerState.Expired or WorkerState.Offline ||
        (utcNow - worker.LastSeenUtc.ToUniversalTime()) > staleThreshold;

    private static bool IsWorkerTelemetryStale(WorkerNodeRecord worker, DateTimeOffset utcNow, TimeSpan staleThreshold) =>
        worker.TelemetryUpdatedAtUtc is null ||
        (utcNow - worker.TelemetryUpdatedAtUtc.Value.ToUniversalTime()) > staleThreshold;

    private static WorkerTelemetryReport? ParseTelemetryReport(string? activityJson, long expectedIncarnation)
    {
        if (string.IsNullOrWhiteSpace(activityJson))
        {
            return null;
        }

        try
        {
            WorkerTelemetryReport? report = JsonSerializer.Deserialize<WorkerTelemetryReport>(activityJson, JsonOptions);
            if (report is null || report.Incarnation != expectedIncarnation)
            {
                return null;
            }

            return report;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static WorkerActivityRowDto[] FilterActivityRows(
        WorkerTelemetryReport? report,
        CallerPrincipal caller,
        long? runIdFilter,
        string? stageFilter,
        string? spiderIdFilter)
    {
        if (report is null || report.Activities.Count == 0)
        {
            return [];
        }

        string? stage = string.IsNullOrWhiteSpace(stageFilter) ? null : stageFilter.Trim();
        string? spider = string.IsNullOrWhiteSpace(spiderIdFilter) ? null : spiderIdFilter.Trim();

        return report.Activities
            .Where(a => caller.CanAccessTenant(new TenantId(a.TenantId)))
            .Where(a => !runIdFilter.HasValue || a.RunId == runIdFilter.Value)
            .Where(a => stage is null || string.Equals(a.Stage, stage, StringComparison.OrdinalIgnoreCase))
            .Where(a => spider is null || string.Equals(a.SpiderId, spider, StringComparison.Ordinal))
            .Select(static a => new WorkerActivityRowDto(
                a.RunId.ToString(CultureInfo.InvariantCulture),
                a.TenantId,
                a.SpiderId,
                a.SpiderVersion,
                a.Stage,
                a.LeasedPending,
                a.Executing,
                a.ActiveBrowserSessions,
                a.ActiveDownloads,
                a.LastActivityAtUtc))
            .ToArray();
    }

    private static string SanitizeHeaderFileName(string safeName)
    {
        Span<char> buf = stackalloc char[Math.Min(safeName.Length, 128)];
        int len = 0;
        foreach (char c in safeName)
        {
            if (len >= buf.Length)
            {
                break;
            }

            if (c >= 0x20 && c <= 0x7E && c is not '"' and not '\\' and not ';')
            {
                buf[len++] = c;
            }
            else if (c != '\r' && c != '\n')
            {
                buf[len++] = '_';
            }
        }

        return len == 0 ? "asset" : new string(buf[..len]);
    }

    private static async Task<IResult> GetRunWaitAgeHistogramAsync(
        HttpContext ctx,
        string id,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write") &&
            !caller.HasScope("cluster:read") &&
            !caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read or cluster:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run wait-age histogram is forbidden.");
        }

        WaitAgeHistogramSnapshot snap = await openControlStore.QueryWaitAgeHistogramAsync(
            new WaitAgeHistogramQuery(
                AllowedTenantIds: caller.IsOperatorAdmin ? null : [caller.TenantId.Value],
                TenantId: run.TenantId,
                RunId: runId),
            ct).ConfigureAwait(false);

        return Results.Ok(ToWaitAgeHistogramDto(snap));
    }

    private static async Task<IResult> GetClusterWaitAgeHistogramAsync(
        HttpContext ctx,
        string? tenantId,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.IsOperatorAdmin &&
            !caller.HasScope("cluster:read") &&
            !caller.HasScope("cluster:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks cluster:read or runs:read permission.");
        }

        (IReadOnlyList<string>? allowedTenants, TenantId? tenantFilter, IResult? tenantErr) =
            ResolveTenantScope(caller, tenantId);
        if (tenantErr is not null)
        {
            return tenantErr;
        }

        WaitAgeHistogramSnapshot snap = await openControlStore.QueryWaitAgeHistogramAsync(
            new WaitAgeHistogramQuery(allowedTenants, tenantFilter, RunId: null),
            ct).ConfigureAwait(false);

        return Results.Ok(ToWaitAgeHistogramDto(snap));
    }

    private static async Task<IResult> GetClusterPluginsMatrixAsync(
        HttpContext ctx,
        IPluginRegistryStore pluginStore,
        IOpenControlStore openControlStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.IsOperatorAdmin &&
            !caller.HasScope("spiders:read") &&
            !caller.HasScope("spiders:write") &&
            !caller.HasScope("cluster:read") &&
            !caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:read or cluster:read permission.");
        }

        DateTimeOffset now = DateTimeOffset.UtcNow;
        IReadOnlyList<PluginVersionRecord> registered = await pluginStore
            .ListVersionsAsync(packageId: null, includeDevSessions: false, ct)
            .ConfigureAwait(false);
        IReadOnlyList<WorkerNodeRecord> workers = await openControlStore
            .ListWorkersAsync(ct)
            .ConfigureAwait(false);

        bool anyPartial = false;
        List<ClusterPluginMatrixWorkerDto> workerDtos = new(workers.Count);
        Dictionary<string, Dictionary<string, WorkerPluginStatusDto>> pluginsByWorker = new(StringComparer.Ordinal);

        foreach (WorkerNodeRecord worker in workers)
        {
            bool isStale = IsWorkerStale(worker, now, serverOptions.WorkerStaleThreshold);
            bool isTelemetryStale = IsWorkerTelemetryStale(worker, now, serverOptions.WorkerStaleThreshold);
            bool isUnavailable = isStale || isTelemetryStale;
            WorkerTelemetryReport? report = ParseTelemetryReport(worker.ActivityJson, worker.Incarnation);
            if (worker.State is not WorkerState.Offline and not WorkerState.Expired && (isUnavailable || report is null))
            {
                anyPartial = true;
            }

            List<WorkerPluginStatusDto> workerPlugins = [];
            Dictionary<string, WorkerPluginStatusDto> byKey = new(StringComparer.Ordinal);

            if (report is not null && report.Plugins.Count > 0)
            {
                foreach (WorkerPluginStatusRecord p in report.Plugins)
                {
                    WorkerPluginStatusDto dto = new(
                        p.PackageId,
                        p.Version,
                        p.ContentHash,
                        p.SpiderIds,
                        p.State.ToString(),
                        p.SanitizedError,
                        p.ConfirmedAtUtc);
                    workerPlugins.Add(dto);
                    byKey[$"{p.PackageId}@{p.Version}#{p.ContentHash}"] = dto;
                }
            }
            else if (!string.IsNullOrWhiteSpace(worker.PluginVersionsJson))
            {
                try
                {
                    using JsonDocument doc = JsonDocument.Parse(worker.PluginVersionsJson);
                    if (doc.RootElement.ValueKind == JsonValueKind.Array)
                    {
                        foreach (JsonElement el in doc.RootElement.EnumerateArray())
                        {
                            if (el.ValueKind == JsonValueKind.String &&
                                TryParsePluginVersionKey(el.GetString(), out string pkg, out string ver, out string hash))
                            {
                                WorkerPluginStatusDto dto = new(
                                    pkg,
                                    ver,
                                    hash,
                                    [],
                                    PluginLifecycleState.Loaded.ToString(),
                                    null,
                                    worker.LastSeenUtc);
                                workerPlugins.Add(dto);
                                byKey[$"{pkg}@{ver}#{hash}"] = dto;
                            }
                        }
                    }
                }
                catch (JsonException)
                {
                }
            }

            pluginsByWorker[worker.WorkerId.Value] = byKey;
            workerDtos.Add(new ClusterPluginMatrixWorkerDto(
                worker.WorkerId.Value,
                worker.Incarnation,
                worker.Zone,
                worker.State.ToString(),
                isStale,
                worker.LastSeenUtc,
                worker.TelemetryUpdatedAtUtc,
                workerPlugins,
                IsTelemetryStale: isTelemetryStale));
        }

        List<ClusterPluginMatrixRowDto> versionRows = new(registered.Count);
        foreach (PluginVersionRecord v in registered)
        {
            string key = $"{v.VersionId.PackageId}@{v.VersionId.Version}#{v.VersionId.ContentHash}";
            int loadedCount = 0;
            int activeCount = 0;
            int failedCount = 0;
            int missingCount = 0;
            List<ClusterPluginWorkerCellDto> cells = new(workerDtos.Count);

            foreach (ClusterPluginMatrixWorkerDto w in workerDtos)
            {
                bool workerFresh = !w.IsStale && !w.IsTelemetryStale;
                if (pluginsByWorker.TryGetValue(w.WorkerId, out Dictionary<string, WorkerPluginStatusDto>? map) &&
                    map.TryGetValue(key, out WorkerPluginStatusDto? status))
                {
                    if (workerFresh)
                    {
                        if (string.Equals(status.State, nameof(PluginLifecycleState.Active), StringComparison.OrdinalIgnoreCase))
                        {
                            activeCount++;
                            loadedCount++;
                        }
                        else if (string.Equals(status.State, nameof(PluginLifecycleState.Loaded), StringComparison.OrdinalIgnoreCase) ||
                                 string.Equals(status.State, nameof(PluginLifecycleState.Draining), StringComparison.OrdinalIgnoreCase))
                        {
                            loadedCount++;
                        }
                        else if (string.Equals(status.State, nameof(PluginLifecycleState.UnloadFailed), StringComparison.OrdinalIgnoreCase) ||
                                 string.Equals(status.State, nameof(PluginLifecycleState.LoadFailed), StringComparison.OrdinalIgnoreCase) ||
                                 string.Equals(status.State, nameof(PluginLifecycleState.ValidationFailed), StringComparison.OrdinalIgnoreCase))
                        {
                            failedCount++;
                        }
                    }

                    cells.Add(new ClusterPluginWorkerCellDto(
                        w.WorkerId,
                        w.Incarnation,
                        w.State,
                        w.IsStale,
                        status.State,
                        status.SanitizedError,
                        status.ConfirmedAtUtc,
                        IsTelemetryStale: w.IsTelemetryStale));
                }
                else
                {
                    if (workerFresh)
                    {
                        missingCount++;
                    }

                    cells.Add(new ClusterPluginWorkerCellDto(
                        w.WorkerId,
                        w.Incarnation,
                        w.State,
                        w.IsStale,
                        "NotLoaded",
                        null,
                        null,
                        IsTelemetryStale: w.IsTelemetryStale));
                }
            }

            versionRows.Add(new ClusterPluginMatrixRowDto(
                v.VersionId.PackageId,
                v.VersionId.Version,
                v.VersionId.ContentHash,
                v.SpiderIds.Select(static s => s.Value).ToArray(),
                v.State.ToString(),
                v.IsDefaultActive,
                v.Revision,
                loadedCount,
                activeCount,
                failedCount,
                missingCount,
                cells));
        }

        return Results.Ok(new ClusterPluginsMatrixDto(
            now,
            anyPartial ? "partial" : "complete",
            workerDtos,
            versionRows));
    }

    private static async Task<IResult> GetRunOutputsSummaryAsync(
        HttpContext ctx,
        string id,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run output summary is forbidden.");
        }

        OutputsSummarySnapshot snap = await openControlStore.QueryOutputsSummaryAsync(
            new OutputsSummaryQuery(
                AllowedTenantIds: caller.IsOperatorAdmin ? null : [caller.TenantId.Value],
                TenantId: run.TenantId,
                RunId: runId),
            ct).ConfigureAwait(false);

        return Results.Ok(ToOutputsSummaryDto(snap));
    }

    private static async Task<IResult> GetOutputsSummaryAsync(
        HttpContext ctx,
        string? tenantId,
        string? spiderId,
        DateTimeOffset? fromUtc,
        DateTimeOffset? toUtc,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        (IReadOnlyList<string>? allowedTenants, TenantId? tenantFilter, IResult? tenantErr) =
            ResolveTenantScope(caller, tenantId);
        if (tenantErr is not null)
        {
            return tenantErr;
        }

        OutputsSummarySnapshot snap = await openControlStore.QueryOutputsSummaryAsync(
            new OutputsSummaryQuery(
                AllowedTenantIds: allowedTenants,
                TenantId: tenantFilter,
                RunId: null,
                SpiderId: string.IsNullOrWhiteSpace(spiderId) ? null : new SpiderId(spiderId.Trim()),
                FromUtc: fromUtc?.ToUniversalTime(),
                ToUtc: toUtc?.ToUniversalTime()),
            ct).ConfigureAwait(false);

        return Results.Ok(ToOutputsSummaryDto(snap));
    }

    private static WaitAgeHistogramDto ToWaitAgeHistogramDto(WaitAgeHistogramSnapshot snap) =>
        new(
            snap.RunId?.ToString(),
            snap.AsOfUtc,
            snap.TotalWaiting,
            snap.ReadyCount,
            snap.RetryWaitCount,
            snap.OldestWaitingMs,
            snap.Buckets.Select(static b => new WaitAgeBucketDto(
                b.Label,
                b.LowerBoundMs,
                b.UpperBoundMs,
                b.Count,
                b.ReadyCount,
                b.RetryWaitCount)).ToArray());

    private static OutputsSummaryDto ToOutputsSummaryDto(OutputsSummarySnapshot snap) =>
        new(
            snap.RunId?.ToString(),
            snap.AsOfUtc,
            snap.ValidRecordCount,
            snap.TotalJsonBytes,
            snap.BySchemaId.Select(static s => new OutputSchemaSummaryDto(s.SchemaId, s.RecordCount, s.TotalJsonBytes)).ToArray(),
            snap.FileReferenceCount,
            snap.DistinctObjectCount,
            snap.TotalLogicalBytes,
            snap.DeduplicatedPhysicalBytes,
            snap.DedupSavingsBytes,
            snap.ByContentType.Select(static c => new OutputContentTypeSummaryDto(
                c.ContentType,
                c.FileReferenceCount,
                c.DistinctObjectCount,
                c.TotalLogicalBytes,
                c.DeduplicatedPhysicalBytes)).ToArray());

    private static bool TryParsePluginVersionKey(string? raw, out string packageId, out string version, out string contentHash)
    {
        packageId = string.Empty;
        version = string.Empty;
        contentHash = string.Empty;
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }

        int at = raw.IndexOf('@', StringComparison.Ordinal);
        int hash = raw.IndexOf('#', at + 1);
        if (at <= 0 || hash <= at + 1 || hash >= raw.Length - 1)
        {
            return false;
        }

        packageId = raw[..at];
        version = raw[(at + 1)..hash];
        contentHash = raw[(hash + 1)..];
        return true;
    }
}
