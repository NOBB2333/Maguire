using System.Collections.Concurrent;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Maguire.Hosting.Api;

/// <summary>
/// DTO describing a lightweight HTTP/HTTPS exchange summary returned by list endpoints.
/// </summary>
internal sealed record HttpExchangeSummaryDto(
    long ExchangeId,
    string TenantId,
    string RunId,
    string TaskId,
    long AttemptEpoch,
    short HopIndex,
    string WorkerId,
    long WorkerIncarnation,
    string WorkerHost,
    string? WorkerIp,
    int PartitionId,
    string Scheme,
    string Method,
    string Url,
    string OriginHost,
    string? FinalUrl,
    string? RemoteIp,
    string? ProtocolVersion,
    string? RequestContentType,
    long RequestBytes,
    bool HasRequestBody,
    bool RequestBodyTruncated,
    string? RequestBodyPreview,
    int? StatusCode,
    string? ResponseContentType,
    long ResponseBytes,
    bool HasResponseBody,
    bool ResponseBodyTruncated,
    string? ResponseBodyPreview,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    double? AdmissionWaitMs,
    double? ConnectHeadersMs,
    double? BodyReadMs,
    double DurationMs,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// DTO returned by <c>GET /v1/runs/{runId}/requests</c>.
/// </summary>
internal sealed record RunRequestsPageDto(
    string RunId,
    long TotalCount,
    IReadOnlyList<HttpExchangeSummaryDto> Items);

/// <summary>
/// DTO returned by <c>GET /v1/requests/{exchangeId}</c> and <c>GET /v1/tasks/{taskId}/requests</c>.
/// </summary>
internal sealed record HttpExchangeDetailDto(
    long ExchangeId,
    string TenantId,
    string RunId,
    string TaskId,
    long AttemptEpoch,
    short HopIndex,
    string WorkerId,
    long WorkerIncarnation,
    string WorkerHost,
    string? WorkerIp,
    int PartitionId,
    string Scheme,
    string Method,
    string Url,
    string OriginHost,
    string? FinalUrl,
    string? RemoteIp,
    string? ProtocolVersion,
    IReadOnlyDictionary<string, string[]> RequestHeaders,
    string? RequestContentType,
    long RequestBytes,
    string? RequestBody,
    bool RequestBodyTruncated,
    int? StatusCode,
    IReadOnlyDictionary<string, string[]>? ResponseHeaders,
    string? ResponseContentType,
    long ResponseBytes,
    string? ResponseBody,
    bool ResponseBodyTruncated,
    DateTimeOffset StartedAtUtc,
    DateTimeOffset CompletedAtUtc,
    double? AdmissionWaitMs,
    double? ConnectHeadersMs,
    double? BodyReadMs,
    double DurationMs,
    string? ErrorCategory,
    string? ErrorMessage,
    DateTimeOffset ExpiresAtUtc);

/// <summary>
/// DTO describing a dynamic business column inside dataset responses.
/// </summary>
internal sealed record DatasetColumnDto(
    string Name,
    string SourceName,
    string DataType,
    string? Label = null,
    string? Description = null,
    IReadOnlyDictionary<string, string>? ValueMap = null);

/// <summary>
/// DTO describing physical database overview and aggregate dataset storage metrics.
/// </summary>
internal sealed record DatasetDatabaseInfoDto(
    string Engine,
    string DatabaseName,
    string SchemaName,
    string? ServerVersion,
    long DatabaseSizeBytes,
    long DatasetsTotalSizeBytes,
    int TableCount,
    long TotalRowCount);

/// <summary>
/// DTO returned inside <c>GET /v1/datasets</c>.
/// </summary>
internal sealed record DatasetRegistryDto(
    string TenantId,
    string SchemaId,
    string TableName,
    string? SpiderId,
    string DisplayName,
    IReadOnlyList<DatasetColumnDto> Columns,
    long RowCount,
    string? LatestRunId,
    DateTimeOffset? LatestCollectedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    string? PackageId = null,
    long TotalSizeBytes = 0,
    long TableSizeBytes = 0,
    long IndexSizeBytes = 0,
    int ColumnCount = 0,
    string? Description = null);

/// <summary>
/// DTO returned by <c>GET /v1/datasets</c>.
/// </summary>
internal sealed record DatasetsOverviewDto(
    DatasetDatabaseInfoDto Database,
    IReadOnlyList<DatasetRegistryDto> Items);

/// <summary>
/// DTO describing a single column inside a physical data dictionary export.
/// </summary>
internal sealed record DatasetDictionaryColumnDto(
    string Name,
    string SourceName,
    string DataType,
    string Category,
    bool Nullable,
    string Description,
    string? Label = null,
    IReadOnlyDictionary<string, string>? ValueMap = null);

/// <summary>
/// DTO describing a single physical dataset table inside a data dictionary export.
/// </summary>
internal sealed record DatasetDictionaryTableDto(
    string TenantId,
    string SchemaId,
    string TableName,
    string DisplayName,
    string? SpiderId,
    string? PackageId,
    long RowCount,
    long TotalSizeBytes,
    long TableSizeBytes,
    long IndexSizeBytes,
    int ColumnCount,
    string? LatestRunId,
    DateTimeOffset? LatestCollectedAtUtc,
    DateTimeOffset UpdatedAtUtc,
    IReadOnlyList<DatasetDictionaryColumnDto> Columns,
    string? Description = null);

/// <summary>
/// DTO describing the filter scope applied to a data dictionary export.
/// </summary>
internal sealed record DatasetDictionaryScopeDto(
    string? TenantId,
    string? SpiderId,
    string? PackageId,
    string? SchemaId);

/// <summary>
/// DTO returned by <c>GET /v1/datasets/dictionary?format=json</c>.
/// </summary>
internal sealed record DatasetDictionaryResponseDto(
    DatasetDatabaseInfoDto Database,
    DatasetDictionaryScopeDto Scope,
    DateTimeOffset GeneratedAtUtc,
    IReadOnlyList<DatasetDictionaryTableDto> Tables);

/// <summary>
/// DTO describing a single row inside <c>GET /v1/datasets/{schemaId}/records</c>.
/// </summary>
internal sealed record DatasetRecordItemDto(
    long ResultId,
    string RunId,
    string TaskId,
    long AttemptEpoch,
    long? ExchangeId,
    string? BusinessKey,
    DateTimeOffset CollectedAtUtc,
    IReadOnlyDictionary<string, object?> Fields,
    JsonElement RawPayload);

/// <summary>
/// DTO returned by <c>GET /v1/datasets/{schemaId}/records</c>.
/// </summary>
internal sealed record DatasetRecordsPageDto(
    string SchemaId,
    string TableName,
    string? SpiderId,
    IReadOnlyList<DatasetColumnDto> Columns,
    long TotalCount,
    IReadOnlyList<DatasetRecordItemDto> Items,
    string? DisplayName = null,
    string? Description = null);

internal static class MaguireDatasetAndTraceEndpoints
{
    private static readonly SemaphoreSlim BackfillGate = new(1, 1);
    private static readonly ConditionalWeakTable<IDatasetStore, StrongBox<int>> BackfillFlags = new();
    private static readonly ConcurrentDictionary<string, string> AppliedCommentVersions = new(StringComparer.OrdinalIgnoreCase);

    public static void MapDatasetAndTraceEndpoints(RouteGroupBuilder v1)
    {
        // Schema V13: Unified HTTP/HTTPS Request & Response Trace endpoints (runs:read)
        v1.MapGet("/runs/{runId}/requests", GetRunRequestsAsync);
        v1.MapGet("/tasks/{taskId}/requests", GetTaskRequestsAsync);
        v1.MapGet("/requests/{exchangeId:long}", GetRequestDetailAsync);

        // Schema V13: Per-Schema Physical Dataset endpoints (results:read)
        v1.MapGet("/datasets", ListDatasetsAsync);
        v1.MapGet("/datasets/dictionary", ExportDatasetDictionaryAsync);
        v1.MapGet("/datasets/{schemaId}/records", GetDatasetRecordsAsync);
        v1.MapGet("/datasets/{schemaId}/export", ExportDatasetAsync);

        // Spider Package embedded documentation endpoints (spiders:read | spiders:write | runs:read)
        v1.MapGet("/spiders/{packageId}/versions/{version}/docs", GetSpiderVersionDocsAsync);
        v1.MapGet("/spiders/{packageId}/versions/{version}/docs/file", GetSpiderVersionDocFileAsync);
    }

    private static async Task<IResult> GetRunRequestsAsync(
        HttpContext ctx,
        string runId,
        string? statusClass,
        int? statusCode,
        string? method,
        string? workerId,
        string? taskId,
        string? q,
        int? limit,
        int? offset,
        IRunStore runStore,
        CancellationToken ct)
    {
        IHttpExchangeStore? exchangeStore = ctx.RequestServices.GetService<IHttpExchangeStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (exchangeStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "HTTP exchange tracing store is not configured.");
        }

        if (!RunId.TryParse(runId, CultureInfo.InvariantCulture, out RunId parsedRunId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "runId must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(parsedRunId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Run '{runId}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's run requests is forbidden.");
        }

        long? parsedTaskId = null;
        if (!string.IsNullOrWhiteSpace(taskId))
        {
            if (!long.TryParse(taskId, NumberStyles.Integer, CultureInfo.InvariantCulture, out long tid) || tid <= 0)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Task ID", "taskId must be a positive decimal integer.");
            }

            parsedTaskId = tid;
        }

        HttpExchangeQuery query = new(
            RunId: parsedRunId.Value,
            TaskId: parsedTaskId,
            AllowedTenantIds: caller.IsOperatorAdmin ? null : [caller.TenantId.Value],
            StatusClass: statusClass,
            StatusCode: statusCode,
            Method: method,
            WorkerId: workerId,
            Query: q,
            Limit: Math.Clamp(limit ?? 50, 1, 200),
            Offset: Math.Max(0, offset ?? 0));

        HttpExchangePage page = await exchangeStore.QueryRunExchangesAsync(query, ct).ConfigureAwait(false);
        return Results.Ok(new RunRequestsPageDto(
            parsedRunId.ToString(),
            page.TotalCount,
            page.Items.Select(ToSummaryDto).ToArray()));
    }

    private static async Task<IResult> GetTaskRequestsAsync(
        HttpContext ctx,
        string taskId,
        IFrontierStore frontierStore,
        IRunStore runStore,
        CancellationToken ct)
    {
        IHttpExchangeStore? exchangeStore = ctx.RequestServices.GetService<IHttpExchangeStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (exchangeStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "HTTP exchange tracing store is not configured.");
        }

        if (!GlobalTaskId.TryParse(taskId, CultureInfo.InvariantCulture, out GlobalTaskId parsedTaskId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Task ID", "taskId must be a positive decimal integer.");
        }

        TaskQueryRecord? task = await frontierStore.QueryTaskAsync(parsedTaskId, ct).ConfigureAwait(false);
        if (task is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Task '{taskId}' was not found.");
        }

        RunRecord? run = await runStore.GetRunAsync(task.RunId, ct).ConfigureAwait(false);
        if (run is null || !caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's task requests is forbidden.");
        }

        IReadOnlyList<string>? allowedTenants = caller.IsOperatorAdmin ? null : [caller.TenantId.Value];
        IReadOnlyList<HttpExchangeRecord> rows = await exchangeStore.QueryTaskExchangesAsync(parsedTaskId.Value, allowedTenants, ct).ConfigureAwait(false);
        return Results.Ok(rows.Select(ToDetailDto).ToArray());
    }

    private static async Task<IResult> GetRequestDetailAsync(
        HttpContext ctx,
        long exchangeId,
        CancellationToken ct)
    {
        IHttpExchangeStore? exchangeStore = ctx.RequestServices.GetService<IHttpExchangeStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (exchangeStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "HTTP exchange tracing store is not configured.");
        }

        // First look up unfiltered so we can return 403 on cross-tenant access vs 404 when truly missing.
        HttpExchangeRecord? record = await exchangeStore.GetExchangeAsync(exchangeId, allowedTenantIds: null, ct).ConfigureAwait(false);
        if (record is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"HTTP exchange '{exchangeId}' was not found.");
        }

        if (!caller.CanAccessTenant(new TenantId(record.TenantId)))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's HTTP exchange is forbidden.");
        }

        return Results.Ok(ToDetailDto(record));
    }

    private static readonly DatasetDictionaryColumnDto[] FixedProvenanceDictionaryColumns =
    [
        new("result_id", "result_id", "BIGINT PK", "provenance", false, "结果记录主键 ID（唯一且单调递增） / Unique monotonic result primary key"),
        new("tenant_id", "tenant_id", "TEXT", "provenance", false, "租户隔离标识 / Tenant identifier"),
        new("run_id", "run_id", "BIGINT", "provenance", false, "所属运行任务 ID（关联 runtime.run） / Owning run ID"),
        new("task_id", "task_id", "BIGINT", "provenance", false, "产出该结果的子任务 ID（关联 runtime.task） / Producing task ID"),
        new("attempt_epoch", "attempt_epoch", "BIGINT", "provenance", false, "任务执行尝试纪元号 / Task execution attempt epoch"),
        new("exchange_id", "exchange_id", "BIGINT", "provenance", true, "关联的 HTTP/HTTPS 抓包追踪 ID（关联 runtime.http_exchange） / Linked HTTP exchange trace ID"),
        new("business_key", "business_key", "TEXT", "provenance", true, "业务主键（用于 latestOnly 去重与检索） / Business deduplication key"),
        new("collected_at_utc", "collected_at_utc", "TIMESTAMPTZ", "provenance", false, "数据采集时间（UTC） / Collection timestamp in UTC"),
        new("raw_payload", "raw_payload", "JSONB", "provenance", false, "原始采集 JSON 载荷（完整无损备份） / Original lossless JSON payload"),
    ];

    private static async Task<IResult> ListDatasetsAsync(
        HttpContext ctx,
        string? tenantId,
        string? spiderId,
        string? packageId,
        CancellationToken ct)
    {
        IDatasetStore? datasetStore = ctx.RequestServices.GetService<IDatasetStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("results:read") && !caller.HasScope("results:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks results:read permission.");
        }

        if (datasetStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "Dataset store is not configured.");
        }

        string? tenantFilter = null;
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            string trimmed = tenantId.Trim();
            if (!caller.CanAccessTenant(new TenantId(trimmed)))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's datasets is forbidden.");
            }

            tenantFilter = trimmed;
        }

        // One-time lazy backfill if dataset_registry is empty while runtime.result may contain pre-V13 rows.
        await EnsureBackfilledOnceAsync(datasetStore, ct).ConfigureAwait(false);

        IReadOnlyList<string>? allowedTenants = caller.IsOperatorAdmin ? null : [caller.TenantId.Value];
        DatasetDatabaseInfo dbInfo = await datasetStore.GetDatabaseInfoAsync(allowedTenants, tenantFilter, ct).ConfigureAwait(false);
        IReadOnlyList<DatasetRegistryEntry> entries = await datasetStore.ListDatasetsAsync(allowedTenants, tenantFilter, ct).ConfigureAwait(false);
        IReadOnlyList<DatasetRegistryEntry> filtered = FilterDatasets(entries, spiderId, packageId, schemaId: null);
        IReadOnlyList<DatasetRegistryEntry> enriched = await EnrichDatasetsAsync(ctx, datasetStore, filtered, ct).ConfigureAwait(false);

        return Results.Ok(new DatasetsOverviewDto(
            ToDatabaseInfoDto(dbInfo),
            enriched.Select(ToDatasetRegistryDto).ToArray()));
    }

    private static async Task ExportDatasetDictionaryAsync(
        HttpContext ctx,
        string? tenantId,
        string? spiderId,
        string? packageId,
        string? schemaId,
        string? format,
        CancellationToken ct)
    {
        IDatasetStore? datasetStore = ctx.RequestServices.GetService<IDatasetStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("results:read") && !caller.HasScope("results:write"))
        {
            await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks results:read permission.").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        if (datasetStore is null)
        {
            await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "Dataset store is not configured.").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        string? tenantFilter = null;
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            string trimmed = tenantId.Trim();
            if (!caller.CanAccessTenant(new TenantId(trimmed)))
            {
                await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's datasets is forbidden.").ExecuteAsync(ctx).ConfigureAwait(false);
                return;
            }

            tenantFilter = trimmed;
        }

        string effectiveFormat = string.IsNullOrWhiteSpace(format) ? "markdown" : format.Trim().ToLowerInvariant();
        if (effectiveFormat == "md")
        {
            effectiveFormat = "markdown";
        }

        if (effectiveFormat is not ("markdown" or "csv" or "json"))
        {
            await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Format", "format must be 'markdown', 'csv', or 'json'.").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        await EnsureBackfilledOnceAsync(datasetStore, ct).ConfigureAwait(false);

        string? spiderFilter = string.IsNullOrWhiteSpace(spiderId) ? null : spiderId.Trim();
        string? packageFilter = string.IsNullOrWhiteSpace(packageId) ? null : packageId.Trim();
        string? schemaFilter = string.IsNullOrWhiteSpace(schemaId) ? null : schemaId.Trim();

        IReadOnlyList<string>? allowedTenants = caller.IsOperatorAdmin ? null : [caller.TenantId.Value];
        DatasetDatabaseInfo dbInfo = await datasetStore.GetDatabaseInfoAsync(allowedTenants, tenantFilter, ct).ConfigureAwait(false);
        IReadOnlyList<DatasetRegistryEntry> entries = await datasetStore.ListDatasetsAsync(allowedTenants, tenantFilter, ct).ConfigureAwait(false);
        IReadOnlyList<DatasetRegistryEntry> filtered = FilterDatasets(entries, spiderFilter, packageFilter, schemaFilter);
        IReadOnlyList<DatasetRegistryEntry> enriched = await EnrichDatasetsAsync(ctx, datasetStore, filtered, ct).ConfigureAwait(false);

        DateTimeOffset generatedAtUtc = DateTimeOffset.UtcNow;
        DatasetDictionaryTableDto[] tables = enriched.Select(BuildDictionaryTable).ToArray();
        DatasetDictionaryScopeDto scope = new(tenantFilter, spiderFilter, packageFilter, schemaFilter);
        DatasetDictionaryResponseDto responseDto = new(ToDatabaseInfoDto(dbInfo), scope, generatedAtUtc, tables);
        string scopeSlug = BuildDictionaryScopeSlug(schemaFilter, spiderFilter, packageFilter);

        if (effectiveFormat == "json")
        {
            ctx.Response.ContentType = "application/json; charset=utf-8";
            await Results.Ok(responseDto).ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        if (effectiveFormat == "csv")
        {
            ctx.Response.ContentType = "text/csv; charset=utf-8";
            ctx.Response.Headers.ContentDisposition = $"attachment; filename=\"maguire-dictionary-{scopeSlug}.csv\"";

            await using StreamWriter csvWriter = new(ctx.Response.Body, new UTF8Encoding(encoderShouldEmitUTF8Identifier: true), leaveOpen: true);
            await csvWriter.WriteLineAsync("table_name,display_name,spider_id,package_id,row_count,total_size_bytes,column_name,source_field,data_type,category,nullable,description,label,value_map".AsMemory(), ct).ConfigureAwait(false);

            foreach (DatasetDictionaryTableDto table in tables)
            {
                foreach (DatasetDictionaryColumnDto col in table.Columns)
                {
                    StringBuilder row = new();
                    row.Append(DatasetNaming.CsvEscape(table.TableName)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(table.DisplayName)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(table.SpiderId)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(table.PackageId)).Append(',');
                    row.Append(table.RowCount.ToString(CultureInfo.InvariantCulture)).Append(',');
                    row.Append(table.TotalSizeBytes.ToString(CultureInfo.InvariantCulture)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(col.Name)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(col.SourceName)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(col.DataType)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(col.Category)).Append(',');
                    row.Append(col.Nullable ? "true" : "false").Append(',');
                    row.Append(DatasetNaming.CsvEscape(col.Description)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(col.Label)).Append(',');
                    row.Append(DatasetNaming.CsvEscape(SpiderPackageMetadataProvider.FormatValueMap(col.ValueMap)));
                    await csvWriter.WriteLineAsync(row.ToString().AsMemory(), ct).ConfigureAwait(false);
                }
            }

            await csvWriter.FlushAsync(ct).ConfigureAwait(false);
            return;
        }

        // Markdown format
        ctx.Response.ContentType = "text/markdown; charset=utf-8";
        ctx.Response.Headers.ContentDisposition = $"attachment; filename=\"maguire-dictionary-{scopeSlug}.md\"";
        string markdown = RenderDictionaryMarkdown(responseDto, scopeSlug);
        await using StreamWriter mdWriter = new(ctx.Response.Body, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false), leaveOpen: true);
        await mdWriter.WriteAsync(markdown.AsMemory(), ct).ConfigureAwait(false);
        await mdWriter.FlushAsync(ct).ConfigureAwait(false);
    }

    private static IReadOnlyList<DatasetRegistryEntry> FilterDatasets(
        IReadOnlyList<DatasetRegistryEntry> entries,
        string? spiderId,
        string? packageId,
        string? schemaId)
    {
        IEnumerable<DatasetRegistryEntry> query = entries;
        if (!string.IsNullOrWhiteSpace(spiderId))
        {
            string s = spiderId.Trim();
            query = query.Where(e => string.Equals(e.SpiderId, s, StringComparison.OrdinalIgnoreCase));
        }

        if (!string.IsNullOrWhiteSpace(packageId))
        {
            string p = packageId.Trim();
            query = query.Where(e => string.Equals(e.PackageId, p, StringComparison.OrdinalIgnoreCase));
        }

        if (!string.IsNullOrWhiteSpace(schemaId))
        {
            string sc = schemaId.Trim();
            query = query.Where(e => string.Equals(e.SchemaId, sc, StringComparison.OrdinalIgnoreCase));
        }

        return query.ToArray();
    }

    private static DatasetDictionaryTableDto BuildDictionaryTable(DatasetRegistryEntry e)
    {
        List<DatasetDictionaryColumnDto> cols = new(FixedProvenanceDictionaryColumns.Length + e.Columns.Count);
        cols.AddRange(FixedProvenanceDictionaryColumns);
        foreach (DatasetColumnInfo c in e.Columns)
        {
            string desc;
            if (!string.IsNullOrWhiteSpace(c.Description))
            {
                desc = c.Description;
            }
            else
            {
                desc = string.Equals(c.SourceName, c.Name, StringComparison.Ordinal)
                    ? "动态业务字段 / Dynamic business column"
                    : $"动态业务字段（来源 JSON 属性: {c.SourceName}） / Dynamic business column (source: {c.SourceName})";
            }

            cols.Add(new DatasetDictionaryColumnDto(c.Name, c.SourceName, c.DataType, "business", true, desc, c.Label, c.ValueMap));
        }

        return new DatasetDictionaryTableDto(
            e.TenantId,
            e.SchemaId,
            e.TableName,
            e.DisplayName,
            e.SpiderId,
            e.PackageId,
            e.RowCount,
            e.TotalSizeBytes,
            e.TableSizeBytes,
            e.IndexSizeBytes,
            cols.Count,
            e.LatestRunId?.ToString(CultureInfo.InvariantCulture),
            e.LatestCollectedAtUtc,
            e.UpdatedAtUtc,
            cols,
            e.Description);
    }

    private static string BuildDictionaryScopeSlug(string? schemaId, string? spiderId, string? packageId)
    {
        if (!string.IsNullOrWhiteSpace(schemaId))
        {
            return DatasetNaming.ToSafeTableSlug(schemaId);
        }

        if (!string.IsNullOrWhiteSpace(spiderId))
        {
            string slug = DatasetNaming.ToSnakeCase(spiderId);
            return string.IsNullOrEmpty(slug) ? "spider" : slug;
        }

        if (!string.IsNullOrWhiteSpace(packageId))
        {
            string slug = DatasetNaming.ToSnakeCase(packageId);
            return string.IsNullOrEmpty(slug) ? "package" : slug;
        }

        return "all";
    }

    private static string RenderDictionaryMarkdown(DatasetDictionaryResponseDto doc, string scopeSlug)
    {
        StringBuilder sb = new(2048);
        sb.AppendLine("# Maguire Physical Data Dictionary / 物理数据字典");
        sb.AppendLine();
        sb.AppendLine("| 属性 / Property | 值 / Value |");
        sb.AppendLine("| --- | --- |");
        sb.AppendLine($"| 数据库引擎 / Engine | {MdEscape(doc.Database.Engine)} |");
        sb.AppendLine($"| 数据库名 / Database | `{MdEscape(doc.Database.DatabaseName)}` |");
        sb.AppendLine($"| 模式 / Schema | `{MdEscape(doc.Database.SchemaName)}` |");
        sb.AppendLine($"| 服务版本 / Server Version | {MdEscape(doc.Database.ServerVersion ?? "-")} |");
        sb.AppendLine($"| 数据库总大小 / Database Size | {FormatBytes(doc.Database.DatabaseSizeBytes)} ({doc.Database.DatabaseSizeBytes:N0} bytes) |");
        sb.AppendLine($"| 数据集占用总大小 / Datasets Size | {FormatBytes(doc.Database.DatasetsTotalSizeBytes)} ({doc.Database.DatasetsTotalSizeBytes:N0} bytes) |");
        sb.AppendLine($"| 导出范围 / Scope | `{MdEscape(scopeSlug)}` (spiderId={MdEscape(doc.Scope.SpiderId ?? "*")}, packageId={MdEscape(doc.Scope.PackageId ?? "*")}, schemaId={MdEscape(doc.Scope.SchemaId ?? "*")}) |");
        sb.AppendLine($"| 匹配表数量 / Matched Tables | {doc.Tables.Count} (DB Total: {doc.Database.TableCount}) |");
        sb.AppendLine($"| 总行数 / Matched Rows | {doc.Tables.Sum(static t => t.RowCount):N0} (DB Total: {doc.Database.TotalRowCount:N0}) |");
        sb.AppendLine($"| 生成时间 (UTC) / Generated At | {doc.GeneratedAtUtc.ToUniversalTime():O} |");
        sb.AppendLine();

        if (doc.Tables.Count == 0)
        {
            sb.AppendLine("_No matching dataset tables found for the requested scope._");
            return sb.ToString();
        }

        sb.AppendLine("## 表清单 / Table Summary");
        sb.AppendLine();
        sb.AppendLine("| 物理表名 / Table | 显示名 / Display Name | 爬虫 ID / Spider | 包 ID / Package | 行数 / Rows | 总大小 / Total Size | 列数 / Columns |");
        sb.AppendLine("| --- | --- | --- | --- | ---: | ---: | ---: |");
        foreach (DatasetDictionaryTableDto t in doc.Tables)
        {
            sb.AppendLine($"| `{MdEscape(t.TableName)}` | {MdEscape(t.DisplayName)} | {MdEscape(t.SpiderId ?? "-")} | {MdEscape(t.PackageId ?? "-")} | {t.RowCount:N0} | {FormatBytes(t.TotalSizeBytes)} | {t.ColumnCount} |");
        }

        sb.AppendLine();

        foreach (DatasetDictionaryTableDto t in doc.Tables)
        {
            sb.AppendLine($"## `{MdEscape(t.TableName)}` — {MdEscape(t.DisplayName)}");
            sb.AppendLine();
            if (!string.IsNullOrWhiteSpace(t.Description))
            {
                sb.AppendLine(MdEscape(t.Description));
                sb.AppendLine();
            }

            sb.AppendLine("| 元数据 / Metadata | 值 / Value |");
            sb.AppendLine("| --- | --- |");
            sb.AppendLine($"| Schema ID | `{MdEscape(t.SchemaId)}` |");
            sb.AppendLine($"| Tenant ID | `{MdEscape(t.TenantId)}` |");
            sb.AppendLine($"| Spider ID | `{MdEscape(t.SpiderId ?? "-")}` |");
            sb.AppendLine($"| Package ID | `{MdEscape(t.PackageId ?? "-")}` |");
            sb.AppendLine($"| 行数 / Row Count | {t.RowCount:N0} |");
            sb.AppendLine($"| 存储大小 / Storage | Total: {FormatBytes(t.TotalSizeBytes)} / Table: {FormatBytes(t.TableSizeBytes)} / Index: {FormatBytes(t.IndexSizeBytes)} |");
            sb.AppendLine($"| 最近运行 ID / Latest Run ID | `{MdEscape(t.LatestRunId ?? "-")}` |");
            sb.AppendLine($"| 最近采集时间 / Latest Collected At | {MdEscape(t.LatestCollectedAtUtc?.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture) ?? "-")} |");
            sb.AppendLine();

            sb.AppendLine("| 列名 / Column | 中文名 / Label | 来源字段 / Source Field | 类型 / Type | 分类 / Category | 可空 / Nullable | 字段说明 / Description | 码值映射 / ValueMap |");
            sb.AppendLine("| --- | --- | --- | --- | --- | :---: | --- | --- |");
            foreach (DatasetDictionaryColumnDto c in t.Columns)
            {
                string valueMapText = SpiderPackageMetadataProvider.FormatValueMap(c.ValueMap);
                sb.AppendLine($"| `{MdEscape(c.Name)}` | {MdEscape(c.Label ?? "-")} | `{MdEscape(c.SourceName)}` | `{MdEscape(c.DataType)}` | {MdEscape(c.Category)} | {(c.Nullable ? "YES" : "NO")} | {MdEscape(c.Description)} | {MdEscape(string.IsNullOrEmpty(valueMapText) ? "-" : valueMapText)} |");
            }

            sb.AppendLine();
        }

        return sb.ToString();
    }

    private static string MdEscape(string? value) =>
        string.IsNullOrEmpty(value)
            ? string.Empty
            : value.Replace("|", "\\|", StringComparison.Ordinal).Replace("\r", " ", StringComparison.Ordinal).Replace("\n", " ", StringComparison.Ordinal);

    private static string FormatBytes(long bytes)
    {
        if (bytes < 1024)
        {
            return $"{bytes} B";
        }

        double kb = bytes / 1024.0;
        if (kb < 1024)
        {
            return $"{kb:F1} KB";
        }

        double mb = kb / 1024.0;
        if (mb < 1024)
        {
            return $"{mb:F2} MB";
        }

        double gb = mb / 1024.0;
        return $"{gb:F2} GB";
    }

    private static async Task<IResult> GetDatasetRecordsAsync(
        HttpContext ctx,
        string schemaId,
        string? tenantId,
        string? runId,
        string? businessKey,
        bool? latestOnly,
        string? q,
        int? limit,
        int? offset,
        CancellationToken ct)
    {
        IDatasetStore? datasetStore = ctx.RequestServices.GetService<IDatasetStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("results:read") && !caller.HasScope("results:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks results:read permission.");
        }

        if (datasetStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "Dataset store is not configured.");
        }

        string decodedSchema = Uri.UnescapeDataString(schemaId);
        (string? resolvedTenant, IResult? resolveErr) = await ResolveDatasetTenantAsync(caller, decodedSchema, tenantId, datasetStore, ct).ConfigureAwait(false);
        if (resolveErr is not null)
        {
            return resolveErr;
        }

        long? parsedRunId = null;
        if (!string.IsNullOrWhiteSpace(runId))
        {
            if (!long.TryParse(runId, NumberStyles.Integer, CultureInfo.InvariantCulture, out long rid) || rid <= 0)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "runId must be a positive decimal integer.");
            }

            parsedRunId = rid;
        }

        DatasetRecordQuery query = new(
            TenantId: resolvedTenant!,
            SchemaId: decodedSchema,
            RunId: parsedRunId,
            BusinessKey: string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim(),
            LatestOnly: latestOnly ?? true,
            Query: string.IsNullOrWhiteSpace(q) ? null : q.Trim(),
            Limit: Math.Clamp(limit ?? 50, 1, 500),
            Offset: Math.Max(0, offset ?? 0));

        DatasetRecordPage? page = await datasetStore.QueryRecordsAsync(query, ct).ConfigureAwait(false);
        if (page is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Dataset '{decodedSchema}' was not found.");
        }

        DatasetRegistryEntry? meta = await datasetStore.GetDatasetAsync(resolvedTenant!, decodedSchema, ct).ConfigureAwait(false);
        string? displayName = page.DisplayName ?? meta?.DisplayName;
        string? description = page.Description ?? meta?.Description;
        IReadOnlyList<DatasetColumnInfo> enrichedCols = page.Columns;

        if (meta is not null)
        {
            IReadOnlyList<DatasetRegistryEntry> enrichedList = await EnrichDatasetsAsync(ctx, datasetStore, [meta], ct).ConfigureAwait(false);
            DatasetRegistryEntry enrichedMeta = enrichedList[0];
            displayName = enrichedMeta.DisplayName;
            description = enrichedMeta.Description;
            enrichedCols = enrichedMeta.Columns;
        }

        DatasetRecordItemDto[] items = page.Items.Select(ToRecordItemDto).ToArray();
        return Results.Ok(new DatasetRecordsPageDto(
            page.SchemaId,
            page.TableName,
            page.SpiderId,
            enrichedCols.Select(static c => new DatasetColumnDto(c.Name, c.SourceName, c.DataType, c.Label, c.Description, c.ValueMap)).ToArray(),
            page.TotalCount,
            items,
            displayName,
            description));
    }

    private static async Task ExportDatasetAsync(
        HttpContext ctx,
        string schemaId,
        string? format,
        string? tenantId,
        string? runId,
        string? businessKey,
        bool? latestOnly,
        string? q,
        CancellationToken ct)
    {
        IDatasetStore? datasetStore = ctx.RequestServices.GetService<IDatasetStore>();
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("results:read") && !caller.HasScope("results:write"))
        {
            ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
            await Results.Problem("Caller lacks results:read permission.", statusCode: StatusCodes.Status403Forbidden, title: "Forbidden").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        if (datasetStore is null)
        {
            ctx.Response.StatusCode = StatusCodes.Status501NotImplemented;
            await Results.Problem("Dataset store is not configured.", statusCode: StatusCodes.Status501NotImplemented, title: "Not Available").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        string effectiveFormat = string.IsNullOrWhiteSpace(format) ? "csv" : format.Trim().ToLowerInvariant();
        if (effectiveFormat is not ("csv" or "jsonl"))
        {
            await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Format", "format must be 'csv' or 'jsonl'.").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        string decodedSchema = Uri.UnescapeDataString(schemaId);
        (string? resolvedTenant, IResult? resolveErr) = await ResolveDatasetTenantAsync(caller, decodedSchema, tenantId, datasetStore, ct).ConfigureAwait(false);
        if (resolveErr is not null)
        {
            await resolveErr.ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        long? parsedRunId = null;
        if (!string.IsNullOrWhiteSpace(runId))
        {
            if (!long.TryParse(runId, NumberStyles.Integer, CultureInfo.InvariantCulture, out long rid) || rid <= 0)
            {
                await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "runId must be a positive decimal integer.").ExecuteAsync(ctx).ConfigureAwait(false);
                return;
            }

            parsedRunId = rid;
        }

        DatasetRegistryEntry? meta = await datasetStore.GetDatasetAsync(resolvedTenant!, decodedSchema, ct).ConfigureAwait(false);
        if (meta is null)
        {
            await MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Dataset '{decodedSchema}' was not found.").ExecuteAsync(ctx).ConfigureAwait(false);
            return;
        }

        string safeSlug = DatasetNaming.ToSafeTableSlug(decodedSchema);
        DatasetRecordQuery query = new(
            TenantId: resolvedTenant!,
            SchemaId: decodedSchema,
            RunId: parsedRunId,
            BusinessKey: string.IsNullOrWhiteSpace(businessKey) ? null : businessKey.Trim(),
            LatestOnly: latestOnly ?? true,
            Query: string.IsNullOrWhiteSpace(q) ? null : q.Trim(),
            Limit: 500,
            Offset: 0);

        if (effectiveFormat == "jsonl")
        {
            ctx.Response.ContentType = "application/x-ndjson; charset=utf-8";
            ctx.Response.Headers.ContentDisposition = $"attachment; filename=\"{safeSlug}.jsonl\"";

            await using StreamWriter writer = new(ctx.Response.Body, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false), leaveOpen: true);
            await foreach (DatasetRecordItem item in datasetStore.StreamRecordsAsync(query, ct).ConfigureAwait(false))
            {
                string line = JsonSerializer.Serialize(new
                {
                    resultId = item.ResultId,
                    runId = item.RunId.ToString(CultureInfo.InvariantCulture),
                    taskId = item.TaskId.ToString(CultureInfo.InvariantCulture),
                    attemptEpoch = item.AttemptEpoch,
                    exchangeId = item.ExchangeId,
                    businessKey = item.BusinessKey,
                    collectedAtUtc = item.CollectedAtUtc,
                    fields = item.Fields,
                    rawPayload = ParseRawJsonElement(item.RawPayloadJson),
                });
                await writer.WriteLineAsync(line.AsMemory(), ct).ConfigureAwait(false);
            }

            await writer.FlushAsync(ct).ConfigureAwait(false);
            return;
        }

        // Streaming CSV with formula injection escaping.
        ctx.Response.ContentType = "text/csv; charset=utf-8";
        ctx.Response.Headers.ContentDisposition = $"attachment; filename=\"{safeSlug}.csv\"";

        string[] dynamicCols = meta.Columns.Select(static c => c.Name).ToArray();
        await using StreamWriter csvWriter = new(ctx.Response.Body, new UTF8Encoding(encoderShouldEmitUTF8Identifier: false), leaveOpen: true);

        StringBuilder headerLine = new("result_id,run_id,task_id,attempt_epoch,exchange_id,business_key,collected_at_utc");
        foreach (string col in dynamicCols)
        {
            headerLine.Append(',');
            headerLine.Append(DatasetNaming.CsvEscape(col));
        }

        await csvWriter.WriteLineAsync(headerLine.ToString().AsMemory(), ct).ConfigureAwait(false);

        await foreach (DatasetRecordItem item in datasetStore.StreamRecordsAsync(query, ct).ConfigureAwait(false))
        {
            StringBuilder row = new();
            row.Append(item.ResultId.ToString(CultureInfo.InvariantCulture)).Append(',');
            row.Append(item.RunId.ToString(CultureInfo.InvariantCulture)).Append(',');
            row.Append(item.TaskId.ToString(CultureInfo.InvariantCulture)).Append(',');
            row.Append(item.AttemptEpoch.ToString(CultureInfo.InvariantCulture)).Append(',');
            row.Append(item.ExchangeId?.ToString(CultureInfo.InvariantCulture) ?? string.Empty).Append(',');
            row.Append(DatasetNaming.CsvEscape(item.BusinessKey)).Append(',');
            row.Append(DatasetNaming.CsvEscape(item.CollectedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture)));

            foreach (string col in dynamicCols)
            {
                row.Append(',');
                if (item.Fields.TryGetValue(col, out object? val) && val is not null)
                {
                    string str = val is JsonElement je
                        ? (je.ValueKind == JsonValueKind.String ? je.GetString() ?? string.Empty : je.GetRawText())
                        : Convert.ToString(val, CultureInfo.InvariantCulture) ?? string.Empty;
                    row.Append(DatasetNaming.CsvEscape(str));
                }
            }

            await csvWriter.WriteLineAsync(row.ToString().AsMemory(), ct).ConfigureAwait(false);
        }

        await csvWriter.FlushAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask EnsureBackfilledOnceAsync(IDatasetStore datasetStore, CancellationToken ct)
    {
        StrongBox<int> flag = BackfillFlags.GetOrCreateValue(datasetStore);
        if (Volatile.Read(ref flag.Value) != 0)
        {
            return;
        }

        await BackfillGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref flag.Value) != 0)
            {
                return;
            }

            IReadOnlyList<DatasetRegistryEntry> existing = await datasetStore.ListDatasetsAsync(allowedTenantIds: null, tenantId: null, ct).ConfigureAwait(false);
            if (existing.Count == 0)
            {
                _ = await datasetStore.BackfillFromResultsAsync(ct).ConfigureAwait(false);
            }

            Volatile.Write(ref flag.Value, 1);
        }
        finally
        {
            BackfillGate.Release();
        }
    }

    private static async ValueTask<(string? TenantId, IResult? Error)> ResolveDatasetTenantAsync(
        CallerPrincipal caller,
        string schemaId,
        string? explicitTenantId,
        IDatasetStore datasetStore,
        CancellationToken ct)
    {
        await EnsureBackfilledOnceAsync(datasetStore, ct).ConfigureAwait(false);

        if (!string.IsNullOrWhiteSpace(explicitTenantId))
        {
            string trimmed = explicitTenantId.Trim();
            if (!caller.CanAccessTenant(new TenantId(trimmed)))
            {
                return (null, MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's dataset is forbidden."));
            }

            return (trimmed, null);
        }

        if (!caller.IsOperatorAdmin)
        {
            return (caller.TenantId.Value, null);
        }

        IReadOnlyList<DatasetRegistryEntry> matches = await datasetStore.FindDatasetsBySchemaAsync(schemaId, allowedTenantIds: null, tenantId: null, ct).ConfigureAwait(false);
        if (matches.Count == 0)
        {
            return (null, MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Dataset '{schemaId}' was not found."));
        }

        // Prefer caller's own tenant if present, else the first matching tenant for operator admins.
        DatasetRegistryEntry? preferred = matches.FirstOrDefault(m => string.Equals(m.TenantId, caller.TenantId.Value, StringComparison.Ordinal))
            ?? matches[0];
        return (preferred.TenantId, null);
    }

    private static HttpExchangeSummaryDto ToSummaryDto(HttpExchangeSummary s) => new(
        s.ExchangeId,
        s.TenantId,
        s.RunId.ToString(CultureInfo.InvariantCulture),
        s.TaskId.ToString(CultureInfo.InvariantCulture),
        s.AttemptEpoch,
        s.HopIndex,
        s.WorkerId,
        s.WorkerIncarnation,
        s.WorkerHost,
        s.WorkerIp,
        s.PartitionId,
        s.Scheme,
        s.Method,
        s.Url,
        s.OriginHost,
        s.FinalUrl,
        s.RemoteIp,
        s.ProtocolVersion,
        s.RequestContentType,
        s.RequestBytes,
        s.HasRequestBody,
        s.RequestBodyTruncated,
        s.RequestBodyPreview,
        s.StatusCode,
        s.ResponseContentType,
        s.ResponseBytes,
        s.HasResponseBody,
        s.ResponseBodyTruncated,
        s.ResponseBodyPreview,
        s.StartedAtUtc,
        s.CompletedAtUtc,
        s.AdmissionWaitMs,
        s.ConnectHeadersMs,
        s.BodyReadMs,
        s.DurationMs,
        s.ErrorCategory,
        s.ErrorMessage,
        s.ExpiresAtUtc);

    private static HttpExchangeDetailDto ToDetailDto(HttpExchangeRecord r) => new(
        r.ExchangeId,
        r.TenantId,
        r.RunId.ToString(CultureInfo.InvariantCulture),
        r.TaskId.ToString(CultureInfo.InvariantCulture),
        r.AttemptEpoch,
        r.HopIndex,
        r.WorkerId,
        r.WorkerIncarnation,
        r.WorkerHost,
        r.WorkerIp,
        r.PartitionId,
        r.Scheme,
        r.Method,
        r.Url,
        r.OriginHost,
        r.FinalUrl,
        r.RemoteIp,
        r.ProtocolVersion,
        ParseHeadersJson(r.RequestHeadersJson) ?? new Dictionary<string, string[]>(),
        r.RequestContentType,
        r.RequestBytes,
        r.RequestBody,
        r.RequestBodyTruncated,
        r.StatusCode,
        ParseHeadersJson(r.ResponseHeadersJson),
        r.ResponseContentType,
        r.ResponseBytes,
        r.ResponseBody,
        r.ResponseBodyTruncated,
        r.StartedAtUtc,
        r.CompletedAtUtc,
        r.AdmissionWaitMs,
        r.ConnectHeadersMs,
        r.BodyReadMs,
        r.DurationMs,
        r.ErrorCategory,
        r.ErrorMessage,
        r.ExpiresAtUtc);

    private static DatasetDatabaseInfoDto ToDatabaseInfoDto(DatasetDatabaseInfo d) => new(
        d.Engine,
        d.DatabaseName,
        d.SchemaName,
        d.ServerVersion,
        d.DatabaseSizeBytes,
        d.DatasetsTotalSizeBytes,
        d.TableCount,
        d.TotalRowCount);

    private static DatasetRegistryDto ToDatasetRegistryDto(DatasetRegistryEntry e) => new(
        e.TenantId,
        e.SchemaId,
        e.TableName,
        e.SpiderId,
        e.DisplayName,
        e.Columns.Select(static c => new DatasetColumnDto(c.Name, c.SourceName, c.DataType, c.Label, c.Description, c.ValueMap)).ToArray(),
        e.RowCount,
        e.LatestRunId?.ToString(CultureInfo.InvariantCulture),
        e.LatestCollectedAtUtc,
        e.UpdatedAtUtc,
        e.PackageId,
        e.TotalSizeBytes,
        e.TableSizeBytes,
        e.IndexSizeBytes,
        e.Columns.Count,
        e.Description);

    private static async Task<IResult> GetSpiderVersionDocsAsync(
        HttpContext ctx,
        string packageId,
        string version,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!HasDocsReadScope(caller))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:read or runs:read permission.");
        }

        IPluginRegistryStore? registryStore = ctx.RequestServices.GetService<IPluginRegistryStore>();
        if (registryStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "Plugin registry store is not configured.");
        }

        string decodedPackageId = Uri.UnescapeDataString(packageId);
        string decodedVersion = Uri.UnescapeDataString(version);
        PluginVersionRecord? record = await FindPackageVersionAsync(registryStore, decodedPackageId, decodedVersion, ct).ConfigureAwait(false);
        if (record is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Package version '{decodedPackageId}@{decodedVersion}' was not found.");
        }

        MaguireServerOptions? serverOptions = ctx.RequestServices.GetService<MaguireServerOptions>();
        SpiderPackageDocsResponse docs = SpiderPackageMetadataProvider.GetDocumentationIndex(serverOptions?.PackagesRoot, record);
        return Results.Ok(docs);
    }

    private static async Task<IResult> GetSpiderVersionDocFileAsync(
        HttpContext ctx,
        string packageId,
        string version,
        string? path,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!HasDocsReadScope(caller))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:read or runs:read permission.");
        }

        IPluginRegistryStore? registryStore = ctx.RequestServices.GetService<IPluginRegistryStore>();
        if (registryStore is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status501NotImplemented, "Not Available", "Plugin registry store is not configured.");
        }

        string decodedPackageId = Uri.UnescapeDataString(packageId);
        string decodedVersion = Uri.UnescapeDataString(version);
        PluginVersionRecord? record = await FindPackageVersionAsync(registryStore, decodedPackageId, decodedVersion, ct).ConfigureAwait(false);
        if (record is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Not Found", $"Package version '{decodedPackageId}@{decodedVersion}' was not found.");
        }

        MaguireServerOptions? serverOptions = ctx.RequestServices.GetService<MaguireServerOptions>();
        if (!SpiderPackageMetadataProvider.TryResolveDocFile(
            serverOptions?.PackagesRoot,
            record,
            path,
            out ResolvedSpiderDocFile? resolved,
            out SpiderDocResolveErrorKind errorKind,
            out string? errorMessage) || resolved is null)
        {
            int statusCode = errorKind switch
            {
                SpiderDocResolveErrorKind.NotFound => StatusCodes.Status404NotFound,
                SpiderDocResolveErrorKind.PayloadTooLarge => StatusCodes.Status413PayloadTooLarge,
                _ => StatusCodes.Status400BadRequest,
            };
            string title = errorKind switch
            {
                SpiderDocResolveErrorKind.NotFound => "Not Found",
                SpiderDocResolveErrorKind.PayloadTooLarge => "Payload Too Large",
                _ => "Invalid Path",
            };
            return MaguireAuthHttpContextExtensions.Problem(statusCode, title, errorMessage ?? "Invalid documentation file path.");
        }

        ctx.Response.Headers["X-Content-Type-Options"] = "nosniff";
        ctx.Response.Headers.CacheControl = "private, max-age=86400, immutable";
        return Results.File(resolved.FullPath, resolved.ContentType);
    }

    private static bool HasDocsReadScope(CallerPrincipal caller) =>
        caller.HasScope("spiders:read") || caller.HasScope("spiders:write") || caller.HasScope("runs:read");

    private static async ValueTask<PluginVersionRecord?> FindPackageVersionAsync(
        IPluginRegistryStore registryStore,
        string packageId,
        string version,
        CancellationToken ct)
    {
        IReadOnlyList<PluginVersionRecord> versions = await registryStore
            .ListVersionsAsync(packageId, includeDevSessions: true, ct)
            .ConfigureAwait(false);

        return versions
            .Where(v => string.Equals(v.VersionId.Version, version, StringComparison.Ordinal))
            .OrderBy(static v => v.IsDevSession)
            .ThenByDescending(static v => v.IsDefaultActive)
            .ThenByDescending(static v => v.Revision)
            .FirstOrDefault();
    }

    private static async ValueTask<IReadOnlyList<DatasetRegistryEntry>> EnrichDatasetsAsync(
        HttpContext ctx,
        IDatasetStore datasetStore,
        IReadOnlyList<DatasetRegistryEntry> entries,
        CancellationToken ct)
    {
        if (entries.Count == 0)
        {
            return entries;
        }

        IPluginRegistryStore? registryStore = ctx.RequestServices.GetService<IPluginRegistryStore>();
        if (registryStore is null)
        {
            return entries;
        }

        IReadOnlyList<PluginVersionRecord> versions;
        try
        {
            versions = await registryStore.ListVersionsAsync(packageId: null, includeDevSessions: false, ct).ConfigureAwait(false);
        }
        catch
        {
            return entries;
        }

        if (versions.Count == 0)
        {
            return entries;
        }

        Dictionary<string, PluginVersionRecord> byPackage = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<string, PluginVersionRecord> bySpider = new(StringComparer.OrdinalIgnoreCase);
        foreach (PluginVersionRecord v in versions
            .OrderByDescending(static r => r.IsDefaultActive)
            .ThenByDescending(static r => r.Revision)
            .ThenByDescending(static r => r.UpdatedAtUtc))
        {
            byPackage.TryAdd(v.VersionId.PackageId, v);
            foreach (SpiderId sid in v.SpiderIds)
            {
                if (!string.IsNullOrWhiteSpace(sid.Value))
                {
                    bySpider.TryAdd(sid.Value, v);
                }
            }
        }

        MaguireServerOptions? serverOptions = ctx.RequestServices.GetService<MaguireServerOptions>();
        string? packagesRoot = serverOptions?.PackagesRoot;

        DatasetRegistryEntry[] result = new DatasetRegistryEntry[entries.Count];
        for (int i = 0; i < entries.Count; i++)
        {
            DatasetRegistryEntry entry = entries[i];
            PluginVersionRecord? version = null;
            if (!string.IsNullOrWhiteSpace(entry.PackageId))
            {
                byPackage.TryGetValue(entry.PackageId, out version);
            }

            if (version is null && !string.IsNullOrWhiteSpace(entry.SpiderId))
            {
                bySpider.TryGetValue(entry.SpiderId, out version);
            }

            if (version is null)
            {
                result[i] = entry;
                continue;
            }

            DatasetSchemaCatalog? catalog = SpiderPackageMetadataProvider.GetDatasetSchemaCatalog(packagesRoot, version);
            DatasetRegistryEntry enriched = SpiderPackageMetadataProvider.EnrichDatasetEntry(entry, catalog);
            result[i] = enriched;

            if (catalog is not null)
            {
                await TryApplyCommentsOnceAsync(datasetStore, enriched, version.VersionId.ContentHash, ct).ConfigureAwait(false);
            }
        }

        return result;
    }

    private static async ValueTask TryApplyCommentsOnceAsync(
        IDatasetStore datasetStore,
        DatasetRegistryEntry entry,
        string contentHash,
        CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(entry.TableName))
        {
            return;
        }

        string cacheKey = $"{entry.TableName}|{contentHash}";
        if (AppliedCommentVersions.TryGetValue(entry.TableName, out string? existingHash) &&
            string.Equals(existingHash, cacheKey, StringComparison.Ordinal))
        {
            return;
        }

        string? tableComment = BuildTableComment(entry.DisplayName, entry.Description);
        Dictionary<string, string> columnComments = new(StringComparer.Ordinal);
        foreach (DatasetColumnInfo col in entry.Columns)
        {
            string? comment = BuildColumnComment(col);
            if (!string.IsNullOrWhiteSpace(comment))
            {
                columnComments[col.Name] = comment;
            }
        }

        if (string.IsNullOrWhiteSpace(tableComment) && columnComments.Count == 0)
        {
            AppliedCommentVersions[entry.TableName] = cacheKey;
            return;
        }

        try
        {
            await datasetStore.ApplyCommentsAsync(entry.TableName, tableComment, columnComments, ct).ConfigureAwait(false);
            AppliedCommentVersions[entry.TableName] = cacheKey;
        }
        catch
        {
            // Non-fatal: comment sync is best-effort for database GUI ergonomics.
        }
    }

    private static string? BuildTableComment(string? displayName, string? description)
    {
        bool hasDisplay = !string.IsNullOrWhiteSpace(displayName);
        bool hasDesc = !string.IsNullOrWhiteSpace(description);
        if (!hasDisplay && !hasDesc)
        {
            return null;
        }

        if (hasDisplay && hasDesc)
        {
            return $"{displayName!.Trim()} — {description!.Trim()}";
        }

        return (displayName ?? description)!.Trim();
    }

    private static string? BuildColumnComment(DatasetColumnInfo col)
    {
        List<string> parts = [];
        if (!string.IsNullOrWhiteSpace(col.Label))
        {
            parts.Add(col.Label.Trim());
        }

        if (!string.IsNullOrWhiteSpace(col.Description))
        {
            parts.Add(col.Description.Trim());
        }

        string valueMap = SpiderPackageMetadataProvider.FormatValueMap(col.ValueMap);
        if (!string.IsNullOrEmpty(valueMap))
        {
            parts.Add($"[{valueMap}]");
        }

        return parts.Count == 0 ? null : string.Join(" - ", parts);
    }

    private static DatasetRecordItemDto ToRecordItemDto(DatasetRecordItem item) => new(
        item.ResultId,
        item.RunId.ToString(CultureInfo.InvariantCulture),
        item.TaskId.ToString(CultureInfo.InvariantCulture),
        item.AttemptEpoch,
        item.ExchangeId,
        item.BusinessKey,
        item.CollectedAtUtc,
        item.Fields,
        ParseRawJsonElement(item.RawPayloadJson));

    private static IReadOnlyDictionary<string, string[]>? ParseHeadersJson(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        try
        {
            return JsonSerializer.Deserialize<Dictionary<string, string[]>>(json);
        }
        catch (JsonException)
        {
            return new Dictionary<string, string[]>();
        }
    }

    private static JsonElement ParseRawJsonElement(string rawJson)
    {
        try
        {
            using JsonDocument doc = JsonDocument.Parse(string.IsNullOrWhiteSpace(rawJson) ? "{}" : rawJson);
            return doc.RootElement.Clone();
        }
        catch (JsonException)
        {
            using JsonDocument doc = JsonDocument.Parse("{}");
            return doc.RootElement.Clone();
        }
    }
}
