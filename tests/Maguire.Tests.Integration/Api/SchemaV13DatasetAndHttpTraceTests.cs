using System.Net;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Hosting.Api;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Sdk.Client;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Persistence;
using Maguire.Transport.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Api;

public sealed class SchemaV13DatasetAndHttpTraceTests
{
    public enum BackendKind
    {
        Sqlite,
        PostgreSql,
    }

    private const string AdminToken = "v13-admin-token";
    private const string TenantAReadResultsToken = "v13-tenant-a-results";
    private const string TenantARunsOnlyToken = "v13-tenant-a-runs-only";
    private const string TenantBToken = "v13-tenant-b-token";

    private const string SchoolDetailSchema = "Maguire.Spiders.Gaokao.GaokaoSchoolDetailDto";
    private const string SchoolSummarySchema = "Maguire.Spiders.Gaokao.GaokaoSchoolSummaryDto";

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task V13_Capabilities_HttpTrace_Datasets_Backfill_Export_AndTenantIsolation(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using V13Fixture fixture = await V13Fixture.CreateAsync(backend, ct);

        // 1. Capabilities check
        JsonElement caps = await fixture.AdminClient.GetCapabilitiesAsync(ct);
        Assert.Equal(13, caps.GetProperty("schemaVersion").GetInt32());
        string[] features = caps.GetProperty("features").EnumerateArray().Select(static e => e.GetString()!).ToArray();
        Assert.Contains("http-trace", features);
        Assert.Contains("datasets", features);

        TenantId tenantA = new("tenant-a");
        TenantId tenantB = new("tenant-b");
        SolutionId sol = new("sol-gaokao");
        SpiderId spider = new("gaokao-schools");
        SpiderVersionId version = new("gaokao.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000013");

        // 2. Seed a local loopback HTTP target server returning JSON & 500 error.
        await using LoopbackEchoServer echo = await LoopbackEchoServer.StartAsync(ct);

        // 3. Create Run + Task and execute HTTP requests (200 POST with sensitive headers + 500 error + timeout/connection refused)
        RunRecord runA = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantA, sol, spider, version, SourceKind: "Api"),
            ct);
        RunRecord runB = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantB, sol, spider, version, SourceKind: "Api"),
            ct);

        IReadOnlyList<TaskSubmissionReceipt> receiptsA = await fixture.FrontierStore.SubmitAsync(
            runA.RunId,
            [
                new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "school-1001"), MakeDedupKey(tenantA, runA.RunId, "k-1001")),
                new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "school-1002"), MakeDedupKey(tenantA, runA.RunId, "k-1002")),
            ],
            ct);
        Assert.Equal(2, receiptsA.Count);

        IReadOnlyList<TaskSubmissionReceipt> receiptsB = await fixture.FrontierStore.SubmitAsync(
            runB.RunId,
            [new TaskSubmissionItem(MakeTaskSpec(tenantB, sol, spider, version, "school-2001"), MakeDedupKey(tenantB, runB.RunId, "k-2001"))],
            ct);

        WorkerIdentity worker = new(new WorkerId("worker-v13"), 1);
        await fixture.Coordinator.RegisterWorkerAsync(worker, [version], ct);
        await fixture.Coordinator.AcquirePartitionAsync(new PartitionId(0), worker, TimeSpan.FromSeconds(30), ct);

        IReadOnlyList<LeasedTask> claimedA = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 2, RunId: runA.RunId),
            TimeSpan.FromSeconds(30),
            ct);
        Assert.Equal(2, claimedA.Count);

        LeasedTask task1 = claimedA.Single(t => t.TaskId == receiptsA[0].TaskId);
        LeasedTask task2 = claimedA.Single(t => t.TaskId == receiptsA[1].TaskId);

        // Execute 1 succeeded POST request with sensitive headers & JSON body, capturing full exchange directly via RequestExecutor.
        RetryPolicy noRetry = new(1, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(1), 2.0, RespectRetryAfter: false);
        RequestTarget okTarget = new("gaokao", new Uri(echo.BaseUrl), "default", transportId: "http");
        Dictionary<string, IReadOnlyList<string>> reqHeaders = new(StringComparer.OrdinalIgnoreCase)
        {
            ["Authorization"] = ["Bearer my-secret-token"],
            ["Cookie"] = ["sid=secret-cookie"],
            ["User-Sign"] = ["sign-abc123"],
            ["X-Api-Key"] = ["api-secret-xyz"],
            ["X-Custom-Header"] = ["visible-value"],
        };
        RequestBodySpec reqBody = RequestBodySpec.FromUtf8Json(Encoding.UTF8.GetBytes("{\"schoolId\":\"1001\"}"));

        RequestExecutionContext reqCtx1 = new(tenantA, sol, spider, version, runA.RunId, task1.TaskId, task1.AttemptEpoch, worker, CancellationToken: ct);
        RequestSpec okReq = new(
            "POST",
            new Uri($"{echo.BaseUrl}/api/schools/1001"),
            okTarget,
            reqHeaders,
            reqBody,
            ResponseMode.Buffer,
            RequestIdempotency.SafeReplayable,
            TimeSpan.FromSeconds(5),
            noRetry,
            DedupPolicy.Disabled);

        await using (TransportResponse okResp = await fixture.RequestExecutor.ExecuteAsync(reqCtx1, okReq, ct))
        {
            Assert.Equal(200, okResp.Metadata.StatusCode);
            Assert.False(string.IsNullOrWhiteSpace(okResp.Metadata.RemoteIp));
        }

        // Execute 1 HTTP 500 error exchange.
        RequestSpec errReq = new(
            "POST",
            new Uri($"{echo.BaseUrl}/api/error"),
            okTarget,
            reqHeaders,
            reqBody,
            ResponseMode.Buffer,
            RequestIdempotency.SafeReplayable,
            TimeSpan.FromSeconds(5),
            noRetry,
            DedupPolicy.Disabled);
        await using (TransportResponse errResp = await fixture.RequestExecutor.ExecuteAsync(reqCtx1, errReq, ct))
        {
            Assert.Equal(500, errResp.Metadata.StatusCode);
        }

        // Execute 1 failed/exception exchange (unreachable loopback port -> HttpRequestException)
        RequestSpec failReq = new(
            "POST",
            new Uri("http://127.0.0.1:1/api/boom"),
            new RequestTarget("gaokao", new Uri("http://127.0.0.1:1"), "default", transportId: "http"),
            reqHeaders,
            reqBody,
            ResponseMode.Buffer,
            RequestIdempotency.SafeReplayable,
            TimeSpan.FromSeconds(5),
            noRetry,
            DedupPolicy.Disabled);
        await Assert.ThrowsAnyAsync<Exception>(async () =>
        {
            await using TransportResponse _ = await fixture.RequestExecutor.ExecuteAsync(reqCtx1, failReq, ct);
        });

        // Query exchanges via SDK / REST API
        RemoteRunRequestsPage runReqs = await fixture.TenantAClient.GetRunRequestsAsync(runA.RunId, ct: ct);
        Assert.Equal(3, runReqs.TotalCount);
        Assert.Equal(3, runReqs.Items.Count);
        Assert.All(runReqs.Items, item =>
        {
            Assert.Equal("worker-v13", item.WorkerId);
            Assert.False(string.IsNullOrWhiteSpace(item.WorkerHost));
            Assert.Equal("http", item.Scheme);
            Assert.True(item.ExpiresAtUtc > item.StartedAtUtc.AddDays(179));
        });

        RemoteRunRequestsPage errorsOnly = await fixture.TenantAClient.GetRunRequestsAsync(runA.RunId, statusClass: "error", ct: ct);
        Assert.Equal(2, errorsOnly.TotalCount);

        RemoteRunRequestsPage status2xx = await fixture.TenantAClient.GetRunRequestsAsync(runA.RunId, statusClass: "2xx", ct: ct);
        Assert.Single(status2xx.Items);
        RemoteHttpExchangeSummary okSummary = status2xx.Items[0];
        Assert.True(okSummary.HasRequestBody);
        Assert.True(okSummary.HasResponseBody);
        Assert.Contains("Tsinghua", okSummary.ResponseBodyPreview);
        Assert.False(string.IsNullOrWhiteSpace(okSummary.RemoteIp));

        RemoteHttpExchangeDetail okDetail = (await fixture.TenantAClient.GetRequestDetailAsync(okSummary.ExchangeId, ct))!;
        Assert.Equal("[REDACTED]", okDetail.RequestHeaders["Authorization"][0]);
        Assert.Equal("[REDACTED]", okDetail.RequestHeaders["Cookie"][0]);
        Assert.Equal("[REDACTED]", okDetail.RequestHeaders["User-Sign"][0]);
        Assert.Equal("[REDACTED]", okDetail.RequestHeaders["X-Api-Key"][0]);
        Assert.Equal("visible-value", okDetail.RequestHeaders["X-Custom-Header"][0]);
        Assert.Equal("{\"schoolId\":\"1001\"}", okDetail.RequestBody);
        Assert.Contains("Tsinghua University", okDetail.ResponseBody);

        IReadOnlyList<RemoteHttpExchangeDetail> taskReqs = await fixture.TenantAClient.GetTaskRequestsAsync(task1.TaskId, ct);
        Assert.Equal(3, taskReqs.Count);

        // Tenant B cannot view Tenant A's run/task/exchange
        MaguireApiException exRun = await Assert.ThrowsAsync<MaguireApiException>(() => fixture.TenantBClient.GetRunRequestsAsync(runA.RunId, ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, exRun.StatusCode);
        MaguireApiException exTask = await Assert.ThrowsAsync<MaguireApiException>(() => fixture.TenantBClient.GetTaskRequestsAsync(task1.TaskId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, exTask.StatusCode);
        MaguireApiException exDetail = await Assert.ThrowsAsync<MaguireApiException>(() => fixture.TenantBClient.GetRequestDetailAsync(okSummary.ExchangeId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, exDetail.StatusCode);

        // 4. Commit results with dynamic columns, mixed types ("613" vs 613 vs "-"), formula payload, and linked primary_exchange_id!
        byte[] school1V1 = Encoding.UTF8.GetBytes("""
            {"schoolId":1001,"name":"Tsinghua University","provinceName":"Beijing","cityName":"Beijing","dualClassName":"Double First-Class","ruankeRank":"1"}
            """);
        byte[] school1V2 = Encoding.UTF8.GetBytes("""
            {"schoolId":"1001","name":"=Tsinghua Updated","provinceName":"Beijing","cityName":"Beijing","dualClassName":"Double First-Class","ruankeRank":"-","motto":"Self-Discipline","tags":["985","211"]}
            """);
        byte[] school2 = Encoding.UTF8.GetBytes("""
            {"schoolId":1002,"name":"Peking University","provinceName":"Beijing","cityName":"Beijing","dualClassName":"Double First-Class","ruankeRank":2}
            """);

        IReadOnlyList<CommitItemResult> committed = await fixture.FrontierStore.CommitBatchAsync(
            [
                new CommitBatchItem(
                    task1.TaskId,
                    task1.AttemptEpoch,
                    runA.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect(SchoolDetailSchema, school1V1, BusinessKey: "school:1001", IdempotencyKey: "res-1001-v1")],
                            [], [], [], [], []),
                        PhaseTimings: new AttemptPhaseTimings(PrimaryExchangeId: okSummary.ExchangeId))),
                new CommitBatchItem(
                    task2.TaskId,
                    task2.AttemptEpoch,
                    runA.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [
                                new ResultEffect(SchoolDetailSchema, school1V2, BusinessKey: "school:1001", IdempotencyKey: "res-1001-v2"),
                                new ResultEffect(SchoolDetailSchema, school2, BusinessKey: "school:1002", IdempotencyKey: "res-1002-v1"),
                            ],
                            [], [], [], [], []))),
            ],
            ct);
        Assert.All(committed, c => Assert.True(c.Committed));

        // Direct SQL verification against physical dataset table!
        string physicalTable = backend == BackendKind.PostgreSql
            ? "datasets.tbl_gaokao_school_detail"
            : "dataset_gaokao_school_detail";
        long directRowCount = await fixture.QuerySqlScalarLongAsync(
            $"SELECT COUNT(*) FROM {physicalTable} WHERE school_id IS NOT NULL AND name IS NOT NULL AND province_name IS NOT NULL AND city_name IS NOT NULL AND dual_class_name IS NOT NULL AND ruanke_rank IS NOT NULL;",
            ct);
        Assert.Equal(3, directRowCount);

        // 5. Verify dataset API listing, database overview, storage sizes, spider/package filters, latestOnly, keyword search, dynamic columns, and CSV formula escaping!
        RemoteDatasetsOverviewResponse overview = await fixture.TenantAClient.GetDatasetsOverviewAsync(ct: ct);
        Assert.NotNull(overview.Database);
        Assert.Equal(backend == BackendKind.PostgreSql ? "PostgreSQL" : "SQLite", overview.Database.Engine);
        Assert.False(string.IsNullOrWhiteSpace(overview.Database.DatabaseName));
        Assert.True(overview.Database.DatabaseSizeBytes > 0);
        Assert.True(overview.Database.DatasetsTotalSizeBytes >= 0);
        Assert.Equal(1, overview.Database.TableCount);
        Assert.Equal(3, overview.Database.TotalRowCount);

        IReadOnlyList<RemoteDatasetRegistryEntry> datasets = await fixture.TenantAClient.ListDatasetsAsync(ct: ct);
        RemoteDatasetRegistryEntry detailMeta = Assert.Single(datasets, d => d.SchemaId == SchoolDetailSchema);
        Assert.Equal(physicalTable, detailMeta.TableName);
        Assert.Equal(3, detailMeta.RowCount);
        Assert.Equal("gaokao.pkg", detailMeta.PackageId);
        Assert.True(detailMeta.TotalSizeBytes >= 0);
        Assert.True(detailMeta.TableSizeBytes >= 0);
        Assert.True(detailMeta.IndexSizeBytes >= 0);
        Assert.Equal(detailMeta.Columns.Count, detailMeta.ColumnCount);
        Assert.Contains(detailMeta.Columns, c => c.Name == "motto");
        Assert.Contains(detailMeta.Columns, c => c.Name == "tags");

        // Spider & Package filter verification
        RemoteDatasetsOverviewResponse filteredSpider = await fixture.TenantAClient.GetDatasetsOverviewAsync(spiderId: "gaokao-schools", ct: ct);
        Assert.Single(filteredSpider.Items);
        RemoteDatasetsOverviewResponse filteredPackage = await fixture.TenantAClient.GetDatasetsOverviewAsync(packageId: "gaokao.pkg", ct: ct);
        Assert.Single(filteredPackage.Items);
        RemoteDatasetsOverviewResponse filteredMiss = await fixture.TenantAClient.GetDatasetsOverviewAsync(spiderId: "no-such-spider", ct: ct);
        Assert.Empty(filteredMiss.Items);
        Assert.NotNull(filteredMiss.Database);

        // Real-time Physical Data Dictionary exports (markdown, csv, json)
        string dictMd = await fixture.TenantAClient.ExportDatasetDictionaryAsync(spiderId: "gaokao-schools", format: "markdown", ct: ct);
        Assert.Contains("# Maguire Physical Data Dictionary", dictMd);
        Assert.Contains(physicalTable, dictMd);
        Assert.Contains("`result_id`", dictMd);
        Assert.Contains("`raw_payload`", dictMd);
        Assert.Contains("`school_id`", dictMd);
        Assert.Contains("`motto`", dictMd);
        Assert.Contains("gaokao.pkg", dictMd);

        string dictCsv = await fixture.TenantAClient.ExportDatasetDictionaryAsync(packageId: "gaokao.pkg", format: "csv", ct: ct);
        Assert.StartsWith("\uFEFFtable_name,display_name,spider_id,package_id,row_count,total_size_bytes,column_name,source_field,data_type,category,nullable,description", dictCsv);
        Assert.Contains("provenance", dictCsv);
        Assert.Contains("business", dictCsv);
        Assert.Contains("result_id", dictCsv);
        Assert.Contains("business_key", dictCsv);
        Assert.Contains("school_id", dictCsv);
        Assert.Contains("motto", dictCsv);

        string dictJsonRaw = await fixture.TenantAClient.ExportDatasetDictionaryAsync(schemaId: SchoolDetailSchema, format: "json", ct: ct);
        RemoteDatasetDictionaryResponse? dictJson = JsonSerializer.Deserialize<RemoteDatasetDictionaryResponse>(dictJsonRaw, new JsonSerializerOptions(JsonSerializerDefaults.Web));
        Assert.NotNull(dictJson);
        Assert.Equal(overview.Database.Engine, dictJson.Database.Engine);
        Assert.Equal(SchoolDetailSchema, dictJson.Scope.SchemaId);
        RemoteDatasetDictionaryTable dictTable = Assert.Single(dictJson.Tables);
        Assert.Equal(physicalTable, dictTable.TableName);
        Assert.Equal("gaokao.pkg", dictTable.PackageId);
        Assert.Equal(9, dictTable.Columns.Count(c => c.Category == "provenance"));
        Assert.Contains(dictTable.Columns, c => c.Category == "provenance" && c.Name == "result_id");
        Assert.Contains(dictTable.Columns, c => c.Category == "provenance" && c.Name == "raw_payload");
        Assert.Contains(dictTable.Columns, c => c.Category == "business" && c.Name == "motto");
        Assert.Contains(dictTable.Columns, c => c.Category == "business" && c.Name == "tags");

        // Scope enforcement on dictionary endpoint
        MaguireApiException exDictScope = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantARunsOnlyClient.ExportDatasetDictionaryAsync(format: "json", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, exDictScope.StatusCode);

        RemoteDatasetRecordsPage latestPage = (await fixture.TenantAClient.GetDatasetRecordsAsync(SchoolDetailSchema, latestOnly: true, ct: ct))!;
        Assert.Equal(2, latestPage.TotalCount);
        RemoteDatasetRecordItem updated1001 = latestPage.Items.Single(i => i.BusinessKey == "school:1001");
        Assert.Equal("=Tsinghua Updated", updated1001.Fields["name"]?.GetString());
        Assert.Equal("-", updated1001.Fields["ruanke_rank"]?.GetString());
        Assert.Equal("Self-Discipline", updated1001.Fields["motto"]?.GetString());

        RemoteDatasetRecordsPage allPage = (await fixture.TenantAClient.GetDatasetRecordsAsync(SchoolDetailSchema, latestOnly: false, ct: ct))!;
        Assert.Equal(3, allPage.TotalCount);
        RemoteDatasetRecordItem v1Record = allPage.Items.Single(i => i.ExchangeId == okSummary.ExchangeId);
        Assert.Equal("Tsinghua University", v1Record.Fields["name"]?.GetString());

        RemoteDatasetRecordsPage searchPage = (await fixture.TenantAClient.GetDatasetRecordsAsync(SchoolDetailSchema, q: "Peking", ct: ct))!;
        Assert.Equal(1, searchPage.TotalCount);
        Assert.Equal("school:1002", searchPage.Items[0].BusinessKey);

        // CSV export escaping
        string csv = await fixture.TenantAClient.ExportDatasetAsync(SchoolDetailSchema, format: "csv", latestOnly: true, ct: ct);
        Assert.Contains("'=Tsinghua Updated", csv);
        Assert.Contains("school_id", csv);
        Assert.Contains("Peking University", csv);

        // JSONL export
        string jsonl = await fixture.TenantAClient.ExportDatasetAsync(SchoolDetailSchema, format: "jsonl", latestOnly: true, ct: ct);
        string[] jsonlLines = jsonl.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        Assert.Equal(2, jsonlLines.Length);

        // 6. Scope enforcement: token with runs:read only (no results:read) gets 403 on datasets!
        MaguireApiException exScope = await Assert.ThrowsAsync<MaguireApiException>(() => fixture.TenantARunsOnlyClient.ListDatasetsAsync(ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, exScope.StatusCode);
        // Tenant B cannot see Tenant A's datasets
        IReadOnlyList<RemoteDatasetRegistryEntry> tenantBDatasets = await fixture.TenantBClient.ListDatasetsAsync(ct: ct);
        Assert.Empty(tenantBDatasets);

        // 7. Backfill test: insert a legacy runtime.result row directly (bypassing dataset write) and verify idempotent backfill!
        byte[] summaryPayload = Encoding.UTF8.GetBytes("""{"schoolId":1001,"name":"Tsinghua Summary","rank":1}""");
        await fixture.InsertLegacyResultAsync(runB.RunId.Value, receiptsB[0].TaskId.Value, "legacy-sum-1", "school:1001", SchoolSummarySchema, summaryPayload, ct);
        long backfilled = await fixture.DatasetStore.BackfillFromResultsAsync(ct);
        Assert.True(backfilled >= 1);

        IReadOnlyList<RemoteDatasetRegistryEntry> bAfterBackfill = await fixture.TenantBClient.ListDatasetsAsync(ct: ct);
        RemoteDatasetRegistryEntry sumMeta = Assert.Single(bAfterBackfill, d => d.SchemaId == SchoolSummarySchema);
        Assert.Equal(1, sumMeta.RowCount);
        Assert.Equal(
            backend == BackendKind.PostgreSql ? "datasets.tbl_gaokao_school_summary" : "dataset_gaokao_school_summary",
            sumMeta.TableName);

        // Tenant A still cannot see Tenant B's summary dataset
        Assert.DoesNotContain(await fixture.TenantAClient.ListDatasetsAsync(ct: ct), d => d.SchemaId == SchoolSummarySchema);
    }

    private static TaskSpec MakeTaskSpec(TenantId tenant, SolutionId sol, SpiderId spider, SpiderVersionId version, string businessKey) => new(
        TaskKind.Operation,
        spider,
        version,
        "fetch_school",
        "schema-v1",
        "{}"u8.ToArray(),
        null,
        null,
        businessKey,
        tenant,
        sol,
        "gaokao",
        "default",
        retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(1), 2.0, RespectRetryAfter: false));

    private static DedupKey MakeDedupKey(TenantId tenant, RunId runId, string suffix)
    {
        DedupScope scope = new(tenant, DedupScopeKind.Run, runId.ToString(), "gaokao", "default", "Operation");
        byte[] raw = Encoding.UTF8.GetBytes(suffix);
        return new DedupKey(scope, raw, Maguire.Frontier.DedupKeyFactory.ComputeFingerprint(scope, raw));
    }

    private sealed class LoopbackEchoServer : IAsyncDisposable
    {
        private readonly WebApplication _app;
        public string BaseUrl { get; }

        private LoopbackEchoServer(WebApplication app, string baseUrl)
        {
            _app = app;
            BaseUrl = baseUrl;
        }

        public static async ValueTask<LoopbackEchoServer> StartAsync(CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http1));
            WebApplication app = builder.Build();
            app.MapPost("/api/schools/1001", () => Results.Json(new { schoolId = 1001, name = "Tsinghua University" }));
            app.MapPost("/api/error", () => Results.StatusCode(StatusCodes.Status500InternalServerError));
            await app.StartAsync(ct).ConfigureAwait(false);
            string baseUrl = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new LoopbackEchoServer(app, baseUrl);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync().ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class V13Fixture : IAsyncDisposable
    {
        private readonly BackendKind _backend;
        private readonly WebApplication _app;
        private readonly string _tempDir;
        private readonly NpgsqlDataSource? _pgDataSource;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDbName;
        private readonly string _sqliteConn;
        private readonly HttpTransport _httpTransport;

        public IRunStore RunStore { get; }
        public IFrontierStore FrontierStore { get; }
        public IClusterCoordinator Coordinator { get; }
        public IDatasetStore DatasetStore { get; }
        public IHttpExchangeStore HttpExchangeStore { get; }
        public RequestExecutor RequestExecutor { get; }
        public RemoteMaguireClient AdminClient { get; }
        public RemoteMaguireClient TenantAClient { get; }
        public RemoteMaguireClient TenantARunsOnlyClient { get; }
        public RemoteMaguireClient TenantBClient { get; }

        private V13Fixture(
            BackendKind backend,
            WebApplication app,
            string tempDir,
            NpgsqlDataSource? pgDataSource,
            string? pgAdminConn,
            string? pgDbName,
            string sqliteConn,
            HttpTransport httpTransport,
            IRunStore runStore,
            IFrontierStore frontierStore,
            IClusterCoordinator coordinator,
            IDatasetStore datasetStore,
            IHttpExchangeStore httpExchangeStore,
            RequestExecutor requestExecutor,
            string baseUrl)
        {
            _backend = backend;
            _app = app;
            _tempDir = tempDir;
            _pgDataSource = pgDataSource;
            _pgAdminConn = pgAdminConn;
            _pgDbName = pgDbName;
            _sqliteConn = sqliteConn;
            _httpTransport = httpTransport;
            RunStore = runStore;
            FrontierStore = frontierStore;
            Coordinator = coordinator;
            DatasetStore = datasetStore;
            HttpExchangeStore = httpExchangeStore;
            RequestExecutor = requestExecutor;

            AdminClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = AdminToken });
            TenantAClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantAReadResultsToken });
            TenantARunsOnlyClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantARunsOnlyToken });
            TenantBClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantBToken });
        }

        public static async ValueTask<V13Fixture> CreateAsync(BackendKind backend, CancellationToken ct)
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_v13_{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);
            string sqliteConn = $"Data Source={Path.Combine(tempDir, "runtime.db")};Mode=ReadWriteCreate;Cache=Private";

            NpgsqlDataSource? pgDataSource = null;
            string? pgAdminConn = null;
            string? pgDbName = null;

            IRunStore runStore;
            IFrontierStore frontierStore;
            IClusterCoordinator coordinator;
            IOpenControlStore openControlStore;
            IPluginRegistryStore pluginRegistryStore;
            ITriggerStore triggerStore;
            IAssetCatalogStore assetCatalogStore;
            IOutboxStore outboxStore;
            ISubscriptionStore subscriptionStore;
            IQuotaGrantAuthority quotaAuthority;
            IDatasetStore datasetStore;
            IHttpExchangeStore httpExchangeStore;

            if (backend == BackendKind.PostgreSql)
            {
                pgAdminConn = await TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
                pgDbName = $"maguire_test_v13_{Guid.NewGuid():N}"[..31];
                await using (NpgsqlConnection adminConn = new(pgAdminConn))
                {
                    await adminConn.OpenAsync(ct).ConfigureAwait(false);
                    await using NpgsqlCommand createDb = new($"CREATE DATABASE \"{pgDbName}\";", adminConn);
                    await createDb.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                NpgsqlConnectionStringBuilder csb = new(pgAdminConn) { Database = pgDbName };
                pgDataSource = NpgsqlDataSource.Create(csb.ConnectionString);
                await PostgresDatabaseMigrator.MigrateAsync(pgDataSource, ct).ConfigureAwait(false);

                PostgresDatasetStore pgDatasets = new(pgDataSource);
                PostgresHttpExchangeStore pgTrace = new(pgDataSource);
                PostgresFrontierStore pgFrontier = new(pgDataSource, new PostgresFrontierStoreOptions { PartitionCount = 1 }, pgDatasets);
                PostgresOpenControlStore pgOpen = new(pgDataSource);
                PostgresDeliveryStore pgDelivery = new(pgDataSource);
                datasetStore = pgDatasets;
                httpExchangeStore = pgTrace;
                frontierStore = pgFrontier;
                runStore = pgFrontier;
                openControlStore = pgOpen;
                coordinator = new PostgresClusterCoordinator(pgDataSource);
                pluginRegistryStore = new PostgresPluginRegistryStore(pgDataSource);
                triggerStore = new PostgresTriggerStore(pgDataSource);
                assetCatalogStore = new PostgresAssetCatalogStore(pgDataSource);
                outboxStore = pgDelivery;
                subscriptionStore = pgDelivery;
                quotaAuthority = new PostgresQuotaGrantAuthority(pgDataSource);
            }
            else
            {
                await SqliteDatabaseMigrator.MigrateAsync(sqliteConn, ct).ConfigureAwait(false);
                SqliteDatasetStore sqDatasets = new(sqliteConn);
                SqliteHttpExchangeStore sqTrace = new(sqliteConn);
                SqliteFrontierStore sqFrontier = new(sqliteConn, new SqliteFrontierStoreOptions { PartitionCount = 1 }, sqDatasets);
                SqliteOpenControlStore sqOpen = new(sqliteConn);
                SqliteDeliveryStore sqDelivery = new(sqliteConn);
                datasetStore = sqDatasets;
                httpExchangeStore = sqTrace;
                frontierStore = sqFrontier;
                runStore = sqFrontier;
                openControlStore = sqOpen;
                coordinator = new SqliteClusterCoordinator(sqliteConn);
                pluginRegistryStore = new SqlitePluginRegistryStore(sqliteConn);
                triggerStore = new SqliteTriggerStore(sqliteConn);
                assetCatalogStore = new SqliteAssetCatalogStore(sqliteConn);
                outboxStore = sqDelivery;
                subscriptionStore = sqDelivery;
                quotaAuthority = new InMemoryQuotaGrantAuthority();
            }

            HttpTransport httpTransport = new(
                new HttpTransportOptions(),
                new EndpointSecurityValidator(new EndpointSecurityPolicy { BlockLoopback = false }));
            WorkerIdentity workerId = new(new WorkerId("worker-v13"), 1);
            ClusterResourceGovernor governor = new(workerId, quotaAuthority);
            RequestExecutor requestExecutor = new(
                governor,
                new InMemorySessionManager(),
                new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase) { ["http"] = httpTransport },
                options: new RequestExecutorOptions
                {
                    HttpExchangeStore = httpExchangeStore,
                    HttpTraceOptions = new HttpTraceOptions(),
                });

            MaguireApiSecurityOptions sec = new();
            sec.AddApiKey(AdminToken, "admin", isOperatorAdmin: true);
            sec.AddApiKey(TenantAReadResultsToken, "tenant-a", isOperatorAdmin: false, "runs:read", "results:read");
            sec.AddApiKey(TenantARunsOnlyToken, "tenant-a", isOperatorAdmin: false, "runs:read");
            sec.AddApiKey(TenantBToken, "tenant-b", isOperatorAdmin: false, "runs:read", "results:read");

            MaguireServerOptions srvOpts = new()
            {
                Role = MaguireHostRole.All,
                Storage = backend == BackendKind.PostgreSql ? MaguireStorageProvider.Postgres : MaguireStorageProvider.Sqlite,
                PackagesRoot = Path.Combine(tempDir, "pkgs"),
                AssetsRoot = Path.Combine(tempDir, "assets"),
                SegmentsRoot = Path.Combine(tempDir, "segments"),
            };

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http1));

            builder.Services.AddMaguireOpenControlApi(sec, srvOpts);
            builder.Services.AddSingleton(runStore);
            builder.Services.AddSingleton(frontierStore);
            builder.Services.AddSingleton(coordinator);
            builder.Services.AddSingleton(openControlStore);
            builder.Services.AddSingleton(pluginRegistryStore);
            builder.Services.AddSingleton<CollectibleAlcPluginLoader>();
            builder.Services.AddSingleton<AuthoritativePluginRegistry>(sp => new AuthoritativePluginRegistry(pluginRegistryStore, sp.GetRequiredService<CollectibleAlcPluginLoader>()));
            builder.Services.AddSingleton(triggerStore);
            builder.Services.AddSingleton<ITriggerEngine>(new CronTriggerEngine(triggerStore));
            builder.Services.AddSingleton(assetCatalogStore);
            builder.Services.AddSingleton<IObjectStore>(new LocalObjectStore(new LocalObjectStoreOptions { RootDirectory = srvOpts.AssetsRoot! }));
            builder.Services.AddSingleton(outboxStore);
            builder.Services.AddSingleton(subscriptionStore);
            builder.Services.AddSingleton(quotaAuthority);
            builder.Services.AddSingleton(datasetStore);
            builder.Services.AddSingleton(httpExchangeStore);
            builder.Services.AddSingleton<IResourceGovernor>(governor);
            builder.Services.AddSingleton<IRequestExecutor>(requestExecutor);
            builder.Services.AddSingleton<IBrowserSessionTracker, BrowserSessionRegistry>();
            builder.Services.AddSingleton<IActiveDownloadTracker, ActiveDownloadRegistry>();

            WebApplication app = builder.Build();
            app.UseMaguireOpenControlAuth();
            app.MapMaguireOpenControlEndpoints();
            await app.StartAsync(ct).ConfigureAwait(false);
            string baseUrl = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();

            return new V13Fixture(
                backend,
                app,
                tempDir,
                pgDataSource,
                pgAdminConn,
                pgDbName,
                sqliteConn,
                httpTransport,
                runStore,
                frontierStore,
                coordinator,
                datasetStore,
                httpExchangeStore,
                requestExecutor,
                baseUrl);
        }

        public async ValueTask<long> QuerySqlScalarLongAsync(string sql, CancellationToken ct)
        {
            if (_backend == BackendKind.PostgreSql)
            {
                await using NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct).ConfigureAwait(false);
                await using NpgsqlCommand cmd = new(sql, conn);
                return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
            }

            await using SqliteConnection sConn = new(_sqliteConn);
            await sConn.OpenAsync(ct).ConfigureAwait(false);
            await using SqliteCommand sCmd = sConn.CreateCommand();
            sCmd.CommandText = sql;
            return Convert.ToInt64(await sCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
        }

        public async ValueTask InsertLegacyResultAsync(
            long runId,
            long taskId,
            string idemKey,
            string businessKey,
            string schemaId,
            byte[] payload,
            CancellationToken ct)
        {
            if (_backend == BackendKind.PostgreSql)
            {
                await using NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct).ConfigureAwait(false);
                await using NpgsqlCommand cmd = new("""
                    INSERT INTO runtime.result (run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at)
                    VALUES (@run_id, @task_id, @idem, @bk, @schema_id, @payload, clock_timestamp());
                    """, conn);
                cmd.Parameters.AddWithValue("@run_id", runId);
                cmd.Parameters.AddWithValue("@task_id", taskId);
                cmd.Parameters.AddWithValue("@idem", idemKey);
                cmd.Parameters.AddWithValue("@bk", businessKey);
                cmd.Parameters.AddWithValue("@schema_id", schemaId);
                cmd.Parameters.AddWithValue("@payload", payload);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return;
            }

            await using SqliteConnection sConn = new(_sqliteConn);
            await sConn.OpenAsync(ct).ConfigureAwait(false);
            await using SqliteCommand sCmd = sConn.CreateCommand();
            sCmd.CommandText = """
                INSERT INTO runtime_result (run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at_utc)
                VALUES (@run_id, @task_id, @idem, @bk, @schema_id, @payload, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
                """;
            sCmd.Parameters.AddWithValue("@run_id", runId);
            sCmd.Parameters.AddWithValue("@task_id", taskId);
            sCmd.Parameters.AddWithValue("@idem", idemKey);
            sCmd.Parameters.AddWithValue("@bk", businessKey);
            sCmd.Parameters.AddWithValue("@schema_id", schemaId);
            sCmd.Parameters.AddWithValue("@payload", payload);
            await sCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        public async ValueTask DisposeAsync()
        {
            AdminClient.Dispose();
            TenantAClient.Dispose();
            TenantARunsOnlyClient.Dispose();
            TenantBClient.Dispose();
            _httpTransport.Dispose();

            await _app.StopAsync().ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);

            if (_pgDataSource is not null)
            {
                await _pgDataSource.DisposeAsync().ConfigureAwait(false);
            }

            if (_pgAdminConn is not null && _pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await using NpgsqlConnection adminConn = new(_pgAdminConn);
                await adminConn.OpenAsync().ConfigureAwait(false);
                await using NpgsqlCommand terminate = new($"""
                    SELECT pg_terminate_backend(pid)
                    FROM pg_stat_activity
                    WHERE datname = '{_pgDbName}' AND pid <> pg_backend_pid();
                    """, adminConn);
                await terminate.ExecuteNonQueryAsync().ConfigureAwait(false);
                await using NpgsqlCommand dropDb = new($"DROP DATABASE IF EXISTS \"{_pgDbName}\";", adminConn);
                await dropDb.ExecuteNonQueryAsync().ConfigureAwait(false);
            }

            try
            {
                Directory.Delete(_tempDir, recursive: true);
            }
            catch
            {
            }
        }
    }
}
