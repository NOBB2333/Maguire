using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Persistence.PostgreSql;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Sdk.Client;
using Maguire.Tests.Integration.Persistence;
using Maguire.Tests.Integration.Plugins;
using Maguire.Transport.Downloader;
using Maguire.Transport.Playwright;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Maguire.Tests.Integration.Scheduling;

public sealed class Round9MaxConcurrencyAndPolicyMatrixTests
{
    public enum GovernorMode
    {
        Local,
        ClusterInMemory,
        ClusterPostgres,
    }

    public static TheoryData<GovernorMode> GovernorModes() =>
    [
        GovernorMode.Local,
        GovernorMode.ClusterInMemory,
        GovernorMode.ClusterPostgres,
    ];

    [Theory]
    [MemberData(nameof(GovernorModes))]
    public async Task L8_MaxConcurrency1_Matrix_Downloader_And_Playwright_Complete_Without_Deadlock(GovernorMode mode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);
        const int payloadBytes = 256 * 1024;
        server.Stats.ConfigureRangeFile("r9-matrix-dl", payloadBytes: payloadBytes, version: "v1", supportRange: true);

        TenantId tenant = new("tenant-m1");
        SolutionId solution = new("sol-m1");
        SpiderId spider = new("spider-m1");
        RunId runId = new(101);
        WorkerIdentity worker = new(new WorkerId("worker-m1"), 1);

        ResourceScopeKey tenantScope = new(ResourceScopeKind.Tenant, tenant.Value);
        ResourceScopeKey spiderScope = new(ResourceScopeKind.Spider, spider.Value);

        FrontierStoreFixture? pgFixture = null;
        PostgresQuotaGrantAuthority? pgAuthority = null;
        IQuotaGrantAuthority? authority = null;
        IResourceGovernor governor;

        if (mode == GovernorMode.Local)
        {
            governor = new LocalResourceGovernor([
                new ResourceQuotaPolicy(tenantScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
                new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
            ]);
        }
        else if (mode == GovernorMode.ClusterInMemory)
        {
            InMemoryQuotaGrantAuthority memAuth = new();
            await memAuth.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
            await memAuth.UpsertPolicyAsync(new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
            authority = memAuth;
            governor = new ClusterResourceGovernor(worker, memAuth, new ClusterResourceGovernorOptions { GrantBatchSize = 4 });
        }
        else
        {
            pgFixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);
            pgAuthority = new PostgresQuotaGrantAuthority(pgFixture.ConnectionString);
            await pgAuthority.InitializeAsync(ct);
            await pgAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
            await pgAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
            authority = pgAuthority;
            governor = new ClusterResourceGovernor(worker, pgAuthority, new ClusterResourceGovernorOptions { GrantBatchSize = 4 });
        }

        string stagingDir = Path.Combine(Path.GetTempPath(), $"maguire_r9_dl_{Guid.NewGuid():N}");
        try
        {
            // 0. Stage permit separation: holding Browser stage slot on Tenant scope MUST NOT block HTTP concurrency = 1!
            await using (IResourcePermit browserSlot = await governor.AcquireStagePermitAsync(ResourceStageKind.Browser, tenantScope, 0, ct))
            {
                await using IResourcePermit httpDuringBrowser = await governor.AcquireHttpPermitAsync(
                    new HttpAdmissionRequest(tenant, solution, spider, runId, RequestTarget.ForSource("src-stage", server.BaseUri.AbsoluteUri), worker, 0, false),
                    ct).AsTask().WaitAsync(TimeSpan.FromSeconds(3), ct);
            }

            // 1. MeteredMultipartDownloaderTransport chunked GET (256 KiB, 4 chunks, MaxChunkConcurrency = 4) at MaxConcurrency = 1!
            using MeteredMultipartDownloaderTransport downloader = new(
                governor,
                new MeteredDownloaderOptions
                {
                    MaxChunkConcurrency = 4,
                    ChunkCount = 4,
                    MinimumSizeOfChunking = 32 * 1024,
                    StagingDirectory = stagingDir,
                    AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
                });

            RedirectAndSubresourcePlaywrightProvider pwProvider = new(server.BaseUri.GetLeftPart(UriPartial.Authority));
            await using PlaywrightBrowserTransport playwright = new(
                governor,
                new PlaywrightTransportOptions
                {
                    AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
                },
                pwProvider);

            InMemorySessionManager sessions = new();
            RequestExecutor executor = new(
                governor,
                sessions,
                new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase)
                {
                    ["downloader"] = downloader,
                    ["playwright"] = playwright,
                });

            RequestExecutionContext execCtx = new(
                tenant,
                solution,
                spider,
                new SpiderVersionId("Pkg", "1.0.0", "sha256:m1"),
                runId,
                new GlobalTaskId(1),
                new AttemptEpoch(1),
                worker);

            Uri dlUri = new(server.BaseUri, "/api/range-file?key=r9-matrix-dl");
            RequestTarget dlTarget = new("dl-src", server.BaseUri, tenant.Value, transportId: "downloader");
            RequestSpec dlSpec = new("GET", dlUri, dlTarget, responseMode: ResponseMode.Stream);

            await using (TransportResponse dlResp = await executor.ExecuteAsync(execCtx, dlSpec, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), ct))
            {
                await using Stream s = dlResp.Body.TransferStream();
                using MemoryStream ms = new();
                await s.CopyToAsync(ms, ct);
                Assert.Equal(payloadBytes, ms.Length);
            }

            Assert.Equal(server.Stats.TotalPhysicalRequests, downloader.TotalPhysicalRequestsMetered);
            Assert.True(server.Stats.TotalPhysicalRequests >= 4, $"Expected >= 4 chunked physical requests, got {server.Stats.TotalPhysicalRequests}.");
            Assert.True(server.Stats.MaxObservedInFlight <= 1, $"Downloader exceeded MaxConcurrency=1: observed {server.Stats.MaxObservedInFlight}.");

            await AssertOccupancyZeroAsync(governor, authority, tenantScope, spiderScope, ct);

            // 2. PlaywrightBrowserTransport document + 302 redirect hop + stylesheet subresource at MaxConcurrency = 1!
            Uri pwUri = new(server.BaseUri, "/start-redirect");
            RequestTarget pwTarget = new("pw-src", server.BaseUri, tenant.Value, transportId: "playwright");
            RequestSpec pwSpec = new("GET", pwUri, pwTarget, responseMode: ResponseMode.Buffer);

            await using (TransportResponse pwResp = await executor.ExecuteAsync(execCtx, pwSpec, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), ct))
            {
                Assert.Equal(200, pwResp.Metadata.StatusCode);
                Assert.Equal($"{server.BaseUri.GetLeftPart(UriPartial.Authority)}/final-page", pwResp.Metadata.FinalUri.AbsoluteUri);
            }

            Assert.Equal(3, playwright.TotalMeteredSubrequests);
            Assert.Equal(3, pwProvider.ExecutedPhysicalRequests);
            Assert.Equal(1, pwProvider.MaxObservedConcurrentPermits);
            Assert.Equal(0, playwright.TotalBlockedSubrequests);

            await AssertOccupancyZeroAsync(governor, authority, tenantScope, spiderScope, ct);
        }
        finally
        {
            if (governor is IAsyncDisposable asyncDisp)
            {
                await asyncDisp.DisposeAsync();
            }
            else if (governor is IDisposable disp)
            {
                disp.Dispose();
            }

            if (pgAuthority is not null)
            {
                await pgAuthority.DisposeAsync();
            }

            if (pgFixture is not null)
            {
                await pgFixture.DisposeAsync();
            }

            if (Directory.Exists(stagingDir))
            {
                Directory.Delete(stagingDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task L8_PolicyKey_Host_Patched_TenantScoped_And_Global_Policies_Enforce_DataPlane_Admission()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_r9_polkey_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            // 1. Direct data-plane check on BOTH LocalResourceGovernor and ClusterResourceGovernor
            //    for tenant:t1:s1, tenant:t1:sp1, tenant:t1:1, and Global/global vs Global/default.
            ResourceScopeKey solTenantA = new(ResourceScopeKind.Solution, "tenant:tenant-a:sol-1");
            ResourceScopeKey spiderTenantA = new(ResourceScopeKind.Spider, "tenant:tenant-a:catalog");
            ResourceScopeKey runTenantA = new(ResourceScopeKind.Run, "tenant:tenant-a:55");
            WorkerIdentity worker = new(new WorkerId("w-pol"), 1);

            using LocalResourceGovernor localGov = new([
                new ResourceQuotaPolicy(solTenantA, new PolicyRevision(1), MaxConcurrency: 1, null, null),
            ]);
            HttpAdmissionRequest reqA = new(
                new TenantId("tenant-a"),
                new SolutionId("sol-1"),
                new SpiderId("catalog"),
                new RunId(55),
                RequestTarget.ForSource("src-p", "http://127.0.0.1:8080/a"),
                worker,
                0,
                false);
            HttpAdmissionRequest reqB = new(
                new TenantId("tenant-b"),
                new SolutionId("sol-1"),
                new SpiderId("catalog"),
                new RunId(56),
                RequestTarget.ForSource("src-p", "http://127.0.0.1:8080/b"),
                worker,
                0,
                false);

            await using (IResourcePermit pA1 = await localGov.AcquireHttpPermitAsync(reqA, ct))
            {
                // Tenant B with same SolutionId "sol-1" is completely unaffected!
                await using IResourcePermit pB = await localGov.AcquireHttpPermitAsync(reqB, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct);

                ResourcePolicySnapshot? snapHeld = await localGov.GetPolicySnapshotAsync(solTenantA, ct);
                Assert.NotNull(snapHeld);
                Assert.Equal(1, snapHeld.CurrentInFlight);

                // Second concurrent tenant-a request waits until pA1 releases!
                Task<IResourcePermit> pA2Task = localGov.AcquireHttpPermitAsync(reqA, ct).AsTask();
                await Task.Delay(50, ct);
                Assert.False(pA2Task.IsCompleted);

                await pA1.DisposeAsync();
                await using IResourcePermit pA2 = await pA2Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
            }

            Assert.Equal(0, (await localGov.GetPolicySnapshotAsync(solTenantA, ct))!.CurrentInFlight);

            // Also verify ClusterResourceGovernor EvictRunScope cleans tenant-qualified Run keys cleanly!
            InMemoryQuotaGrantAuthority memAuth = new();
            await memAuth.UpsertPolicyAsync(new ResourceQuotaPolicy(spiderTenantA, new PolicyRevision(1), 1, null, null), ct);
            await memAuth.UpsertPolicyAsync(new ResourceQuotaPolicy(runTenantA, new PolicyRevision(1), 1, null, null), ct);
            await using (ClusterResourceGovernor clusterGov = new(worker, memAuth, new ClusterResourceGovernorOptions { GrantBatchSize = 2 }))
            {
                await using IResourcePermit cpA1 = await clusterGov.AcquireHttpPermitAsync(reqA, ct);
                await using IResourcePermit cpB = await clusterGov.AcquireHttpPermitAsync(reqB, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct);
                clusterGov.EvictRunScope(new RunId(55));
                await cpA1.DisposeAsync();
                await clusterGov.FlushSettlementsAsync(ct);
                Assert.Equal(0, (await memAuth.GetScopeOccupancyAsync(spiderTenantA, ct))!.ActiveConcurrency);
                Assert.Equal(0, (await memAuth.GetScopeOccupancyAsync(runTenantA, ct))!.ActiveConcurrency);
            }

            // 2. End-to-end against live Maguire.Host:
            //    tenant-a PATCHes Solution/tenant:tenant-a:sol-1 & Spider/tenant:tenant-a:catalog to maxConcurrency = 1;
            //    gated Kestrel target holds tenant-a request #1 while verifying activeConcurrency == 1,
            //    second tenant-a request queues behind it, tenant-b request on sol-1 completes immediately!
            await using GatedTargetServer targetServer = await GatedTargetServer.StartAsync(ct);

            string pluginSrcDir = Path.Combine(tempRoot, "plugin_src");
            string distDir = Path.Combine(tempRoot, "dist");
            string packagesRoot = Path.Combine(tempRoot, "packages");
            Directory.CreateDirectory(distDir);
            Directory.CreateDirectory(packagesRoot);

            string spiderCode = $$"""
                using System;
                using System.Threading;
                using System.Threading.Tasks;
                using Maguire.Abstractions.Models;
                using Maguire.Sdk;

                namespace R9PolicyPlugin;

                public sealed record GateInput(string Slot);
                public sealed record GateOutput(string Slot, int StatusCode);

                [Spider("catalog")]
                public sealed class CatalogSpider : Spider
                {
                    [SpiderOperation("probe.gate", IsOpenApi = true)]
                    public async ValueTask<GateOutput> ProbeAsync(GateInput input, SpiderContext context, CancellationToken ct)
                    {
                        string url = $"{{targetServer.BaseUri}}gate/{Uri.EscapeDataString(input.Slot)}";
                        RequestSpec req = new(
                            "GET",
                            new Uri(url, UriKind.Absolute),
                            RequestTarget.ForSource(
                                "catalog-src",
                                url,
                                authorizationScope: context.DefaultAuthorizationScope,
                                transportId: "http"));
                        using SpiderResponse resp = await context.Http.SendAsync(req, ct).ConfigureAwait(false);
                        GateOutput output = new(input.Slot, resp.StatusCode);
                        await context.EmitResultAsync(output, businessKey: input.Slot, cancellationToken: ct).ConfigureAwait(false);
                        return output;
                    }
                }
                """;

            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                pluginSrcDir,
                assemblyName: "R9PolicyPlugin",
                packageId: "r9.catalog",
                version: "1.0.0",
                spiderId: "catalog",
                operationId: "probe.gate",
                sourceCode: spiderCode);

            string archivePath = Path.Combine(distDir, "r9.catalog-1.0.0.spider");
            SpiderPackagePacker.PackDirectory(pluginSrcDir, archivePath);

            const string adminToken = "r9-admin";
            const string tenantAToken = "r9-tenant-a";
            const string tenantBToken = "r9-tenant-b";
            string apiKeys = string.Join(';',
            [
                $"{adminToken}=tenant-admin:true:spiders:write,policies:write,runs:write,cluster:write",
                $"{tenantAToken}=tenant-a:false:runs:write,policies:write",
                $"{tenantBToken}=tenant-b:false:runs:write,policies:write",
            ]);

            string hostDb = Path.Combine(tempRoot, "r9_policy.db");
            string sqliteConn = $"Data Source={hostDb};Mode=ReadWriteCreate;Cache=Shared";
            string masterKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

            await using HostProcHandle host = await StartHostAsync(
                sqliteConn,
                packagesRoot,
                apiKeys,
                targetServer.Authority,
                masterKey);

            using HttpClient adminHttp = CreateClient(host.HttpUrl, adminToken);
            using HttpClient httpA = CreateClient(host.HttpUrl, tenantAToken);

            using (HttpResponseMessage inst = await adminHttp.PostAsJsonAsync("/v1/spiders", new { sourcePath = archivePath, activate = true }, ct))
            {
                Assert.Equal(HttpStatusCode.Created, inst.StatusCode);
            }

            // Global/default MUST return 400 Bad Request; Global/global MUST return 200 OK.
            using (HttpResponseMessage badAlias = await adminHttp.PatchAsJsonAsync("/v1/resource-policies/Global/default", new { maxConcurrency = 10 }, ct))
            {
                Assert.Equal(HttpStatusCode.BadRequest, badAlias.StatusCode);
            }

            using (HttpResponseMessage okGlobal = await adminHttp.PatchAsJsonAsync("/v1/resource-policies/Global/global", new { maxConcurrency = 50 }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, okGlobal.StatusCode);
            }

            using (HttpResponseMessage patchSol = await httpA.PatchAsJsonAsync("/v1/resource-policies/Solution/tenant:tenant-a:sol-1", new { maxConcurrency = 1 }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, patchSol.StatusCode);
            }

            using (HttpResponseMessage patchSp = await httpA.PatchAsJsonAsync("/v1/resource-policies/Spider/tenant:tenant-a:catalog", new { maxConcurrency = 1 }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, patchSp.StatusCode);
            }

            using RemoteMaguireClient clientA = new(new RemoteMaguireClientOptions { BaseAddress = new Uri(host.HttpUrl, UriKind.Absolute), BearerToken = tenantAToken });
            using RemoteMaguireClient clientB = new(new RemoteMaguireClientOptions { BaseAddress = new Uri(host.HttpUrl, UriKind.Absolute), BearerToken = tenantBToken });

            // Hold tenant-a request #1 inside targetServer!
            TaskCompletionSource holdA1 = new(TaskCreationOptions.RunContinuationsAsynchronously);
            targetServer.ConfigureGate("a1", holdA1);
            targetServer.ConfigureGate("a2", null);
            targetServer.ConfigureGate("b1", null);

            Task<InvocationStatus> invokeA1Task = clientA.InvokeOperationAsync(
                new InvocationRequest(new TenantId("tenant-a"), new SolutionId("sol-1"), new SpiderId("catalog"), "probe.gate", "{\"slot\":\"a1\"}"u8.ToArray(), "a1", "idem-a1", TimeSpan.FromSeconds(15)),
                ct).AsTask();

            await targetServer.WaitForRequestEnteredAsync("a1", ct);

            // Launch tenant-a request #2 (same sol-1 & catalog) AND tenant-b request #1 (same sol-1 & catalog)!
            Task<InvocationStatus> invokeA2Task = clientA.InvokeOperationAsync(
                new InvocationRequest(new TenantId("tenant-a"), new SolutionId("sol-1"), new SpiderId("catalog"), "probe.gate", "{\"slot\":\"a2\"}"u8.ToArray(), "a2", "idem-a2", TimeSpan.FromSeconds(15)),
                ct).AsTask();

            InvocationStatus bResult = await clientB.InvokeOperationAsync(
                new InvocationRequest(new TenantId("tenant-b"), new SolutionId("sol-1"), new SpiderId("catalog"), "probe.gate", "{\"slot\":\"b1\"}"u8.ToArray(), "b1", "idem-b1", TimeSpan.FromSeconds(10)),
                ct).AsTask().WaitAsync(TimeSpan.FromSeconds(10), ct);
            Assert.Equal(TaskState.Succeeded, bResult.State);

            // While a1 is still held, verify activeConcurrency == 1 on Solution/tenant:tenant-a:sol-1 AND a2 has NOT hit targetServer yet!
            await Task.Delay(150, ct);
            Assert.False(targetServer.HasEntered("a2"), "Second tenant-a request bypassed maxConcurrency=1 while a1 was held!");

            using (HttpResponseMessage occResp = await httpA.GetAsync("/v1/resource-policies/Solution/tenant:tenant-a:sol-1", ct))
            {
                Assert.Equal(HttpStatusCode.OK, occResp.StatusCode);
                using JsonDocument occDoc = JsonDocument.Parse(await occResp.Content.ReadAsStringAsync(ct));
                Assert.Equal(1, occDoc.RootElement.GetProperty("activeConcurrency").GetInt32());
            }

            // Release a1 -> both a1 and a2 succeed, and activeConcurrency returns to 0!
            holdA1.SetResult();
            InvocationStatus[] aResults = await Task.WhenAll(invokeA1Task, invokeA2Task);
            Assert.All(aResults, static r => Assert.Equal(TaskState.Succeeded, r.State));

            DateTimeOffset drainDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
            int finalActive = -1;
            while (DateTimeOffset.UtcNow < drainDeadline)
            {
                using HttpResponseMessage occResp = await httpA.GetAsync("/v1/resource-policies/Solution/tenant:tenant-a:sol-1", ct);
                using JsonDocument occDoc = JsonDocument.Parse(await occResp.Content.ReadAsStringAsync(ct));
                finalActive = occDoc.RootElement.GetProperty("activeConcurrency").GetInt32();
                if (finalActive == 0)
                {
                    break;
                }

                await Task.Delay(30, ct);
            }

            Assert.Equal(0, finalActive);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteDirectory(tempRoot);
        }
    }

    private static async Task AssertOccupancyZeroAsync(
        IResourceGovernor governor,
        IQuotaGrantAuthority? authority,
        ResourceScopeKey tenantScope,
        ResourceScopeKey spiderScope,
        CancellationToken ct)
    {
        if (governor is ClusterResourceGovernor clusterGov)
        {
            await clusterGov.FlushSettlementsAsync(ct);
        }

        if (authority is not null)
        {
            QuotaScopeOccupancy? tOcc = await authority.GetScopeOccupancyAsync(tenantScope, ct);
            QuotaScopeOccupancy? sOcc = await authority.GetScopeOccupancyAsync(spiderScope, ct);
            Assert.Equal(0, tOcc!.ActiveConcurrency);
            Assert.Equal(0, sOcc!.ActiveConcurrency);
        }
        else
        {
            Assert.Equal(0, (await governor.GetPolicySnapshotAsync(tenantScope, ct))!.CurrentInFlight);
            Assert.Equal(0, (await governor.GetPolicySnapshotAsync(spiderScope, ct))!.CurrentInFlight);
        }
    }

    private sealed class RedirectAndSubresourcePlaywrightProvider(string origin) : IPlaywrightBrowserProvider
    {
        private int _executedPhysicalRequests;
        private int _concurrentPermits;
        private int _maxConcurrentPermits;

        public int ExecutedPhysicalRequests => Volatile.Read(ref _executedPhysicalRequests);
        public int MaxObservedConcurrentPermits => Volatile.Read(ref _maxConcurrentPermits);

        public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(string isolationKey, CancellationToken ct = default) =>
            ValueTask.FromResult<IPlaywrightBrowserSession>(new Session(this, origin));

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private void RecordEnter()
        {
            Interlocked.Increment(ref _executedPhysicalRequests);
            int cur = Interlocked.Increment(ref _concurrentPermits);
            int prev;
            do
            {
                prev = Volatile.Read(ref _maxConcurrentPermits);
                if (cur <= prev)
                {
                    break;
                }
            }
            while (Interlocked.CompareExchange(ref _maxConcurrentPermits, cur, prev) != prev);
        }

        private void RecordExit() => Interlocked.Decrement(ref _concurrentPermits);

        private sealed class Session(RedirectAndSubresourcePlaywrightProvider owner, string origin) : IPlaywrightBrowserSession
        {
            public string IsolationKey => "matrix-session";

            public async ValueTask<PlaywrightNavigationResult> NavigateAsync(
                Uri targetUri,
                IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
                Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
                TimeSpan timeout,
                CancellationToken ct = default)
            {
                // Sequential physical requests mimicking ChromiumPlaywrightSession (document -> 302 hop -> stylesheet):
                // each disposes its HTTP permit in finally immediately after fetching its response bytes!
                await ExecutePhysicalRouteAsync($"{origin}/start-redirect", "GET", "document", routeInterceptor, ct);
                await ExecutePhysicalRouteAsync($"{origin}/final-page", "GET", "other", routeInterceptor, ct);
                await ExecutePhysicalRouteAsync($"{origin}/styles/site.css", "GET", "stylesheet", routeInterceptor, ct);

                byte[] html = Encoding.UTF8.GetBytes("<html><head><link rel=\"stylesheet\" href=\"/styles/site.css\"></head><body>OK</body></html>");
                return new PlaywrightNavigationResult(
                    200,
                    new Uri($"{origin}/final-page", UriKind.Absolute),
                    new Dictionary<string, IReadOnlyList<string>>(),
                    "text/html; charset=utf-8",
                    html);
            }

            private async ValueTask ExecutePhysicalRouteAsync(
                string url,
                string method,
                string resourceType,
                Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
                CancellationToken ct)
            {
                PlaywrightRouteDecision decision = await routeInterceptor(
                    new PlaywrightRouteRequest(url, method, resourceType, new Dictionary<string, string>()),
                    ct).ConfigureAwait(false);
                Assert.True(decision.Allowed, $"Route {url} ({resourceType}) denied: {decision.DenialReason}");
                Assert.NotNull(decision.Permit);

                owner.RecordEnter();
                try
                {
                    await Task.Delay(10, ct).ConfigureAwait(false);
                }
                finally
                {
                    owner.RecordExit();
                    await decision.Permit.DisposeAsync().ConfigureAwait(false);
                }
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class GatedTargetServer : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly ConcurrentDictionary<string, TaskCompletionSource> _gates = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, TaskCompletionSource> _entered = new(StringComparer.Ordinal);

        private GatedTargetServer(WebApplication app, Uri baseUri)
        {
            _app = app;
            BaseUri = baseUri;
            Authority = baseUri.Authority;
        }

        public Uri BaseUri { get; }
        public string Authority { get; }

        public static async Task<GatedTargetServer> StartAsync(CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            WebApplication app = builder.Build();
            GatedTargetServer? holder = null;

            app.MapGet("/gate/{slot}", async (string slot, HttpContext ctx) =>
            {
                holder!._entered.GetOrAdd(slot, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
                if (holder._gates.TryGetValue(slot, out TaskCompletionSource? gate))
                {
                    await gate.Task.WaitAsync(ctx.RequestAborted).ConfigureAwait(false);
                }

                return Results.Ok(new { slot });
            });

            await app.StartAsync(ct).ConfigureAwait(false);
            string addr = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            Uri baseUri = new(addr.EndsWith('/') ? addr : addr + "/", UriKind.Absolute);
            holder = new GatedTargetServer(app, baseUri);
            return holder;
        }

        public void ConfigureGate(string slot, TaskCompletionSource? gate)
        {
            if (gate is null)
            {
                _gates.TryRemove(slot, out _);
            }
            else
            {
                _gates[slot] = gate;
            }
        }

        public Task WaitForRequestEnteredAsync(string slot, CancellationToken ct) =>
            _entered.GetOrAdd(slot, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously))
                .Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

        public bool HasEntered(string slot) =>
            _entered.TryGetValue(slot, out TaskCompletionSource? tcs) && tcs.Task.IsCompleted;

        public async ValueTask DisposeAsync()
        {
            foreach (TaskCompletionSource gate in _gates.Values)
            {
                gate.TrySetCanceled();
            }

            await _app.StopAsync().ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static HttpClient CreateClient(string baseUrl, string bearerToken)
    {
        HttpClient client = new() { BaseAddress = new Uri(baseUrl, UriKind.Absolute) };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);
        return client;
    }

    private static async Task<HostProcHandle> StartHostAsync(
        string connectionString,
        string packagesRoot,
        string apiKeysEncoded,
        string allowLoopbackAuthority,
        string secretMasterKeyBase64)
    {
        string repoRoot = DynamicPluginBuildHelper.FindRepoRoot();
        string releaseDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Release", "net11.0", "Maguire.Host.dll");
        string debugDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Debug", "net11.0", "Maguire.Host.dll");
        string hostDll = File.Exists(releaseDll) ? releaseDll : debugDll;

        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("exec");
        psi.ArgumentList.Add(hostDll);
        psi.ArgumentList.Add("serve");
        psi.ArgumentList.Add("--role");
        psi.ArgumentList.Add("all");
        psi.ArgumentList.Add("--storage");
        psi.ArgumentList.Add("sqlite");
        psi.ArgumentList.Add("--connection");
        psi.ArgumentList.Add(connectionString);
        psi.ArgumentList.Add("--packages-root");
        psi.ArgumentList.Add(packagesRoot);
        psi.ArgumentList.Add("--port");
        psi.ArgumentList.Add("0");
        psi.ArgumentList.Add("--grpc-port");
        psi.ArgumentList.Add("0");
        psi.ArgumentList.Add("--api-keys");
        psi.ArgumentList.Add(apiKeysEncoded);
        psi.ArgumentList.Add("--secret-master-key");
        psi.ArgumentList.Add(secretMasterKeyBase64);
        psi.ArgumentList.Add("--allow-loopback");
        psi.ArgumentList.Add(allowLoopbackAuthority);
        psi.ArgumentList.Add("--print-ready-json");

        Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start Maguire.Host.");
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync();
        using CancellationTokenSource cts = new(TimeSpan.FromSeconds(20));
        string? readyLine = await proc.StandardOutput.ReadLineAsync(cts.Token);
        if (string.IsNullOrWhiteSpace(readyLine))
        {
            throw new InvalidOperationException($"Maguire.Host exited prematurely. Stderr: {await stderrTask}");
        }

        using JsonDocument doc = JsonDocument.Parse(readyLine);
        return new HostProcHandle(proc, doc.RootElement.GetProperty("httpUrl").GetString()!, stderrTask);
    }

    private sealed class HostProcHandle(Process process, string httpUrl, Task<string> stderrTask) : IAsyncDisposable
    {
        public string HttpUrl { get; } = httpUrl;

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
            catch
            {
            }
            finally
            {
                process.Dispose();
                _ = stderrTask;
            }
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }
}
