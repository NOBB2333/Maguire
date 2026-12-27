using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Grpc.Net.Client;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Frontier;
using Maguire.Hosting.Api;
using Maguire.Hosting.Grpc;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Persistence;
using Maguire.Tests.Integration.Plugins;
using Maguire.Transport.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration;

public sealed class WaveU4IntegrationHardeningTests
{
    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task DbBackedPlacementReservationStore_ConcurrentMultiCoordinator_NeverDoubleBooks(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IPlacementReservationStore store1;
        IPlacementReservationStore store2;
        if (backend == StoreBackend.Sqlite)
        {
            store1 = new SqliteClusterCoordinator(fixture.ConnectionString);
            store2 = new SqliteClusterCoordinator(fixture.ConnectionString);
        }
        else
        {
            store1 = new PostgresClusterCoordinator(fixture.ConnectionString);
            store2 = new PostgresClusterCoordinator(fixture.ConnectionString);
        }

        try
        {
            PlacementEngine coord1 = new(store1);
            PlacementEngine coord2 = new(store2);

            SpiderVersionId ver = new("u4.db.pkg", "1.0.0", "sha256:db01");
            WorkerCapabilityProfile worker = new(
                new WorkerIdentity(new WorkerId("db-worker-1"), 1),
                "zone-1",
                new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "http" },
                [ver],
                AvailableSlots: 4,
                AvailableMemoryBytes: 4L * 1024 * 1024 * 1024,
                AvailableDiskBytes: 32L * 1024 * 1024 * 1024,
                FailureRate: 0.0,
                LocalityScore: 1.0,
                WorkerState.Active,
                DateTimeOffset.UtcNow,
                TelemetrySequence: 1);

            HashSet<string> reqCaps = new(StringComparer.OrdinalIgnoreCase) { "http" };
            Task<PlacementReservation?>[] race = Enumerable.Range(0, 12)
                .Select(i => (i % 2 == 0 ? coord1 : coord2)
                    .TryReserveAsync(
                        [worker],
                        new PlacementRequirement(ver, reqCaps, 1, 64 * 1024 * 1024, 128 * 1024 * 1024, $"work-{i}"),
                        TimeSpan.FromMinutes(2),
                        $"db-op-{i}",
                        ct)
                    .AsTask())
                .ToArray();

            PlacementReservation?[] results = await Task.WhenAll(race);
            PlacementReservation[] granted = results.Where(static r => r is not null).Cast<PlacementReservation>().ToArray();
            Assert.Equal(4, granted.Length);

            IReadOnlyDictionary<WorkerIdentity, int> active = await store1.GetActiveReservedSlotsAsync(ct);
            Assert.Equal(4, active[worker.Worker]);

            // U4-13: Deterministically pick the first non-null (index, reservation) winner and assert Bind succeeds!
            (int winIdx, PlacementReservation? winnerOrNull) = results
                .Select((r, idx) => (idx, r))
                .First(static pair => pair.r is not null);
            PlacementReservation winner = winnerOrNull!;
            PlacementReservation? bound = await coord2.BindReservationAsync(winner.ReservationId, $"db-op-{winIdx}", ct);
            Assert.NotNull(bound);
            Assert.True(bound!.IsBound);

            Assert.True(await coord1.ReleaseReservationAsync(winner.ReservationId, ct));
            IReadOnlyDictionary<WorkerIdentity, int> afterRelease = await store2.GetActiveReservedSlotsAsync(ct);
            Assert.Equal(3, afterRelease[worker.Worker]);

            // U4-03: Concurrent cross-worker same-operation_id race MUST settle cleanly on ONE winner (zero 23505)
            // and concurrent Bind + Reserve on the same worker MUST NEVER oversubscribe!
            WorkerIdentity workerA = new(new WorkerId("db-race-wA"), 1);
            WorkerIdentity workerB = new(new WorkerId("db-race-wB"), 1);
            Task<PlacementReservation?>[] crossWorkerSameOp =
            [
                store1.TryReserveCapacityAsync(workerA, 2, 1, TimeSpan.FromMinutes(1), "shared-cross-worker-op", ct).AsTask(),
                store2.TryReserveCapacityAsync(workerB, 2, 1, TimeSpan.FromMinutes(1), "shared-cross-worker-op", ct).AsTask(),
                store1.TryReserveCapacityAsync(workerA, 2, 1, TimeSpan.FromMinutes(1), "shared-cross-worker-op", ct).AsTask(),
                store2.TryReserveCapacityAsync(workerB, 2, 1, TimeSpan.FromMinutes(1), "shared-cross-worker-op", ct).AsTask(),
            ];
            PlacementReservation?[] crossResults = await Task.WhenAll(crossWorkerSameOp);
            PlacementReservation[] nonNullCross = crossResults.Where(static r => r is not null).Cast<PlacementReservation>().ToArray();
            Assert.Equal(4, nonNullCross.Length);
            Assert.Single(nonNullCross.Select(static r => r.ReservationId).Distinct(StringComparer.Ordinal));

            // Concurrent Bind + Reserve race on single-slot worker: total active slots MUST NEVER exceed 1!
            WorkerIdentity tightWorker = new(new WorkerId("db-tight-w"), 1);
            PlacementReservation? firstTight = await store1.TryReserveCapacityAsync(tightWorker, 1, 1, TimeSpan.FromMilliseconds(200), "tight-op-1", ct);
            Assert.NotNull(firstTight);
            Task<PlacementReservation?> bindTask = store1.BindReservationAsync(firstTight!.ReservationId, "tight-op-1", ct).AsTask();
            Task<PlacementReservation?> reserveTask = store2.TryReserveCapacityAsync(tightWorker, 1, 1, TimeSpan.FromMinutes(1), "tight-op-2", ct).AsTask();
            await Task.WhenAll(bindTask, reserveTask);
            IReadOnlyDictionary<WorkerIdentity, int> tightActive = await store1.GetActiveReservedSlotsAsync(ct);
            Assert.True(tightActive.GetValueOrDefault(tightWorker, 0) <= 1, "Bind + Reserve race MUST NEVER exceed worker capacity (1).");

            // Expired unbound operation_id replay on a different worker sweeps cleanly and succeeds!
            WorkerIdentity expWorker1 = new(new WorkerId("db-exp-w1"), 1);
            WorkerIdentity expWorker2 = new(new WorkerId("db-exp-w2"), 1);
            PlacementReservation? shortLived = await store1.TryReserveCapacityAsync(expWorker1, 2, 1, TimeSpan.FromMilliseconds(50), "op-expire-replay", ct);
            Assert.NotNull(shortLived);
            await Task.Delay(150, ct);
            PlacementReservation? replayedOnOther = await store2.TryReserveCapacityAsync(expWorker2, 2, 1, TimeSpan.FromMinutes(1), "op-expire-replay", ct);
            Assert.NotNull(replayedOnOther);
            Assert.Equal(expWorker2, replayedOnOther!.Worker);
        }
        finally
        {
            await ((IAsyncDisposable)store1).DisposeAsync();
            await ((IAsyncDisposable)store2).DisposeAsync();
        }
    }

    [Fact]
    public async Task GrpcClusterService_EnforcesWorkerBinding_FailsClosedOnMissingFence_AndForwardsOutgoingTransfers()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);

        await using PostgresClusterCoordinator coordinator = new(fixture.ConnectionString);
        await using PostgresFrontierStore pgFrontier = new(fixture.ConnectionString, new PostgresFrontierStoreOptions { PartitionCount = 1 });
        PostgresOpenControlStore openControl = new(fixture.ConnectionString);

        const string workerAToken = "grpc-worker-a-token";
        const string restrictedTenantToken = "grpc-tenant-restricted";
        MaguireApiSecurityOptions securityOptions = new();
        securityOptions.AddApiKey(workerAToken, "tenant-a", isOperatorAdmin: false, "cluster:write", "worker:worker-a", "runs:read");
        securityOptions.AddApiKey(restrictedTenantToken, "tenant-a", isOperatorAdmin: false, "spiders:read");

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Services.AddSingleton(securityOptions);
        builder.Services.AddSingleton<IClusterCoordinator>(coordinator);
        builder.Services.AddSingleton<IOpenControlStore>(openControl);
        builder.Services.AddSingleton<IFrontierStore>(pgFrontier);
        builder.Services.AddSingleton<IRunStore>(pgFrontier);
        builder.Services.AddGrpc();
        builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http2));

        await using WebApplication app = builder.Build();
        app.MapMaguireClusterGrpcEndpoint();
        await app.StartAsync(ct);

        string grpcUrl = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();

        WorkerIdentity workerA = new(new WorkerId("worker-a"), 1);
        WorkerIdentity workerB = new(new WorkerId("worker-b"), 1);
        SpiderVersionId ver = new("u4.grpc", "1.0.0", "sha256:u4grpc");

        using GrpcClusterClient clientA = new(new GrpcClusterClientOptions
        {
            BaseAddress = new Uri(grpcUrl, UriKind.Absolute),
            BearerToken = workerAToken,
        });

        // 1. Caller bound to worker-a MUST succeed as worker-a, and get PermissionDenied when spoofing worker-b!
        Assert.Equal(WorkerState.Active, await clientA.RegisterWorkerAsync(workerA, [ver], ct));
        RpcException spoofEx = await Assert.ThrowsAsync<RpcException>(() =>
            clientA.RegisterWorkerAsync(workerB, [ver], ct).AsTask());
        Assert.Equal(StatusCode.PermissionDenied, spoofEx.StatusCode);

        PartitionOwnership? owned = await clientA.AcquirePartitionAsync(new PartitionId(0), workerA, TimeSpan.FromMinutes(1), ct);
        Assert.NotNull(owned);

        RunRecord run = await pgFrontier.CreateRunAsync(
            new CreateRunRequest(new TenantId("tenant-a"), new SolutionId("sol-a"), new SpiderId("sp-u4"), ver, IsInputSealed: false, InitialState: RunState.Running),
            ct);
        TaskSpec rootSpec = new(TaskKind.Operation, new SpiderId("sp-u4"), ver, "op.root", "In", "{}"u8.ToArray(), null, null, "bk-root", new TenantId("tenant-a"), new SolutionId("sol-a"), "src-a", "tenant:tenant-a");
        await pgFrontier.SubmitAsync(run.RunId, [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))], ct);

        // 2. Unfenced PullTasks against PostgreSQL IPartitionFencedFrontierStore MUST fail closed (FailedPrecondition)!
        RpcException unfencedPullEx = await Assert.ThrowsAsync<RpcException>(() =>
            clientA.PullTasksAsync(new TaskClaimRequest(new PartitionId(0), workerA, 4, AvailablePluginVersions: [ver]), TimeSpan.FromSeconds(30), ct: ct).AsTask());
        Assert.Equal(StatusCode.FailedPrecondition, unfencedPullEx.StatusCode);

        // Fenced PullTasks succeeds!
        IReadOnlyList<LeasedTask> leased = await clientA.PullTasksAsync(
            new TaskClaimRequest(new PartitionId(0), workerA, 4, AvailablePluginVersions: [ver]),
            TimeSpan.FromSeconds(30),
            workerA.WorkerId,
            owned!.OwnerEpoch,
            ct);
        LeasedTask task = Assert.Single(leased);

        // 3. Unfenced CommitBatch against PostgreSQL IPartitionFencedFrontierStore MUST fail closed (FailedPrecondition)!
        CommitBatchItem commitItem = new(
            task.TaskId,
            task.AttemptEpoch,
            task.RunGeneration ?? RunGeneration.Initial,
            new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty, CompletedAtUtc: DateTimeOffset.UtcNow));

        RpcException unfencedCommitEx = await Assert.ThrowsAsync<RpcException>(() =>
            clientA.CommitBatchAsync(workerA, [commitItem], ct: ct).AsTask());
        Assert.Equal(StatusCode.FailedPrecondition, unfencedCommitEx.StatusCode);

        // 4. Fenced CommitBatch with outgoingTransfers forwards them atomically to frontier.shard_transfer!
        TaskSpec childSpec = new(TaskKind.Operation, new SpiderId("sp-u4"), ver, "op.child", "In", "{\"x\":1}"u8.ToArray(), null, null, "bk-xfer-1", new TenantId("tenant-a"), new SolutionId("sol-a"), "src-a", "tenant:tenant-a", parentTaskId: task.TaskId);
        DedupKey childDedup = DedupKeyFactory.CreateForTask(run.RunId, childSpec);
        ShardTransferRecord outgoing = new(
            0,
            run.RunId,
            task.TaskId,
            "shard-0",
            "shard-1",
            new PartitionId(1),
            childSpec,
            childDedup,
            ShardTransferStatus.Pending,
            DateTimeOffset.UtcNow);

        GrpcRemoteFrontierDataPlane dataPlane = new(clientA, workerA);
        IReadOnlyList<CommitItemResult> commitResults = await dataPlane.CommitBatchFencedAsync(
            new PartitionId(0),
            workerA.WorkerId,
            owned.OwnerEpoch,
            [commitItem],
            [outgoing],
            ct);
        Assert.Single(commitResults);
        Assert.True(commitResults[0].Committed);

        IReadOnlyList<ShardTransferRecord> pendingTransfers = await pgFrontier.ClaimPendingTransfersAsync(10, ct);
        ShardTransferRecord persisted = Assert.Single(pendingTransfers);
        Assert.Equal("shard-1", persisted.TargetShardId);
        Assert.Equal("bk-xfer-1", persisted.Task.BusinessKey);

        await app.StopAsync(ct);
    }

    [Fact]
    public async Task OpenControlHardening_Auth_ScopeFiltering_AllowedRoots_SseResync_And_DevSessions_WorkEndToEnd()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_u4_oc_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string allowedRoot = Path.Combine(tempRoot, "allowed");
        string disallowedRoot = Path.Combine(tempRoot, "disallowed");
        string packagesRoot = Path.Combine(tempRoot, "packages");
        Directory.CreateDirectory(allowedRoot);
        Directory.CreateDirectory(disallowedRoot);
        Directory.CreateDirectory(packagesRoot);

        string dbPath = Path.Combine(tempRoot, "u4_oc.db");
        string connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";

        try
        {
            await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);

            await using SqliteFrontierStore frontier = new(connStr);
            await using SqlitePluginRegistryStore pluginStore = new(connStr);
            SqliteOpenControlStore openControl = new(connStr);
            await using SqliteClusterCoordinator coordinator = new(connStr);
            SqliteAssetCatalogStore assetCatalog = new(connStr);
            SqliteDeliveryStore deliveryStore = new(connStr);
            SqliteTriggerStore triggerStore = new(connStr);
            using CollectibleAlcPluginLoader loader = new();
            AuthoritativePluginRegistry registry = new(pluginStore, loader);

            InMemoryQuotaGrantAuthority quotaAuthority = new();
            await quotaAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Global, "global"), new PolicyRevision(1), 100, null, null), ct);
            await quotaAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Tenant, "tenant-a"), new PolicyRevision(1), 20, null, null), ct);
            await quotaAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Tenant, "tenant-b"), new PolicyRevision(1), 30, null, null), ct);
            await quotaAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Source, "shared-internal-src"), new PolicyRevision(1), 5, null, null), ct);
            await quotaAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Domain, "internal.corp"), new PolicyRevision(1), 4, null, null), ct);
            await quotaAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Source, "tenant:tenant-a:my-src"), new PolicyRevision(1), 8, null, null), ct);

            const string adminToken = "u4-admin-tok";
            const string tenantAToken = "u4-tenant-a-tok";
            const string tenantAReadOnlyToken = "u4-tenant-a-ro-tok";
            const string tenantBToken = "u4-tenant-b-tok";

            MaguireApiSecurityOptions secOpts = new();
            secOpts.AddApiKey(adminToken, "tenant-a", isOperatorAdmin: true, "spiders:write", "cluster:write", "runs:write", "policies:write");
            secOpts.AddApiKey(tenantAToken, "tenant-a", isOperatorAdmin: false, "spiders:write", "runs:write", "dev:write");
            secOpts.AddApiKey(tenantAReadOnlyToken, "tenant-a", isOperatorAdmin: false, "runs:read");
            secOpts.AddApiKey(tenantBToken, "tenant-b", isOperatorAdmin: false, "runs:write", "dev:write");

            MaguireServerOptions srvOpts = new()
            {
                PackagesRoot = packagesRoot,
                // U4-07: Include a trailing slash on AllowedArtifactRoots to verify path normalization never walks above matchedRoot!
                AllowedArtifactRoots = [allowedRoot + Path.DirectorySeparatorChar],
                EnablePackageUploads = true,
            };

            BrowserSessionRegistry browserTracker = new();
            using IDisposable untaggedSession = browserTracker.RegisterActiveSession(
                new WorkerIdentity(new WorkerId("u4-w"), 1),
                tenantId: null,
                runId: null,
                spiderId: null,
                startedAtUtc: DateTimeOffset.UtcNow);
            using IDisposable tenantASession = browserTracker.RegisterActiveSession(
                new WorkerIdentity(new WorkerId("u4-w"), 1),
                tenantId: new TenantId("tenant-a"),
                runId: null,
                spiderId: new SpiderId("u4-dev-spider"),
                startedAtUtc: DateTimeOffset.UtcNow);
            using IDisposable tenantBSession = browserTracker.RegisterActiveSession(
                new WorkerIdentity(new WorkerId("u4-w"), 1),
                tenantId: new TenantId("tenant-b"),
                runId: null,
                spiderId: new SpiderId("other-spider"),
                startedAtUtc: DateTimeOffset.UtcNow);

            using LocalResourceGovernor localGov = new();
            InMemorySessionManager sessions = new();
            using HttpTransport transport = new(new HttpTransportOptions(), new EndpointSecurityValidator(new EndpointSecurityPolicy()));
            RequestExecutor reqExec = new(localGov, sessions, transport);
            ExecutionEngine execEngine = new(loader.CreatePackageExecutor(reqExec), reqExec, sessions, localGov, resultPipeline: null, frontierStore: frontier);

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Services.AddMaguireOpenControlApi(secOpts, srvOpts);
            builder.Services.AddSingleton<IFrontierStore>(frontier);
            builder.Services.AddSingleton<IRunStore>(frontier);
            builder.Services.AddSingleton<IPluginRegistryStore>(pluginStore);
            builder.Services.AddSingleton<IOpenControlStore>(openControl);
            builder.Services.AddSingleton<IClusterCoordinator>(coordinator);
            builder.Services.AddSingleton<IQuotaGrantAuthority>(quotaAuthority);
            builder.Services.AddSingleton<IResourceGovernor>(localGov);
            builder.Services.AddSingleton<IBrowserSessionTracker>(browserTracker);
            builder.Services.AddSingleton<IAssetCatalogStore>(assetCatalog);
            builder.Services.AddSingleton<ISubscriptionStore>(deliveryStore);
            builder.Services.AddSingleton<IOutboxStore>(deliveryStore);
            builder.Services.AddSingleton<ITriggerStore>(triggerStore);
            builder.Services.AddSingleton<ITriggerEngine>(new CronTriggerEngine(triggerStore));
            builder.Services.AddSingleton<IObjectStore>(new LocalObjectStore(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempRoot, "objects") }));
            builder.Services.AddSingleton(loader);
            builder.Services.AddSingleton(registry);
            builder.Services.AddSingleton(execEngine);
            builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http1));

            await using WebApplication app = builder.Build();
            app.UseMaguireOpenControlAuth();
            app.MapMaguireOpenControlEndpoints();
            await app.StartAsync(ct);

            string baseUrl = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
            using HttpClient anonClient = new() { BaseAddress = new Uri(baseUrl) };
            using HttpClient adminClient = new() { BaseAddress = new Uri(baseUrl) };
            adminClient.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", adminToken);
            using HttpClient tenantAClient = new() { BaseAddress = new Uri(baseUrl) };
            tenantAClient.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tenantAToken);
            using HttpClient tenantAReadOnlyClient = new() { BaseAddress = new Uri(baseUrl) };
            tenantAReadOnlyClient.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tenantAReadOnlyToken);
            using HttpClient tenantBClient = new() { BaseAddress = new Uri(baseUrl) };
            tenantBClient.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tenantBToken);

            // 1. U4-01: /metrics AND /metrics/ (trailing slash!) + /v1/workers*, /v1/partitions auth hardening
            Assert.Equal(HttpStatusCode.Unauthorized, (await anonClient.GetAsync("/metrics", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Unauthorized, (await anonClient.GetAsync("/metrics/", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAClient.GetAsync("/metrics", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAClient.GetAsync("/metrics/", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync("/metrics", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync("/metrics/", ct)).StatusCode);

            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAClient.GetAsync("/v1/workers", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync("/v1/workers", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAClient.GetAsync("/v1/workers/w1/activity", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAClient.GetAsync("/v1/partitions", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync("/v1/partitions", ct)).StatusCode);

            // 2. U4-06: GET /v1/resources/snapshot strictly hides cross-tenant/bare scopes, untagged browser sessions,
            // global worker telemetry, and GET /v1/resource-policies/Source/* denies non-admin!
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAClient.GetAsync("/v1/resource-policies/Source/shared-internal-src", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await adminClient.GetAsync("/v1/resource-policies/Source/shared-internal-src", ct)).StatusCode);

            using (HttpResponseMessage snapResp = await tenantAClient.GetAsync("/v1/resources/snapshot", ct))
            {
                Assert.Equal(HttpStatusCode.OK, snapResp.StatusCode);
                string body = await snapResp.Content.ReadAsStringAsync(ct);
                Assert.Contains("tenant:tenant-a:my-src", body, StringComparison.Ordinal);
                Assert.DoesNotContain("shared-internal-src", body, StringComparison.Ordinal);
                Assert.DoesNotContain("internal.corp", body, StringComparison.Ordinal);
                Assert.DoesNotContain("tenant-b", body, StringComparison.Ordinal);

                using JsonDocument snapDoc = JsonDocument.Parse(body);
                JsonElement root = snapDoc.RootElement;
                Assert.Equal(JsonValueKind.Null, root.GetProperty("workerId").ValueKind);
                Assert.Equal(JsonValueKind.Null, root.GetProperty("totalHttpInUse").ValueKind);
                Assert.Equal(0, root.GetProperty("stages").GetArrayLength());
                JsonElement bs = root.GetProperty("browserSessions");
                // Only tenant-a's session is visible (neither untagged nor tenant-b!) and global counters are zeroed!
                Assert.Equal(1, bs.GetProperty("activeSessionCount").GetInt32());
                Assert.Equal(1, bs.GetProperty("sessions").GetArrayLength());
                Assert.Equal(0, bs.GetProperty("totalCreatedCount").GetInt64());
            }

            // 3. POST /v1/spiders enforces AllowedArtifactRoots containment (403 outside root, 201 inside root)
            string devSrc = """
                using Maguire.Sdk;
                namespace U4DevPkg;
                public sealed record PingIn(string Name);
                public sealed record PingOut(string Greeting);
                [Spider("u4-dev-spider")]
                public sealed class U4DevSpider : Spider
                {
                    [SpiderOperation("hello", IsOpenApi = true)]
                    public ValueTask<PingOut> HelloAsync(PingIn input, SpiderContext ctx, CancellationToken ct) =>
                        ValueTask.FromResult(new PingOut($"hi:{input.Name}"));
                }
                """;

            string disallowedDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(disallowedRoot, "pkg"), "U4Disallowed", "u4.disallowed", "1.0.0", "u4-dev-spider", "hello", devSrc);
            using (HttpResponseMessage deniedInstall = await adminClient.PostAsJsonAsync("/v1/spiders", new { sourcePath = disallowedDir, activate = false }, ct))
            {
                Assert.Equal(HttpStatusCode.Forbidden, deniedInstall.StatusCode);
            }

            string allowedDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(allowedRoot, "pkg"), "U4Allowed", "u4.allowed", "1.0.0", "u4-dev-spider", "hello", devSrc);
            using (HttpResponseMessage okInstall = await adminClient.PostAsJsonAsync("/v1/spiders", new { sourcePath = allowedDir, activate = true }, ct))
            {
                Assert.Equal(HttpStatusCode.Created, okInstall.StatusCode);
            }

            // 4. SSE empty-cursor snapshot omits id:, and stale Last-Event-ID behind retained window emits resync_required!
            RunRecord run = await frontier.CreateRunAsync(
                new CreateRunRequest(new TenantId("tenant-a"), new SolutionId("sol-a"), new SpiderId("u4-dev-spider"), new SpiderVersionId("u4.allowed", "1.0.0", "sha256:test"), IsInputSealed: true, InitialState: RunState.Running),
                ct);
            await openControl.AppendRunEventAsync(run.RunId, run.TenantId, "task.completed", "{\"n\":1}"u8.ToArray(), ct);
            await openControl.AppendRunEventAsync(run.RunId, run.TenantId, "task.completed", "{\"n\":2}"u8.ToArray(), ct);
            await openControl.AppendRunEventAsync(run.RunId, run.TenantId, "run.succeeded", "{\"ok\":true}"u8.ToArray(), ct);

            // Empty cursor -> snapshot MUST NOT contain "id: 0"
            string initialSse = await tenantAClient.GetStringAsync($"/v1/runs/{run.RunId}/events?once=true", ct);
            Assert.DoesNotContain("id: 0\n", initialSse, StringComparison.Ordinal);
            Assert.Contains("event: snapshot\n", initialSse, StringComparison.Ordinal);

            // Delete the first 2 events to simulate retention purge so earliest retained EventSeq > 1
            await using (SqliteConnection delConn = new(SqliteDatabaseMigrator.NormalizeWalConnectionString(connStr)))
            {
                await delConn.OpenAsync(ct);
                await using SqliteCommand delCmd = delConn.CreateCommand();
                delCmd.CommandText = "DELETE FROM runtime_run_event WHERE event_seq IN (1, 2);";
                await delCmd.ExecuteNonQueryAsync(ct);
            }

            using (HttpRequestMessage resyncReq = new(HttpMethod.Get, $"/v1/runs/{run.RunId}/events?once=true"))
            {
                resyncReq.Headers.TryAddWithoutValidation("Last-Event-ID", "1");
                using HttpResponseMessage resyncResp = await tenantAClient.SendAsync(resyncReq, ct);
                Assert.Equal(HttpStatusCode.OK, resyncResp.StatusCode);
                string resyncBody = await resyncResp.Content.ReadAsStringAsync(ct);
                Assert.Contains("event: resync_required\n", resyncBody, StringComparison.Ordinal);
                Assert.Contains("event: snapshot\n", resyncBody, StringComparison.Ordinal);
            }

            // 5. Capabilities advertises "dev-sessions" + D07 /v1/dev/sessions/* lifecycle + tenant isolation!
            string capsBody = await tenantAClient.GetStringAsync("/v1/capabilities", ct);
            Assert.Contains("\"dev-sessions\"", capsBody, StringComparison.Ordinal);

            string devSessionId;
            using (HttpResponseMessage createSess = await tenantAClient.PostAsJsonAsync("/v1/dev/sessions", new { sessionId = "sess-u4", packageId = "u4.allowed" }, ct))
            {
                Assert.Equal(HttpStatusCode.Created, createSess.StatusCode);
                using JsonDocument doc = JsonDocument.Parse(await createSess.Content.ReadAsStringAsync(ct));
                devSessionId = doc.RootElement.GetProperty("sessionId").GetString()!;
                Assert.Equal("sess-u4", devSessionId);
            }

            // Tenant B MUST NOT access or delete Tenant A's dev session!
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantBClient.GetAsync($"/v1/dev/sessions/{devSessionId}", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantBClient.DeleteAsync($"/v1/dev/sessions/{devSessionId}", ct)).StatusCode);

            using (HttpResponseMessage deployResp = await tenantAClient.PostAsJsonAsync($"/v1/dev/sessions/{devSessionId}/deploy", new { sourcePath = allowedDir }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, deployResp.StatusCode);
            }

            // U4-05: Read-only tenant-a caller MUST receive 403 on Invoke and Delete!
            using (HttpResponseMessage roInvoke = await tenantAReadOnlyClient.PostAsJsonAsync(
                $"/v1/dev/sessions/{devSessionId}/invoke",
                new { spiderId = "u4-dev-spider", operationId = "hello", input = new { name = "RO" } },
                ct))
            {
                Assert.Equal(HttpStatusCode.Forbidden, roInvoke.StatusCode);
            }
            Assert.Equal(HttpStatusCode.Forbidden, (await tenantAReadOnlyClient.DeleteAsync($"/v1/dev/sessions/{devSessionId}", ct)).StatusCode);

            // U4-05: Dev invocation runs strictly in-process without creating production Run rows!
            int prodRunsBeforeInvoke = (await openControl.QueryRunsCatalogAsync(new RunsCatalogQuery(AllowedTenantIds: null, Limit: 50), ct)).Items.Count;

            using (HttpResponseMessage invokeResp = await tenantAClient.PostAsJsonAsync(
                $"/v1/dev/sessions/{devSessionId}/invoke",
                new { spiderId = "u4-dev-spider", operationId = "hello", input = new { name = "Maguire" } },
                ct))
            {
                Assert.Equal(HttpStatusCode.OK, invokeResp.StatusCode);
                using JsonDocument doc = JsonDocument.Parse(await invokeResp.Content.ReadAsStringAsync(ct));
                Assert.Equal("Succeeded", doc.RootElement.GetProperty("outcome").GetString());
                Assert.Equal("hi:Maguire", doc.RootElement.GetProperty("output").GetProperty("greeting").GetString());
            }

            int prodRunsAfterInvoke = (await openControl.QueryRunsCatalogAsync(new RunsCatalogQuery(AllowedTenantIds: null, Limit: 50), ct)).Items.Count;
            Assert.Equal(prodRunsBeforeInvoke, prodRunsAfterInvoke);

            string sessionStageDir = Path.Combine(packagesRoot, ".dev-sessions", devSessionId);
            Assert.True(Directory.Exists(sessionStageDir));

            Assert.Equal(HttpStatusCode.NoContent, (await tenantAClient.DeleteAsync($"/v1/dev/sessions/{devSessionId}", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.NotFound, (await tenantAClient.GetAsync($"/v1/dev/sessions/{devSessionId}", ct)).StatusCode);
            Assert.False(Directory.Exists(sessionStageDir));

            // U4-08: MapMaguireOpenControlEndpoints eagerly resolves ITenantSecretVault so missing persistent key fails fast before /health/ready!
            string? savedMasterEnv = Environment.GetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY");
            try
            {
                Environment.SetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY", null);
                WebApplicationBuilder failFastBuilder = WebApplication.CreateBuilder();
                failFastBuilder.Services.AddMaguireOpenControlApi(secOpts, new MaguireServerOptions
                {
                    PackagesRoot = packagesRoot,
                    RequirePersistentMasterKey = true,
                    SecretMasterKeyBase64 = null,
                });
                await using WebApplication failFastApp = failFastBuilder.Build();
                Assert.Throws<InvalidOperationException>(() => failFastApp.MapMaguireOpenControlEndpoints());
            }
            finally
            {
                Environment.SetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY", savedMasterEnv);
            }

            await app.StopAsync(ct);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }

    [Fact]
    public async Task SecurityAndStabilityRegressions_Scopes_MetricsFailClosed_WatchRunAndSseTerminalExit_And_PluginActivateLocalStatus()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_reg_int_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        string dbPath = Path.Combine(tempDir, "reg.db");
        string connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
        string packagesRoot = Path.Combine(tempDir, "packages");
        Directory.CreateDirectory(packagesRoot);

        try
        {
            await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);
            await using SqliteFrontierStore frontier = new(connStr);
            await using SqlitePluginRegistryStore pluginStore = new(connStr);
            SqliteOpenControlStore openControl = new(connStr);
            await using SqliteClusterCoordinator coordinator = new(connStr);
            SqliteAssetCatalogStore assetCatalog = new(connStr);
            SqliteDeliveryStore deliveryStore = new(connStr);
            SqliteTriggerStore triggerStore = new(connStr);
            using CollectibleAlcPluginLoader loader = new();
            AuthoritativePluginRegistry registry = new(pluginStore, loader);

            // 1. /metrics fails closed (401) when ApiKeys is empty!
            {
                using LocalResourceGovernor emptyGov = new();
                WebApplicationBuilder emptyBuilder = WebApplication.CreateBuilder();
                emptyBuilder.Services.AddMaguireOpenControlApi(new MaguireApiSecurityOptions(), new MaguireServerOptions { PackagesRoot = packagesRoot });
                emptyBuilder.Services.AddSingleton<IFrontierStore>(frontier);
                emptyBuilder.Services.AddSingleton<IRunStore>(frontier);
                emptyBuilder.Services.AddSingleton<IOpenControlStore>(openControl);
                emptyBuilder.Services.AddSingleton<IClusterCoordinator>(coordinator);
                emptyBuilder.Services.AddSingleton<IPluginRegistryStore>(pluginStore);
                emptyBuilder.Services.AddSingleton<IQuotaGrantAuthority>(new InMemoryQuotaGrantAuthority());
                emptyBuilder.Services.AddSingleton<IResourceGovernor>(emptyGov);
                emptyBuilder.Services.AddSingleton<IAssetCatalogStore>(assetCatalog);
                emptyBuilder.Services.AddSingleton<ISubscriptionStore>(deliveryStore);
                emptyBuilder.Services.AddSingleton<IOutboxStore>(deliveryStore);
                emptyBuilder.Services.AddSingleton<ITriggerStore>(triggerStore);
                emptyBuilder.Services.AddSingleton<ITriggerEngine>(new CronTriggerEngine(triggerStore));
                emptyBuilder.Services.AddSingleton<IObjectStore>(new LocalObjectStore(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "empty-obj") }));
                emptyBuilder.Services.AddSingleton(loader);
                emptyBuilder.Services.AddSingleton(registry);
                emptyBuilder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http1));

                await using WebApplication emptyApp = emptyBuilder.Build();
                emptyApp.UseMaguireOpenControlAuth();
                emptyApp.MapMaguireOpenControlEndpoints();
                await emptyApp.StartAsync(ct);

                string emptyUrl = emptyApp.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
                using HttpClient anon = new() { BaseAddress = new Uri(emptyUrl) };
                Assert.Equal(HttpStatusCode.Unauthorized, (await anon.GetAsync("/metrics", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Unauthorized, (await anon.GetAsync("/metrics/", ct)).StatusCode);
                await emptyApp.StopAsync(ct);
            }

            // 2. Scope enforcement across REST + gRPC WatchRun + unbound non-admin worker + SSE/WatchRun terminal exit!
            const string adminToken = "reg-admin";
            const string readOnlyToken = "reg-ro";
            const string emptyScopeToken = "reg-empty";
            const string spidersReadToken = "reg-spiders-ro";
            const string unboundWorkerToken = "reg-unbound-worker";

            MaguireApiSecurityOptions secOpts = new();
            secOpts.AddApiKey(adminToken, "tenant-a", isOperatorAdmin: true, "spiders:write", "cluster:write", "runs:write", "policies:write");
            secOpts.AddApiKey(readOnlyToken, "tenant-a", isOperatorAdmin: false, "runs:read");
            secOpts.AddApiKey(emptyScopeToken, "tenant-a", isOperatorAdmin: false);
            secOpts.AddApiKey(spidersReadToken, "tenant-a", isOperatorAdmin: false, "spiders:read");
            secOpts.AddApiKey(unboundWorkerToken, "tenant-a", isOperatorAdmin: false, "cluster:write");

            RunCompletionNotifier notifier = new();
            using LocalResourceGovernor localGov = new();

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Services.AddSingleton(notifier);
            builder.Services.AddMaguireOpenControlApi(secOpts, new MaguireServerOptions { PackagesRoot = packagesRoot });
            builder.Services.AddSingleton<IFrontierStore>(frontier);
            builder.Services.AddSingleton<IRunStore>(frontier);
            builder.Services.AddSingleton<IPluginRegistryStore>(pluginStore);
            builder.Services.AddSingleton<IOpenControlStore>(openControl);
            builder.Services.AddSingleton<IClusterCoordinator>(coordinator);
            builder.Services.AddSingleton<IQuotaGrantAuthority>(new InMemoryQuotaGrantAuthority());
            builder.Services.AddSingleton<IResourceGovernor>(localGov);
            builder.Services.AddSingleton<IAssetCatalogStore>(assetCatalog);
            builder.Services.AddSingleton<ISubscriptionStore>(deliveryStore);
            builder.Services.AddSingleton<IOutboxStore>(deliveryStore);
            builder.Services.AddSingleton<ITriggerStore>(triggerStore);
            builder.Services.AddSingleton<ITriggerEngine>(new CronTriggerEngine(triggerStore));
            builder.Services.AddSingleton<IObjectStore>(new LocalObjectStore(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "obj") }));
            builder.Services.AddSingleton(loader);
            builder.Services.AddSingleton(registry);
            builder.WebHost.ConfigureKestrel(k =>
            {
                k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http1);
                k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http2);
            });

            await using WebApplication app = builder.Build();
            app.UseMaguireOpenControlAuth();
            app.MapMaguireOpenControlEndpoints();
            await app.StartAsync(ct);

            string[] addrs = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            string httpUrl = addrs[0];
            string grpcUrl = addrs[1];

            SpiderVersionId ver = new("reg.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000001");
            RunRecord run = await frontier.CreateRunAsync(
                new CreateRunRequest(new TenantId("tenant-a"), new SolutionId("sol-a"), new SpiderId("sp-reg"), ver, IsInputSealed: true, InitialState: RunState.Running),
                ct);
            await openControl.AppendRunEventAsync(run.RunId, run.TenantId, "run.progress", "{\"step\":1}"u8.ToArray(), ct);

            HttpClient MakeHttp(string tok)
            {
                HttpClient c = new() { BaseAddress = new Uri(httpUrl) };
                c.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", tok);
                return c;
            }

            using HttpClient roHttp = MakeHttp(readOnlyToken);
            using HttpClient emptyHttp = MakeHttp(emptyScopeToken);
            using HttpClient spidersRoHttp = MakeHttp(spidersReadToken);

            // A. Read-only (`runs:read`) MUST be denied (403) on ALL mutating endpoints!
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync("/v1/spiders/sp-reg/operations/op1/invoke", new { input = new { } }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync("/v1/runs", new { spiderId = "sp-reg" }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync($"/v1/runs/{run.RunId}/tasks", new { tasks = Array.Empty<object>() }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync($"/v1/runs/{run.RunId}/pause", new { }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync($"/v1/runs/{run.RunId}/resume", new { }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync($"/v1/runs/{run.RunId}/cancel", new { }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync("/v1/tasks/1/replay", new { }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync("/v1/plans", new { planId = "p1", spiderId = "sp-reg" }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PatchAsJsonAsync("/v1/plans/p1", new { enabled = false }, ct)).StatusCode);
            Assert.Equal(HttpStatusCode.Forbidden, (await roHttp.PostAsJsonAsync("/v1/subscriptions", new { subscriptionId = "s1", kind = "Webhook", destination = "https://example.com/hook" }, ct)).StatusCode);

            // B. Empty-scope and unrelated-scope (`spiders:read`) keys MUST be denied (403) on catalog/read endpoints!
            foreach (HttpClient denied in new[] { emptyHttp, spidersRoHttp })
            {
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync("/v1/runs", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync("/v1/runs/summary", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync("/v1/failures", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync("/v1/plans", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync("/v1/resources/snapshot", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync($"/v1/runs/{run.RunId}/workers", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync($"/v1/runs/{run.RunId}/assets", ct)).StatusCode);
                Assert.Equal(HttpStatusCode.Forbidden, (await denied.GetAsync($"/v1/runs/{run.RunId}/events?once=true", ct)).StatusCode);
            }

            // C. Read-only (`runs:read`) succeeds (200) on read & catalog endpoints!
            Assert.Equal(HttpStatusCode.OK, (await roHttp.GetAsync("/v1/runs", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await roHttp.GetAsync("/v1/runs/summary", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await roHttp.GetAsync("/v1/failures", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await roHttp.GetAsync("/v1/plans", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await roHttp.GetAsync("/v1/resources/snapshot", ct)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await roHttp.GetAsync($"/v1/runs/{run.RunId}/assets", ct)).StatusCode);

            // D. gRPC: unbound non-admin worker gets PermissionDenied on RegisterWorker;
            //    empty-scope non-admin gets PermissionDenied on WatchRun (no Scopes.Count > 0 escape hatch!)
            using GrpcChannel channel = GrpcChannel.ForAddress(grpcUrl);
            MaguireClusterControl.MaguireClusterControlClient grpc = new(channel);

            Metadata unboundHeaders = new() { { "Authorization", $"Bearer {unboundWorkerToken}" } };
            RpcException unboundEx = await Assert.ThrowsAsync<RpcException>(() =>
                grpc.RegisterWorkerAsync(new RegisterWorkerRequest { WorkerId = "spoof-worker", Incarnation = 1 }, unboundHeaders, cancellationToken: ct).ResponseAsync);
            Assert.Equal(StatusCode.PermissionDenied, unboundEx.StatusCode);

            Metadata emptyHeaders = new() { { "Authorization", $"Bearer {emptyScopeToken}" } };
            using AsyncServerStreamingCall<WatchRunEvent> deniedWatch = grpc.WatchRun(
                new WatchRunRequest { RunId = run.RunId.ToString(), AfterEventSeq = 0 },
                emptyHeaders,
                cancellationToken: ct);
            RpcException watchDeniedEx = await Assert.ThrowsAsync<RpcException>(() => deniedWatch.ResponseStream.MoveNext(ct));
            Assert.Equal(StatusCode.PermissionDenied, watchDeniedEx.StatusCode);

            // E. SSE (WITHOUT once=true) AND gRPC WatchRun BOTH flush final events and terminate cleanly on terminal Run!
            Task<string> sseStreamTask = roHttp.GetStringAsync($"/v1/runs/{run.RunId}/events", ct);

            Metadata roHeaders = new() { { "Authorization", $"Bearer {readOnlyToken}" } };
            Task<List<string>> grpcWatchTask = Task.Run(async () =>
            {
                List<string> types = [];
                using AsyncServerStreamingCall<WatchRunEvent> call = grpc.WatchRun(
                    new WatchRunRequest { RunId = run.RunId.ToString(), AfterEventSeq = 0 },
                    roHeaders,
                    cancellationToken: ct);
                while (await call.ResponseStream.MoveNext(ct))
                {
                    types.Add(call.ResponseStream.Current.EventType);
                }

                return types;
            }, ct);

            await Task.Delay(150, ct);
            await openControl.AppendRunEventAsync(run.RunId, run.TenantId, "run.cancelled", "{\"done\":true}"u8.ToArray(), ct);
            await frontier.CancelRunAsync(run.RunId, ct: ct);
            notifier.NotifyRunUpdated(run.RunId);

            string sseOutput = await sseStreamTask.WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Contains("event: snapshot\n", sseOutput, StringComparison.Ordinal);
            Assert.Contains("event: run.progress\n", sseOutput, StringComparison.Ordinal);
            Assert.Contains("event: run.cancelled\n", sseOutput, StringComparison.Ordinal);

            List<string> grpcEvents = await grpcWatchTask.WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Contains("run.progress", grpcEvents);
            Assert.Contains("run.cancelled", grpcEvents);

            // F. AuthoritativePluginRegistry.ActivateVersionAsync records local status (Loaded) after reloading an unloaded version!
            string pluginSrc = """
                using Maguire.Sdk;
                namespace RegActivatePkg;
                public sealed record ActIn(string V);
                public sealed record ActOut(string V);
                [Spider("reg-act-spider")]
                public sealed class RegActSpider : Spider
                {
                    [SpiderOperation("echo", IsOpenApi = true)]
                    public ValueTask<ActOut> EchoAsync(ActIn input, SpiderContext ctx, CancellationToken ct) =>
                        ValueTask.FromResult(new ActOut(input.V));
                }
                """;
            string compiledDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempDir, "reg-act-src"), "RegActivateAsm", "reg.activate.pkg", "1.0.0", "reg-act-spider", "echo", pluginSrc);

            PluginVersionRecord installed = await registry.InstallAndLoadAsync(compiledDir, packagesRoot, activate: false, ct: ct);
            // Use a fresh loader + registry (package NOT yet loaded in this worker's ALC) -> ActivateVersionAsync MUST load & record Loaded status!
            using CollectibleAlcPluginLoader freshLoader = new();
            AuthoritativePluginRegistry freshRegistry = new(pluginStore, freshLoader);
            Assert.Empty(freshRegistry.GetLocalPluginStatuses());

            PluginVersionRecord activated = await freshRegistry.ActivateVersionAsync(installed.VersionId, PluginActivationMode.Coexist, ct);
            Assert.Equal(PluginLifecycleState.Active, activated.State);
            WorkerPluginStatusRecord localStatus = Assert.Single(freshRegistry.GetLocalPluginStatuses());
            Assert.Equal("reg.activate.pkg", localStatus.PackageId);
            Assert.Equal(PluginLifecycleState.Loaded, localStatus.State);
            Assert.Null(localStatus.SanitizedError);

            await app.StopAsync(ct);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }
}
