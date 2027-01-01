using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Maguire.Hosting.Api;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Scheduling;
using Maguire.Sdk.Client;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Persistence;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Cluster;

public sealed class ClusterRebalanceAndRoutingIntegrationTests
{
    public enum BackendKind
    {
        Sqlite,
        PostgreSql,
    }

    private const string AdminToken = "rebalance-admin-token";

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task Zone_Rebalance_AcquireSelf_And_RoutingPolicy_Work_EndToEnd(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using RoutingFixture fixture = await RoutingFixture.CreateAsync(backend, partitionCount: 4, ct);

        SpiderVersionId version = new("routing.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000014");
        WorkerIdentity w1 = new(new WorkerId("worker-local-01"), 1);
        WorkerIdentity w2 = new(new WorkerId("worker-local-02"), 1);

        // 1. Register workers with zones and verify zone persistence + update on conflict.
        Assert.Equal(WorkerState.Active, await fixture.Coordinator.RegisterWorkerAsync(w1, [version], ct, zone: "zone-alpha"));
        Assert.Equal(WorkerState.Active, await fixture.Coordinator.RegisterWorkerAsync(w2, [version], ct, zone: "zone-beta"));

        IReadOnlyList<WorkerNodeRecord> workers = await fixture.OpenControlStore.ListWorkersAsync(ct);
        Assert.Equal("zone-alpha", workers.Single(w => w.WorkerId == w1.WorkerId).Zone);
        Assert.Equal("zone-beta", workers.Single(w => w.WorkerId == w2.WorkerId).Zone);

        // Update zone on re-registration (same incarnation).
        await fixture.Coordinator.RegisterWorkerAsync(w2, [version], ct, zone: "zone-gamma");
        workers = await fixture.OpenControlStore.ListWorkersAsync(ct);
        Assert.Equal("zone-gamma", workers.Single(w => w.WorkerId == w2.WorkerId).Zone);

        // 2. Simulate 4-0 imbalance (w1 acquires all 4 partitions).
        for (int p = 0; p < 4; p++)
        {
            PartitionOwnership? owned = await fixture.Coordinator.AcquirePartitionAsync(
                new PartitionId(p), w1, TimeSpan.FromMinutes(2), ct);
            Assert.NotNull(owned);
            Assert.Equal(w1.WorkerId, owned!.OwnerWorkerId);
        }

        // 3. Rebalance via HTTP POST /v1/cluster/rebalance -> strictly 2+2.
        RemoteClusterRebalanceResult rebalanced = await fixture.AdminClient.RebalanceClusterAsync(ct);
        Assert.Equal(2, rebalanced.ActiveWorkerCount);
        Assert.Equal(4, rebalanced.PartitionCount);
        Assert.Equal(2, rebalanced.RebalancedCount);
        Assert.Equal(2, rebalanced.Partitions.Count(p => p.OwnerWorkerId == w1.WorkerId.Value));
        Assert.Equal(2, rebalanced.Partitions.Count(p => p.OwnerWorkerId == w2.WorkerId.Value));

        // 4. Verify AcquirePartitionAsync immediately recognizes coordinator-assigned partitions without epoch bump.
        foreach (RemotePartitionOwnership assigned in rebalanced.Partitions.Where(p => p.OwnerWorkerId == w2.WorkerId.Value))
        {
            PartitionOwnership? recognized = await fixture.Coordinator.AcquirePartitionAsync(
                new PartitionId(assigned.PartitionId), w2, TimeSpan.FromMinutes(2), ct);
            Assert.NotNull(recognized);
            Assert.Equal(w2.WorkerId, recognized!.OwnerWorkerId);
            Assert.Equal(assigned.OwnerEpoch, recognized.OwnerEpoch.Value);
        }

        // 5. Verify Zone routing policy prevents ineligible workers from claiming tasks.
        TenantId tenant = new("tenant-routing");
        SolutionId sol = new("sol-routing");
        SpiderId spider = new("spider-routing");
        RunRoutingPolicy zoneGammaPolicy = new(RunRoutingStrategy.Zone, TargetZones: ["ZONE-GAMMA"]);

        RunRecord zoneRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, version, RoutingPolicyJson: zoneGammaPolicy.Serialize()),
            ct);

        TaskSubmissionItem[] tasks = Enumerable.Range(1, 6)
            .Select(i => MakeTaskItem(tenant, sol, spider, version, zoneRun.RunId, $"zone-task-{i}"))
            .ToArray();
        await fixture.FrontierStore.SubmitAsync(zoneRun.RunId, tasks, ct);

        int w1Claimed = 0;
        int w2Claimed = 0;
        for (int p = 0; p < 4; p++)
        {
            IReadOnlyList<LeasedTask> c1 = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(p), w1, 10, RunId: zoneRun.RunId),
                TimeSpan.FromSeconds(30),
                ct);
            w1Claimed += c1.Count;
        }

        Assert.Equal(0, w1Claimed);

        foreach (RemotePartitionOwnership assigned in rebalanced.Partitions.Where(p => p.OwnerWorkerId == w2.WorkerId.Value))
        {
            IReadOnlyList<LeasedTask> c2 = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(assigned.PartitionId), w2, 10, RunId: zoneRun.RunId),
                TimeSpan.FromSeconds(30),
                ct);
            w2Claimed += c2.Count;
        }

        Assert.Equal(6, w2Claimed);

        // 6. Verify dynamic PATCH /v1/runs/{id}/routing remaps pending tasks onto pinned worker's partitions.
        RunRecord dynamicRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, version, RoutingPolicyJson: new RunRoutingPolicy(RunRoutingStrategy.PinnedWorkers, TargetWorkerIds: [w1.WorkerId.Value]).Serialize()),
            ct);
        TaskSubmissionItem[] dynamicTasks = Enumerable.Range(1, 4)
            .Select(i => MakeTaskItem(tenant, sol, spider, version, dynamicRun.RunId, $"dyn-task-{i}"))
            .ToArray();
        await fixture.FrontierStore.SubmitAsync(dynamicRun.RunId, dynamicTasks, ct);

        RemoteUpdateRunRoutingResult updated = await fixture.AdminClient.UpdateRunRoutingAsync(
            dynamicRun.RunId,
            new RemoteRunRoutingPolicy(RunRoutingStrategy.PinnedWorkers, TargetWorkerIds: [w2.WorkerId.Value]),
            ct);

        Assert.Equal(RunRoutingStrategy.PinnedWorkers, updated.RoutingPolicy.Strategy);
        Assert.Equal([w2.WorkerId.Value], updated.RoutingPolicy.TargetWorkerIds);
        Assert.Equal(4, updated.ReassignedTaskCount);
        Assert.All(updated.EligiblePartitions, pid =>
            Assert.Contains(rebalanced.Partitions, rp => rp.PartitionId == pid && rp.OwnerWorkerId == w2.WorkerId.Value));

        // w1 must no longer be able to claim tasks from dynamicRun.
        int w1DynClaimed = 0;
        for (int p = 0; p < 4; p++)
        {
            w1DynClaimed += (await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(p), w1, 10, RunId: dynamicRun.RunId),
                TimeSpan.FromSeconds(30),
                ct)).Count;
        }

        Assert.Equal(0, w1DynClaimed);

        // w2 must claim all 4 tasks.
        int w2DynClaimed = 0;
        foreach (int pid in updated.EligiblePartitions)
        {
            w2DynClaimed += (await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(pid), w2, 10, RunId: dynamicRun.RunId),
                TimeSpan.FromSeconds(30),
                ct)).Count;
        }

        Assert.Equal(4, w2DynClaimed);

        // 7. Capabilities endpoint reports schemaVersion 14 & new features.
        JsonElement caps = await fixture.AdminClient.GetCapabilitiesAsync(ct);
        Assert.Equal(14, caps.GetProperty("schemaVersion").GetInt32());
        string[] features = caps.GetProperty("features").EnumerateArray().Select(static e => e.GetString()!).ToArray();
        Assert.Contains("cluster-rebalance", features);
        Assert.Contains("run-routing", features);
    }

    [Fact]
    public async Task Postgres_PinnedWorkers_ChildTransfer_Remaps_On_Commit_And_Accept()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using RoutingFixture fixture = await RoutingFixture.CreateAsync(BackendKind.PostgreSql, partitionCount: 4, ct);

        SpiderVersionId version = new("routing.transfer", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000015");
        WorkerIdentity w1 = new(new WorkerId("worker-pin-01"), 1);
        WorkerIdentity w2 = new(new WorkerId("worker-pin-02"), 1);

        Assert.Equal(WorkerState.Active, await fixture.Coordinator.RegisterWorkerAsync(w1, [version], ct, zone: "zone-a"));
        Assert.Equal(WorkerState.Active, await fixture.Coordinator.RegisterWorkerAsync(w2, [version], ct, zone: "zone-b"));

        for (int p = 0; p < 4; p++)
        {
            Assert.NotNull(await fixture.Coordinator.AcquirePartitionAsync(new PartitionId(p), w1, TimeSpan.FromMinutes(2), ct));
        }

        RemoteClusterRebalanceResult rebalanced = await fixture.AdminClient.RebalanceClusterAsync(ct);
        int[] w1Parts = rebalanced.Partitions.Where(p => p.OwnerWorkerId == w1.WorkerId.Value).Select(p => p.PartitionId).Order().ToArray();
        int[] w2Parts = rebalanced.Partitions.Where(p => p.OwnerWorkerId == w2.WorkerId.Value).Select(p => p.PartitionId).Order().ToArray();
        Assert.Equal(2, w1Parts.Length);
        Assert.Equal(2, w2Parts.Length);

        TenantId tenant = new("tenant-xfer");
        SolutionId sol = new("sol-xfer");
        SpiderId spider = new("spider-xfer");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(
                tenant,
                sol,
                spider,
                version,
                RoutingPolicyJson: new RunRoutingPolicy(RunRoutingStrategy.PinnedWorkers, TargetWorkerIds: [w1.WorkerId.Value]).Serialize()),
            ct);

        TaskSubmissionItem parentItem = MakeTaskItem(tenant, sol, spider, version, run.RunId, "parent-task");
        await fixture.FrontierStore.SubmitAsync(run.RunId, [parentItem], ct);

        PostgresFrontierStore pgFrontier = (PostgresFrontierStore)fixture.FrontierStore;
        LeasedTask? leasedParent = null;
        PartitionOwnership? parentOwnership = null;
        foreach (int pid in w1Parts)
        {
            PartitionOwnership? owned = await fixture.Coordinator.AcquirePartitionAsync(new PartitionId(pid), w1, TimeSpan.FromMinutes(2), ct);
            Assert.NotNull(owned);
            IReadOnlyList<LeasedTask> claimed = await pgFrontier.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(pid), w1, 1, RunId: run.RunId),
                w1.WorkerId,
                owned!.OwnerEpoch,
                TimeSpan.FromSeconds(30),
                ct);
            if (claimed.Count == 1)
            {
                leasedParent = claimed[0];
                parentOwnership = owned;
                break;
            }
        }

        Assert.NotNull(leasedParent);
        Assert.NotNull(parentOwnership);

        // Pick a child task whose raw fingerprint % 4 intentionally lands on w2's partition.
        TaskSubmissionItem childItem = Enumerable.Range(1, 200)
            .Select(i => MakeTaskItem(tenant, sol, spider, version, run.RunId, $"child-xfer-{i}"))
            .First(item => w2Parts.Contains((int)((ulong)item.DedupKey.Fingerprint % 4u)));
        int rawWrongPartition = (int)((ulong)childItem.DedupKey.Fingerprint % 4u);

        ShardTransferRecord outgoing = new(
            TransferId: 0,
            run.RunId,
            leasedParent!.TaskId,
            SourceShardId: $"partition-{parentOwnership!.PartitionId.Value}",
            TargetShardId: $"partition-{rawWrongPartition}",
            TargetPartitionId: new PartitionId(rawWrongPartition),
            Task: childItem.Task,
            DedupKey: childItem.DedupKey,
            Status: ShardTransferStatus.Pending,
            CreatedAtUtc: DateTimeOffset.UtcNow);

        CommitItemResult commit = Assert.Single(await pgFrontier.CommitBatchFencedAsync(
            parentOwnership.PartitionId,
            w1.WorkerId,
            parentOwnership.OwnerEpoch,
            [new CommitBatchItem(leasedParent.TaskId, leasedParent.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
            [outgoing],
            ct));
        Assert.True(commit.Committed);

        // 1. Verify CommitBatchFencedAsync remapped the staged transfer onto one of w1's eligible partitions.
        IReadOnlyList<ShardTransferRecord> staged = await pgFrontier.ClaimPendingTransfersAsync(10, ct);
        ShardTransferRecord stagedTransfer = Assert.Single(staged);
        Assert.Contains(stagedTransfer.TargetPartitionId.Value, w1Parts);
        Assert.Equal($"partition-{stagedTransfer.TargetPartitionId.Value}", stagedTransfer.TargetShardId);

        // 2. Hot-patch routing policy to w2 BEFORE AcceptIncomingTransferAsync drains the staged transfer.
        await fixture.AdminClient.UpdateRunRoutingAsync(
            run.RunId,
            new RemoteRunRoutingPolicy(RunRoutingStrategy.PinnedWorkers, TargetWorkerIds: [w2.WorkerId.Value]),
            ct);

        TaskSubmissionReceipt accepted = await pgFrontier.AcceptIncomingTransferAsync(stagedTransfer, ct);
        Assert.True(accepted.AcceptedAsNew);
        await pgFrontier.AcknowledgeTransfersAsync([stagedTransfer.TransferId], ct);

        // w1 must NOT be able to claim the accepted child task; w2 MUST claim it immediately.
        int w1Claimed = 0;
        foreach (int pid in w1Parts)
        {
            w1Claimed += (await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(pid), w1, 10, RunId: run.RunId),
                TimeSpan.FromSeconds(30),
                ct)).Count;
        }

        Assert.Equal(0, w1Claimed);

        int w2Claimed = 0;
        foreach (int pid in w2Parts)
        {
            w2Claimed += (await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(pid), w2, 10, RunId: run.RunId),
                TimeSpan.FromSeconds(30),
                ct)).Count;
        }

        Assert.Equal(1, w2Claimed);
    }

    [Fact]
    public async Task SubmitRunTasks_Returns_400_When_Tasks_Missing_Or_Empty_Without_Seal()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using RoutingFixture fixture = await RoutingFixture.CreateAsync(BackendKind.Sqlite, partitionCount: 1, ct);

        SpiderVersionId version = new("routing.validation", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000016");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId("default"), new SolutionId("default"), new SpiderId("validation-spider"), version),
            ct);

        using HttpResponseMessage missingTasksResp = await fixture.AdminHttp.PostAsJsonAsync(
            $"/v1/runs/{run.RunId}/tasks",
            new { operationId = "op.echo", sealInput = true },
            ct);
        Assert.Equal(HttpStatusCode.BadRequest, missingTasksResp.StatusCode);

        using HttpResponseMessage emptyTasksResp = await fixture.AdminHttp.PostAsJsonAsync(
            $"/v1/runs/{run.RunId}/tasks",
            new { tasks = Array.Empty<object>(), seal = false },
            ct);
        Assert.Equal(HttpStatusCode.BadRequest, emptyTasksResp.StatusCode);
    }

    private static TaskSubmissionItem MakeTaskItem(
        TenantId tenant,
        SolutionId sol,
        SpiderId spider,
        SpiderVersionId version,
        RunId runId,
        string businessKey)
    {
        TaskSpec spec = new(
            TaskKind.Operation,
            spider,
            version,
            "op.echo",
            "test.echo.v1",
            Encoding.UTF8.GetBytes($"{{\"key\":\"{businessKey}\"}}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: businessKey,
            tenantId: tenant,
            solutionId: sol,
            sourceId: "test-source",
            authorizationScope: "public");
        DedupKey dedup = DedupKeyFactory.CreateForTask(runId, spec);
        return new TaskSubmissionItem(spec, dedup);
    }

    private sealed class RoutingFixture : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly HttpClient _http;
        private readonly string _tempDir;
        private readonly NpgsqlDataSource? _pgDataSource;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDatabaseName;

        public IClusterCoordinator Coordinator { get; }
        public IFrontierStore FrontierStore { get; }
        public IRunStore RunStore { get; }
        public IOpenControlStore OpenControlStore { get; }
        public RemoteMaguireClient AdminClient { get; }
        public HttpClient AdminHttp => _http;

        private RoutingFixture(
            WebApplication app,
            HttpClient http,
            string tempDir,
            string? pgAdminConn,
            NpgsqlDataSource? pgDataSource,
            string? pgDatabaseName,
            IClusterCoordinator coordinator,
            IFrontierStore frontierStore,
            IRunStore runStore,
            IOpenControlStore openControlStore,
            RemoteMaguireClient adminClient)
        {
            _app = app;
            _http = http;
            _tempDir = tempDir;
            _pgAdminConn = pgAdminConn;
            _pgDataSource = pgDataSource;
            _pgDatabaseName = pgDatabaseName;
            Coordinator = coordinator;
            FrontierStore = frontierStore;
            RunStore = runStore;
            OpenControlStore = openControlStore;
            AdminClient = adminClient;
        }

        public static async Task<RoutingFixture> CreateAsync(BackendKind backend, int partitionCount, CancellationToken ct)
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"maguire-routing-{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);

            string? pgAdminConn = null;
            NpgsqlDataSource? pgDataSource = null;
            string? pgDbName = null;

            IClusterCoordinator coordinator;
            IClusterPartitionRebalancer rebalancer;
            IFrontierStore frontierStore;
            IRunStore runStore;
            IOpenControlStore openControlStore;
            IPluginRegistryStore pluginStore;
            ITriggerStore triggerStore;
            IOutboxStore outboxStore;
            ISubscriptionStore subscriptionStore;
            IAssetCatalogStore assetStore;
            IQuotaGrantAuthority quotaAuthority;
            IDatasetStore datasetStore;
            IHttpExchangeStore httpExchangeStore;

            if (backend == BackendKind.PostgreSql)
            {
                pgAdminConn = await TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
                pgDbName = $"maguire_routing_{Guid.NewGuid():N}";
                await using (NpgsqlConnection adminConn = new(pgAdminConn))
                {
                    await adminConn.OpenAsync(ct).ConfigureAwait(false);
                    await using NpgsqlCommand createCmd = new($"CREATE DATABASE \"{pgDbName}\";", adminConn);
                    await createCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                NpgsqlConnectionStringBuilder csb = new(pgAdminConn) { Database = pgDbName };
                pgDataSource = NpgsqlDataSource.Create(csb.ConnectionString);
                await PostgresDatabaseMigrator.MigrateAsync(pgDataSource, ct).ConfigureAwait(false);

                PostgresClusterCoordinator pgCoord = new(pgDataSource);
                PostgresFrontierStore pgFrontier = new(pgDataSource, new PostgresFrontierStoreOptions { PartitionCount = partitionCount });
                PostgresOpenControlStore pgOpen = new(pgDataSource);
                PostgresDeliveryStore pgDelivery = new(pgDataSource);
                coordinator = pgCoord;
                rebalancer = pgCoord;
                frontierStore = pgFrontier;
                runStore = pgFrontier;
                openControlStore = pgOpen;
                pluginStore = new PostgresPluginRegistryStore(pgDataSource);
                triggerStore = new PostgresTriggerStore(pgDataSource, partitionCount: partitionCount);
                outboxStore = pgDelivery;
                subscriptionStore = pgDelivery;
                assetStore = new PostgresAssetCatalogStore(pgDataSource);
                quotaAuthority = new PostgresQuotaGrantAuthority(pgDataSource);
                datasetStore = new PostgresDatasetStore(pgDataSource);
                httpExchangeStore = new PostgresHttpExchangeStore(pgDataSource);
            }
            else
            {
                string dbPath = Path.Combine(tempDir, "routing.db");
                string connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Private";
                await SqliteDatabaseMigrator.MigrateAsync(connStr, ct).ConfigureAwait(false);

                SqliteClusterCoordinator sqCoord = new(connStr);
                SqliteFrontierStore sqFrontier = new(connStr, new SqliteFrontierStoreOptions { PartitionCount = partitionCount });
                SqliteOpenControlStore sqOpen = new(connStr);
                SqliteDeliveryStore sqDelivery = new(connStr);
                coordinator = sqCoord;
                rebalancer = sqCoord;
                frontierStore = sqFrontier;
                runStore = sqFrontier;
                openControlStore = sqOpen;
                pluginStore = new SqlitePluginRegistryStore(connStr);
                triggerStore = new SqliteTriggerStore(connStr, partitionCount: partitionCount);
                outboxStore = sqDelivery;
                subscriptionStore = sqDelivery;
                assetStore = new SqliteAssetCatalogStore(connStr);
                quotaAuthority = new InMemoryQuotaGrantAuthority();
                datasetStore = new SqliteDatasetStore(connStr);
                httpExchangeStore = new SqliteHttpExchangeStore(connStr);
            }

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http1));

            MaguireApiSecurityOptions sec = new();
            sec.AddApiKey(AdminToken, "tenant-routing", isOperatorAdmin: true, "cluster:read", "cluster:write", "runs:read", "runs:write");
            MaguireServerOptions srv = new()
            {
                Role = MaguireHostRole.All,
                Storage = backend == BackendKind.PostgreSql ? MaguireStorageProvider.Postgres : MaguireStorageProvider.Sqlite,
                PackagesRoot = Path.Combine(tempDir, "packages"),
                PartitionCount = partitionCount,
            };

            builder.Services.AddMaguireOpenControlApi(sec, srv);
            builder.Services.AddSingleton(coordinator);
            builder.Services.AddSingleton(rebalancer);
            builder.Services.AddSingleton(frontierStore);
            builder.Services.AddSingleton(runStore);
            builder.Services.AddSingleton(openControlStore);
            builder.Services.AddSingleton(pluginStore);
            builder.Services.AddSingleton(triggerStore);
            builder.Services.AddSingleton<ITriggerEngine>(new CronTriggerEngine(triggerStore));
            builder.Services.AddSingleton(outboxStore);
            builder.Services.AddSingleton(subscriptionStore);
            builder.Services.AddSingleton(assetStore);
            builder.Services.AddSingleton<IObjectStore>(new LocalObjectStore(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "assets") }));
            builder.Services.AddSingleton(quotaAuthority);
            builder.Services.AddSingleton(datasetStore);
            builder.Services.AddSingleton(httpExchangeStore);
            builder.Services.AddSingleton<CollectibleAlcPluginLoader>();
            builder.Services.AddSingleton<AuthoritativePluginRegistry>(sp =>
                new AuthoritativePluginRegistry(sp.GetRequiredService<IPluginRegistryStore>(), sp.GetRequiredService<CollectibleAlcPluginLoader>()));

            WebApplication app = builder.Build();
            app.UseMaguireOpenControlAuth();
            app.MapMaguireOpenControlEndpoints();
            await app.StartAsync(ct).ConfigureAwait(false);

            string baseUrl = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First();
            HttpClient http = new() { BaseAddress = new Uri(baseUrl) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", AdminToken);
            RemoteMaguireClient adminClient = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(baseUrl),
                BearerToken = AdminToken,
            });

            return new RoutingFixture(
                app,
                http,
                tempDir,
                pgAdminConn,
                pgDataSource,
                pgDbName,
                coordinator,
                frontierStore,
                runStore,
                openControlStore,
                adminClient);
        }

        public async ValueTask DisposeAsync()
        {
            AdminClient.Dispose();
            _http.Dispose();
            await _app.StopAsync().ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
            if (_pgDataSource is not null)
            {
                await _pgDataSource.DisposeAsync().ConfigureAwait(false);
            }

            if (_pgAdminConn is not null && _pgDatabaseName is not null)
            {
                try
                {
                    await using NpgsqlConnection adminConn = new(_pgAdminConn);
                    await adminConn.OpenAsync().ConfigureAwait(false);
                    await using NpgsqlCommand terminateCmd = new($"""
                        SELECT pg_terminate_backend(pid)
                        FROM pg_stat_activity
                        WHERE datname = '{_pgDatabaseName}' AND pid <> pg_backend_pid();
                        """, adminConn);
                    await terminateCmd.ExecuteNonQueryAsync().ConfigureAwait(false);
                    await using NpgsqlCommand dropCmd = new($"DROP DATABASE IF EXISTS \"{_pgDatabaseName}\";", adminConn);
                    await dropCmd.ExecuteNonQueryAsync().ConfigureAwait(false);
                }
                catch
                {
                }
            }

            try
            {
                if (Directory.Exists(_tempDir))
                {
                    Directory.Delete(_tempDir, recursive: true);
                }
            }
            catch
            {
            }
        }
    }
}
