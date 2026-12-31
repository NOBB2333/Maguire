using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Persistence.PostgreSql;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Tests.Integration.Plugins;
using Maguire.Transport.Http;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Cluster;

public sealed class HostMultiPartitionTransferIntegrationTests
{
    [Fact]
    public async Task Two_Workers_And_Coordinator_With_Four_Partitions_Relay_ShardTransfers_And_Finalize_Run()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (string adminConn, string dbName, string dbConn) = await DynamicPluginBuildHelper
            .CreateEphemeralPgDatabaseAsync("maguire_mp4", ct);
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_mp4_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            const int partitionCount = 4;
            const int childCount = 24;

            await using PostgresFrontierStore frontierStore = new(
                dbConn,
                new PostgresFrontierStoreOptions { PartitionCount = partitionCount });
            await frontierStore.InitializeAsync(ct);

            await using PostgresOpenControlStore openControlStore = new(dbConn);
            await using PostgresPluginRegistryStore regStore = new(dbConn);
            await using PostgresClusterCoordinator coordinatorStore = new(dbConn);
            await using PostgresQuotaGrantAuthority quotaAuthority = new(dbConn);

            string pluginSrc = """
                using System.Text;
                using System.Text.Json;
                using Maguire.Abstractions.Models;
                using Maguire.Sdk;

                namespace MultiPartPlugin;

                public sealed record RootSeedIn(int Count);
                public sealed record ChildItemIn(int Index);
                public sealed record ChildItemOut(int Index, long TaskId);

                [Spider("mp-spider")]
                public sealed class MultiPartitionSpider : Spider
                {
                    [SpiderOperation("mp.root")]
                    public async ValueTask RootAsync(RootSeedIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        for (int i = 0; i < input.Count; i++)
                        {
                            await ctx.EmitOperationAsync(
                                "mp.child",
                                new ChildItemIn(i),
                                businessKey: $"mp-item-{i:D3}",
                                cancellationToken: ct);
                        }
                    }

                    [SpiderOperation("mp.child")]
                    public async ValueTask ChildAsync(ChildItemIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        await ctx.EmitResultAsync(
                            new ChildItemOut(input.Index, ctx.TaskId.Value),
                            businessKey: $"mp-res-{input.Index:D3}",
                            idempotencyKey: $"mp-res-{input.Index:D3}",
                            cancellationToken: ct);
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "MultiPartPkg",
                "mp.pkg",
                "1.0.0",
                "mp-spider",
                "mp.root",
                pluginSrc);

            // Install and activate plugin via shared registry store
            using CollectibleAlcPluginLoader setupLoader = new();
            AuthoritativePluginRegistry setupRegistry = new(regStore, setupLoader);
            PluginVersionRecord pluginVer = await setupRegistry.InstallAndLoadDirectoryAsync(
                pkgDir,
                Path.Combine(tempRoot, "staged"),
                activate: true,
                ct: ct);

            // Build Worker 1 and Worker 2 runtimes sharing the same PG16 database
            WorkerIdentity w1Id = new(new WorkerId("mp-worker-1"), 1);
            WorkerIdentity w2Id = new(new WorkerId("mp-worker-2"), 1);

            await using WorkerRuntime w1 = CreateWorkerRuntime(
                w1Id, partitionCount, frontierStore, openControlStore, regStore, coordinatorStore, quotaAuthority);
            await using WorkerRuntime w2 = CreateWorkerRuntime(
                w2Id, partitionCount, frontierStore, openControlStore, regStore, coordinatorStore, quotaAuthority);

            RunCompletionNotifier coordNotifier = new();
            MaguireServerOptions coordOptions = new()
            {
                Role = MaguireHostRole.Coordinator,
                PartitionCount = partitionCount,
                CoordinatorSweepInterval = TimeSpan.FromMilliseconds(25),
                LeaseDuration = TimeSpan.FromSeconds(30),
            };

            using MaguireCoordinatorHostedService coordinatorSvc = new(
                frontierStore,
                frontierStore,
                openControlStore,
                coordNotifier,
                coordOptions,
                NullLogger<MaguireCoordinatorHostedService>.Instance,
                quotaAuthority: quotaAuthority);

            await coordinatorSvc.StartAsync(ct);
            await Task.WhenAll(w1.Service.StartAsync(ct), w2.Service.StartAsync(ct));

            try
            {
                // Wait until all 4 partitions are leased across the two workers.
                DateTimeOffset ownershipDeadline = DateTimeOffset.UtcNow.AddSeconds(15);
                bool bothAcquired = false;
                IReadOnlyList<PartitionOwnership> lastParts = [];
                while (DateTimeOffset.UtcNow < ownershipDeadline)
                {
                    lastParts = await coordinatorStore.GetPartitionsAsync(ct);
                    if (lastParts.Count == partitionCount &&
                        lastParts.Any(p => p.OwnerWorkerId == w1Id.WorkerId) &&
                        lastParts.Any(p => p.OwnerWorkerId == w2Id.WorkerId))
                    {
                        bothAcquired = true;
                        break;
                    }

                    await Task.Delay(25, ct);
                }

                Assert.True(
                    bothAcquired,
                    $"Both workers did not acquire all {partitionCount} partitions within 15s " +
                    $"(Count={lastParts.Count}, Owners=[{string.Join(", ", lastParts.Select(static p => $"{p.PartitionId.Value}:{p.OwnerWorkerId.Value}"))}]).");

                // Create and seed a Run with 1 root operation task; seal input after root submission.
                TenantId tenant = new("tenant-mp");
                SolutionId solution = new("sol-mp");
                SpiderId spider = new("mp-spider");

                RunRecord run = await frontierStore.CreateRunAsync(
                    new CreateRunRequest(tenant, solution, spider, pluginVer.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                    ct);

                TaskSpec rootSpec = new(
                    TaskKind.Operation,
                    spider,
                    pluginVer.VersionId,
                    "mp.root",
                    "mp.root.in.v1",
                    JsonSerializer.SerializeToUtf8Bytes(new { count = childCount }),
                    null,
                    null,
                    "mp-root",
                    tenant,
                    solution,
                    "default",
                    "public");

                await frontierStore.SubmitAsync(
                    run.RunId,
                    [new TaskSubmissionItem(rootSpec, Maguire.Frontier.DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
                    ct);
                await frontierStore.SealInputAsync(run.RunId, ct);

                DateTimeOffset runDeadline = DateTimeOffset.UtcNow.AddSeconds(20);
                RunRecord? finalRun = null;
                while (DateTimeOffset.UtcNow < runDeadline)
                {
                    finalRun = await frontierStore.GetRunAsync(run.RunId, ct);
                    if (finalRun?.State == RunState.Succeeded)
                    {
                        break;
                    }

                    await Task.Delay(30, ct);
                }

                Assert.NotNull(finalRun);
                Assert.Equal(RunState.Succeeded, finalRun.State);

                // Verify all 24 child results committed once
                IReadOnlyList<CommittedResultRecord> results = await frontierStore.QueryResultsAsync(run.RunId, ct: ct);
                Assert.Equal(childCount, results.Count);

                // Verify tasks actually spanned all 4 partitions, both Workers executed tasks, and ShardTransferRecord relay occurred
                await using NpgsqlConnection conn = new(dbConn);
                await conn.OpenAsync(ct);

                HashSet<string> executingWorkers = [];
                await using (NpgsqlCommand workerCmd = new("""
                    SELECT DISTINCT worker_id
                    FROM runtime.attempt
                    WHERE run_id = @run_id;
                    """, conn))
                {
                    workerCmd.Parameters.AddWithValue("@run_id", run.RunId.Value);
                    await using NpgsqlDataReader reader = await workerCmd.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                    {
                        executingWorkers.Add(reader.GetString(0));
                    }
                }

                Assert.Contains(w1Id.WorkerId.Value, executingWorkers);
                Assert.Contains(w2Id.WorkerId.Value, executingWorkers);

                HashSet<int> usedPartitions = [];
                await using (NpgsqlCommand partCmd = new("""
                    SELECT DISTINCT partition_id
                    FROM runtime.task
                    WHERE run_id = @run_id
                    ORDER BY partition_id;
                    """, conn))
                {
                    partCmd.Parameters.AddWithValue("@run_id", run.RunId.Value);
                    await using NpgsqlDataReader reader = await partCmd.ExecuteReaderAsync(ct);
                    while (await reader.ReadAsync(ct))
                    {
                        usedPartitions.Add(reader.GetInt32(0));
                    }
                }

                Assert.Equal(partitionCount, usedPartitions.Count);

                await using NpgsqlCommand ackTransferCmd = new("""
                    SELECT COUNT(*)
                    FROM frontier.shard_transfer
                    WHERE run_id = @run_id AND status = 1;
                    """, conn);
                ackTransferCmd.Parameters.AddWithValue("@run_id", run.RunId.Value);
                long ackedTransfers = Convert.ToInt64(await ackTransferCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
                Assert.True(ackedTransfers > 0, "Expected cross-partition child tasks to relay through frontier.shard_transfer.");

                await using NpgsqlCommand inboxCmd = new("""
                    SELECT COUNT(*)
                    FROM frontier.shard_transfer_inbox;
                    """, conn);
                long inboxCount = Convert.ToInt64(await inboxCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
                Assert.Equal(ackedTransfers, inboxCount);
            }
            finally
            {
                await Task.WhenAll(w1.Service.StopAsync(CancellationToken.None), w2.Service.StopAsync(CancellationToken.None));
                await coordinatorSvc.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }

            await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(adminConn, dbName);
        }
    }

    [Fact]
    public async Task Worker_Maintenance_Survives_Transient_RenewError_And_Cancels_On_PartitionLoss()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (string adminConn, string dbName, string dbConn) = await DynamicPluginBuildHelper
            .CreateEphemeralPgDatabaseAsync("maguire_maint", ct);
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_maint_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            await using PostgresFrontierStore innerFrontier = new(dbConn, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await innerFrontier.InitializeAsync(ct);

            await using PostgresOpenControlStore openControlStore = new(dbConn);
            await using PostgresPluginRegistryStore regStore = new(dbConn);
            await using PostgresClusterCoordinator innerCoord = new(dbConn);
            await using PostgresQuotaGrantAuthority quotaAuthority = new(dbConn);

            TaskCompletionSource taskStartedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource taskCancelledTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

            string pluginSrc = """
                using System.Threading;
                using System.Threading.Tasks;
                using Maguire.Sdk;

                namespace MaintPlugin;

                [Spider("maint-spider")]
                public sealed class MaintSpider : Spider
                {
                    [SpiderOperation("maint.wait")]
                    public async ValueTask WaitAsync(object input, SpiderContext ctx, CancellationToken ct)
                    {
                        await Task.Delay(Timeout.Infinite, ct);
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "MaintPkg",
                "maint.pkg",
                "1.0.0",
                "maint-spider",
                "maint.wait",
                pluginSrc);

            using CollectibleAlcPluginLoader loader = new();
            AuthoritativePluginRegistry registry = new(regStore, loader);
            PluginVersionRecord pluginVer = await registry.InstallAndLoadDirectoryAsync(
                pkgDir,
                Path.Combine(tempRoot, "staged"),
                activate: true,
                ct: ct);

            // Wrap frontier + coordinator to inject 1 transient RenewLeasesAsync exception and then force partition loss!
            FaultyMaintenanceFrontierProxy frontierProxy = new(innerFrontier, () => taskStartedTcs.TrySetResult());
            FaultyPartitionCoordinatorProxy coordProxy = new(innerCoord);

            WorkerIdentity wid = new(new WorkerId("maint-worker"), 1);
            await using ClusterResourceGovernor governor = new(wid, quotaAuthority);
            InMemorySessionManager sessions = new();
            using HttpTransport transport = new(new HttpTransportOptions(), new EndpointSecurityValidator(new EndpointSecurityPolicy()));
            RequestExecutor reqExec = new(governor, sessions, transport);
            ISpiderPackageExecutor pkgExec = loader.CreatePackageExecutor(reqExec);

            ExecutionEngine engine = new(
                pkgExec,
                reqExec,
                sessions,
                governor,
                resultPipeline: null,
                frontierStore: frontierProxy,
                workerIdentity: wid);

            RunCompletionNotifier notifier = new();
            MaguireServerOptions opts = new()
            {
                Role = MaguireHostRole.Worker,
                WorkerId = wid.WorkerId.Value,
                WorkerIncarnation = wid.Incarnation,
                PartitionCount = 1,
                WorkerConcurrency = 2,
                LeaseDuration = TimeSpan.FromMilliseconds(1200), // renew tick ~400ms
                IdlePollInterval = TimeSpan.FromMilliseconds(15),
            };

            using MaguireWorkerHostedService workerSvc = new(
                frontierProxy,
                innerFrontier,
                openControlStore,
                engine,
                registry,
                coordProxy,
                notifier,
                opts,
                NullLogger<MaguireWorkerHostedService>.Instance,
                sessionManager: sessions,
                resourceGovernor: governor);

            // Submit a long-running task that waits for cancellation
            TenantId tenant = new("t-maint");
            SolutionId solution = new("s-maint");
            SpiderId spider = new("maint-spider");
            RunRecord run = await innerFrontier.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, pluginVer.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                ct);
            TaskSpec spec = new(
                TaskKind.Operation,
                spider,
                pluginVer.VersionId,
                "maint.wait",
                "maint.in.v1",
                Encoding.UTF8.GetBytes("{}"),
                null,
                null,
                "maint-task-1",
                tenant,
                solution,
                "default",
                "public");
            await innerFrontier.SubmitAsync(
                run.RunId,
                [new TaskSubmissionItem(spec, Maguire.Frontier.DedupKeyFactory.CreateForTask(run.RunId, spec))],
                ct);
            await innerFrontier.SealInputAsync(run.RunId, ct);

            frontierProxy.OnCancelledCommit = () => taskCancelledTcs.TrySetResult();

            await workerSvc.StartAsync(ct);
            try
            {
                await taskStartedTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

                // 1. Inject a transient RenewLeasesAsync error and wait > 2 renew ticks:
                //    maintenance loop MUST survive and continue renewing!
                frontierProxy.ThrowNextRenewals = 1;
                DateTimeOffset renewWaitDeadline = DateTimeOffset.UtcNow.AddSeconds(6);
                while (DateTimeOffset.UtcNow < renewWaitDeadline && frontierProxy.SuccessfulRenewCount < 2)
                {
                    await Task.Delay(50, ct);
                }

                Assert.True(frontierProxy.SuccessfulRenewCount >= 2, "Maintenance loop died instead of surviving transient RenewLeasesAsync error.");
                Assert.False(taskCancelledTcs.Task.IsCompleted);

                // 2. Now simulate partition ownership loss -> Worker MUST immediately cancel the in-flight task!
                coordProxy.RejectPartitionRenew = true;
                await taskCancelledTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
            }
            finally
            {
                await workerSvc.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }

            await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(adminConn, dbName);
        }
    }

    private static WorkerRuntime CreateWorkerRuntime(
        WorkerIdentity workerIdentity,
        int partitionCount,
        PostgresFrontierStore frontierStore,
        PostgresOpenControlStore openControlStore,
        PostgresPluginRegistryStore regStore,
        PostgresClusterCoordinator clusterCoordinator,
        PostgresQuotaGrantAuthority quotaAuthority)
    {
        CollectibleAlcPluginLoader loader = new();
        AuthoritativePluginRegistry registry = new(regStore, loader);
        ClusterResourceGovernor governor = new(workerIdentity, quotaAuthority);
        InMemorySessionManager sessions = new();
        HttpTransport transport = new(new HttpTransportOptions(), new EndpointSecurityValidator(new EndpointSecurityPolicy()));
        RequestExecutor reqExec = new(governor, sessions, transport);
        ISpiderPackageExecutor pkgExec = loader.CreatePackageExecutor(reqExec);
        ExecutionEngine engine = new(
            pkgExec,
            reqExec,
            sessions,
            governor,
            resultPipeline: null,
            frontierStore: frontierStore,
            workerIdentity: workerIdentity);

        RunCompletionNotifier notifier = new();
        MaguireServerOptions options = new()
        {
            Role = MaguireHostRole.Worker,
            WorkerId = workerIdentity.WorkerId.Value,
            WorkerIncarnation = workerIdentity.Incarnation,
            PartitionCount = partitionCount,
            WorkerConcurrency = 4,
            ClaimBatchSize = 4,
            IdlePollInterval = TimeSpan.FromMilliseconds(20),
            LeaseDuration = TimeSpan.FromSeconds(30),
        };

        MaguireWorkerHostedService service = new(
            frontierStore,
            frontierStore,
            openControlStore,
            engine,
            registry,
            clusterCoordinator,
            notifier,
            options,
            NullLogger<MaguireWorkerHostedService>.Instance,
            sessionManager: sessions,
            resourceGovernor: governor);

        return new WorkerRuntime(service, governor, transport, loader);
    }

    private sealed class WorkerRuntime(
        MaguireWorkerHostedService service,
        ClusterResourceGovernor governor,
        HttpTransport transport,
        CollectibleAlcPluginLoader loader) : IAsyncDisposable
    {
        public MaguireWorkerHostedService Service { get; } = service;

        public async ValueTask DisposeAsync()
        {
            Service.Dispose();
            await governor.DisposeAsync();
            transport.Dispose();
            loader.Dispose();
        }
    }

    private sealed class FaultyMaintenanceFrontierProxy(
        PostgresFrontierStore inner,
        Action onClaimed) : IFrontierStore, IPartitionFencedFrontierStore
    {
        private int _throwNextRenewals;
        private int _successfulRenewCount;

        public int ThrowNextRenewals
        {
            get => Volatile.Read(ref _throwNextRenewals);
            set => Volatile.Write(ref _throwNextRenewals, value);
        }

        public int SuccessfulRenewCount => Volatile.Read(ref _successfulRenewCount);
        public Action? OnCancelledCommit { get; set; }

        public ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(RunId runId, IReadOnlyList<TaskSubmissionItem> items, CancellationToken ct = default) =>
            inner.SubmitAsync(runId, items, ct);

        public async ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(TaskClaimRequest request, TimeSpan leaseDuration, CancellationToken ct = default)
        {
            IReadOnlyList<LeasedTask> claimed = await inner.ClaimAsync(request, leaseDuration, ct).ConfigureAwait(false);
            if (claimed.Count > 0)
            {
                onClaimed();
            }

            return claimed;
        }

        public async ValueTask<IReadOnlyList<LeasedTask>> ClaimFencedAsync(TaskClaimRequest request, WorkerId expectedOwner, OwnerEpoch expectedOwnerEpoch, TimeSpan leaseDuration, CancellationToken ct = default)
        {
            IReadOnlyList<LeasedTask> claimed = await inner.ClaimFencedAsync(request, expectedOwner, expectedOwnerEpoch, leaseDuration, ct).ConfigureAwait(false);
            if (claimed.Count > 0)
            {
                onClaimed();
            }

            return claimed;
        }

        public async ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(WorkerIdentity worker, IReadOnlyList<LeaseRenewItem> items, TimeSpan leaseExtension, CancellationToken ct = default)
        {
            if (Interlocked.Decrement(ref _throwNextRenewals) >= 0)
            {
                throw new TimeoutException("Simulated transient PG renewal error");
            }

            Interlocked.Exchange(ref _throwNextRenewals, 0);
            IReadOnlyList<LeaseRenewResult> res = await inner.RenewLeasesAsync(worker, items, leaseExtension, ct).ConfigureAwait(false);
            Interlocked.Increment(ref _successfulRenewCount);
            return res;
        }

        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(IReadOnlyList<CommitBatchItem> items, CancellationToken ct = default)
        {
            NotifyCancelledIfPresent(items);
            return inner.CommitBatchAsync(items, ct);
        }

        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchFencedAsync(PartitionId partitionId, WorkerId expectedOwner, OwnerEpoch expectedOwnerEpoch, IReadOnlyList<CommitBatchItem> items, IReadOnlyList<ShardTransferRecord>? outgoingTransfers = null, CancellationToken ct = default)
        {
            NotifyCancelledIfPresent(items);
            return inner.CommitBatchFencedAsync(partitionId, expectedOwner, expectedOwnerEpoch, items, outgoingTransfers, ct);
        }

        private void NotifyCancelledIfPresent(IReadOnlyList<CommitBatchItem> items)
        {
            if (items.Any(static i => i.Outcome.Kind == AttemptOutcomeKind.Cancelled))
            {
                OnCancelledCommit?.Invoke();
            }
        }

        public ValueTask<bool> ReleaseOrFailAsync(GlobalTaskId taskId, AttemptEpoch epoch, AttemptOutcome outcome, CancellationToken ct = default) =>
            inner.ReleaseOrFailAsync(taskId, epoch, outcome, ct);

        public ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int maxBatch, CancellationToken ct = default) =>
            inner.RecoverExpiredLeasesAsync(utcNow, maxBatch, ct);

        public ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            inner.QueryTaskAsync(taskId, ct);

        public ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default) =>
            inner.GetRunProgressAsync(runId, ct);
    }

    private sealed class FaultyPartitionCoordinatorProxy(IClusterCoordinator inner) : IClusterCoordinator
    {
        public bool RejectPartitionRenew { get; set; }

        public ValueTask<WorkerState> RegisterWorkerAsync(WorkerIdentity worker, IReadOnlyList<SpiderVersionId> pluginVersions, CancellationToken ct = default, string? zone = null) =>
            inner.RegisterWorkerAsync(worker, pluginVersions, ct, zone);

        public ValueTask<bool> HeartbeatAsync(WorkerIdentity worker, long telemetrySequence, CancellationToken ct = default) =>
            inner.HeartbeatAsync(worker, telemetrySequence, ct);

        public ValueTask<PartitionOwnership?> AcquirePartitionAsync(PartitionId partitionId, WorkerIdentity candidateOwner, TimeSpan leaseDuration, CancellationToken ct = default) =>
            RejectPartitionRenew ? ValueTask.FromResult<PartitionOwnership?>(null) : inner.AcquirePartitionAsync(partitionId, candidateOwner, leaseDuration, ct);

        public ValueTask<PartitionOwnership?> RenewPartitionAsync(PartitionId partitionId, WorkerIdentity currentOwner, OwnerEpoch expectedEpoch, TimeSpan leaseExtension, CancellationToken ct = default) =>
            RejectPartitionRenew ? ValueTask.FromResult<PartitionOwnership?>(null) : inner.RenewPartitionAsync(partitionId, currentOwner, expectedEpoch, leaseExtension, ct);

        public ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default) =>
            inner.GetPartitionsAsync(ct);
    }

    [Fact]
    public async Task CliServe_MultiProcess_FourPartitions_Api_Coordinator_TwoWorkers_Executes_EndToEnd_P1_2()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (string adminConn, string dbName, string dbConn) = await DynamicPluginBuildHelper
            .CreateEphemeralPgDatabaseAsync("maguire_cli_mp4", ct);
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_cli_mp4_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string packagesRoot = Path.Combine(tempRoot, "packages");
        Directory.CreateDirectory(packagesRoot);

        List<Process> spawned = [];
        try
        {
            await PostgresDatabaseMigrator.MigrateAsync(dbConn, ct);

            string pluginSrc = """
                using Maguire.Abstractions.Models;
                using Maguire.Sdk;

                namespace CliMpPlugin;

                public sealed record CliRootIn(int Count);
                public sealed record CliChildIn(int Index);
                public sealed record CliChildOut(int Index, long TaskId);

                [Spider("cli-mp-spider")]
                public sealed class CliMultiPartitionSpider : Spider
                {
                    [SpiderOperation("cli.mp.root", IsOpenApi = true)]
                    public async ValueTask RootAsync(CliRootIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        for (int i = 0; i < input.Count; i++)
                        {
                            await ctx.EmitOperationAsync(
                                "cli.mp.child",
                                new CliChildIn(i),
                                businessKey: $"cli-mp-item-{i:D3}",
                                cancellationToken: ct);
                        }
                    }

                    [SpiderOperation("cli.mp.child", IsOpenApi = true)]
                    public async ValueTask ChildAsync(CliChildIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        await ctx.EmitResultAsync(
                            new CliChildOut(input.Index, ctx.TaskId.Value),
                            businessKey: $"cli-mp-res-{input.Index:D3}",
                            idempotencyKey: $"cli-mp-res-{input.Index:D3}",
                            cancellationToken: ct);
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "CliMpPkg",
                "cli.mp.pkg",
                "1.0.0",
                "cli-mp-spider",
                "cli.mp.root",
                pluginSrc);
            string archivePath = Path.Combine(tempRoot, "cli.mp.pkg.1.0.0.mspider");
            SpiderPackagePacker.PackDirectory(pkgDir, archivePath);

            string hostDll = FindMaguireHostDll();
            const string token = "cli-mp-token";
            const string apiKeys = $"{token}=tenant-cli-mp:true:spiders:write,runs:write,policies:write";
            string masterKey = Convert.ToBase64String(System.Security.Cryptography.RandomNumberGenerator.GetBytes(32));

            (Process apiProc, string apiUrl) = await StartHostCliProcessAsync(
                hostDll,
                ["serve", "--role", "api", "--storage", "postgres", "--connection", dbConn, "--packages-root", packagesRoot, "--port", "0", "--partitions", "4", "--api-keys", apiKeys, "--secret-master-key", masterKey, "--print-ready-json"],
                ct);
            spawned.Add(apiProc);

            (Process coordProc, _) = await StartHostCliProcessAsync(
                hostDll,
                ["serve", "--role", "coordinator", "--storage", "postgres", "--connection", dbConn, "--packages-root", packagesRoot, "--port", "0", "--partitions", "4", "--secret-master-key", masterKey, "--print-ready-json"],
                ct);
            spawned.Add(coordProc);

            (Process w1Proc, _) = await StartHostCliProcessAsync(
                hostDll,
                ["serve", "--role", "worker", "--storage", "postgres", "--connection", dbConn, "--packages-root", packagesRoot, "--port", "0", "--partitions", "4", "--worker-id", "cli-mp-w1", "--incarnation", "1", "--secret-master-key", masterKey, "--print-ready-json"],
                ct);
            spawned.Add(w1Proc);

            (Process w2Proc, _) = await StartHostCliProcessAsync(
                hostDll,
                ["serve", "--role", "worker", "--storage", "postgres", "--connection", dbConn, "--packages-root", packagesRoot, "--port", "0", "--partitions", "4", "--worker-id", "cli-mp-w2", "--incarnation", "1", "--secret-master-key", masterKey, "--print-ready-json"],
                ct);
            spawned.Add(w2Proc);

            using HttpClient http = new() { BaseAddress = new Uri(apiUrl, UriKind.Absolute), Timeout = TimeSpan.FromSeconds(15) };
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);

            // Wait until both CLI workers are registered and Active before installing plugin.
            DateTimeOffset workerDeadline = DateTimeOffset.UtcNow.AddSeconds(15);
            bool bothWorkersActive = false;
            HashSet<string> activeWorkers = [];
            while (DateTimeOffset.UtcNow < workerDeadline)
            {
                using HttpResponseMessage workersResp = await http.GetAsync("/v1/workers", ct);
                if (workersResp.IsSuccessStatusCode)
                {
                    using JsonDocument wDoc = JsonDocument.Parse(await workersResp.Content.ReadAsStringAsync(ct));
                    HashSet<string> currentActive = [];
                    foreach (JsonElement item in wDoc.RootElement.GetProperty("items").EnumerateArray())
                    {
                        string? wid = item.TryGetProperty("workerId", out JsonElement wEl) ? wEl.GetString() : null;
                        string? state = item.TryGetProperty("state", out JsonElement sEl) ? sEl.GetString() : null;
                        if (!string.IsNullOrWhiteSpace(wid) && string.Equals(state, "Active", StringComparison.Ordinal))
                        {
                            currentActive.Add(wid);
                        }
                    }

                    activeWorkers = currentActive;
                    if (activeWorkers.Contains("cli-mp-w1") && activeWorkers.Contains("cli-mp-w2"))
                    {
                        bothWorkersActive = true;
                        break;
                    }
                }

                await Task.Delay(50, ct);
            }

            Assert.True(
                bothWorkersActive,
                $"Both CLI workers did not become Active within 15s (Active=[{string.Join(", ", activeWorkers)}]).");

            // Install & activate plugin via API (workers only acquire partitions once at least one plugin version is loaded).
            using HttpResponseMessage installResp = await http.PostAsJsonAsync(
                "/v1/spiders",
                new { sourcePath = archivePath, activate = true },
                ct);
            Assert.True(installResp.IsSuccessStatusCode, await installResp.Content.ReadAsStringAsync(ct));

            // Wait until both workers have acquired all 4 partitions
            DateTimeOffset partDeadline = DateTimeOffset.UtcNow.AddSeconds(25);
            bool bothAcquired = false;
            int lastPartCount = 0;
            HashSet<string> lastOwners = [];
            while (DateTimeOffset.UtcNow < partDeadline)
            {
                using HttpResponseMessage partResp = await http.GetAsync("/v1/partitions", ct);
                if (partResp.IsSuccessStatusCode)
                {
                    using JsonDocument pDoc = JsonDocument.Parse(await partResp.Content.ReadAsStringAsync(ct));
                    JsonElement items = pDoc.RootElement.GetProperty("items");
                    HashSet<string> owners = [];
                    foreach (JsonElement item in items.EnumerateArray())
                    {
                        if (item.TryGetProperty("ownerWorkerId", out JsonElement ow) && ow.ValueKind == JsonValueKind.String)
                        {
                            owners.Add(ow.GetString()!);
                        }
                    }

                    lastPartCount = items.GetArrayLength();
                    lastOwners = owners;
                    if (lastPartCount == 4 && owners.Contains("cli-mp-w1") && owners.Contains("cli-mp-w2"))
                    {
                        bothAcquired = true;
                        break;
                    }
                }

                await Task.Delay(100, ct);
            }

            Assert.True(
                bothAcquired,
                $"Both CLI workers did not acquire all 4 partitions within 25s " +
                $"(PartitionCount={lastPartCount}, Owners=[{string.Join(", ", lastOwners)}]).");

            // Create Run with multiple root tasks routed across 4 partitions via API --partitions 4
            var initialTasks = Enumerable.Range(0, 8).Select(i => new
            {
                kind = "Operation",
                targetName = "cli.mp.root",
                businessKey = $"cli-root-{i}",
                input = new { count = 3 },
            }).ToArray();

            using HttpResponseMessage runResp = await http.PostAsJsonAsync(
                "/v1/runs",
                new
                {
                    spiderId = "cli-mp-spider",
                    sealInput = true,
                    tasks = initialTasks,
                },
                ct);
            Assert.Equal(HttpStatusCode.Created, runResp.StatusCode);
            using JsonDocument runDoc = JsonDocument.Parse(await runResp.Content.ReadAsStringAsync(ct));
            string runIdStr = runDoc.RootElement.GetProperty("runId").GetString()!;
            long runId = long.Parse(runIdStr, CultureInfo.InvariantCulture);

            DateTimeOffset runDeadline = DateTimeOffset.UtcNow.AddSeconds(45);
            string finalState = string.Empty;
            while (DateTimeOffset.UtcNow < runDeadline)
            {
                using HttpResponseMessage statusResp = await http.GetAsync($"/v1/runs/{runIdStr}", ct);
                Assert.Equal(HttpStatusCode.OK, statusResp.StatusCode);
                using JsonDocument stDoc = JsonDocument.Parse(await statusResp.Content.ReadAsStringAsync(ct));
                finalState = stDoc.RootElement.GetProperty("state").GetString()!;
                if (finalState == "Succeeded")
                {
                    break;
                }

                await Task.Delay(100, ct);
            }

            Assert.Equal("Succeeded", finalState);

            await using NpgsqlConnection pgConn = new(dbConn);
            await pgConn.OpenAsync(ct);

            HashSet<int> usedPartitions = [];
            await using (NpgsqlCommand partCmd = new(
                "SELECT DISTINCT partition_id FROM runtime.task WHERE run_id = @run_id ORDER BY partition_id;",
                pgConn))
            {
                partCmd.Parameters.AddWithValue("@run_id", runId);
                await using NpgsqlDataReader reader = await partCmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    usedPartitions.Add(reader.GetInt32(0));
                }
            }

            Assert.Equal(4, usedPartitions.Count);

            HashSet<string> workersExecuted = [];
            await using (NpgsqlCommand wCmd = new(
                "SELECT DISTINCT worker_id FROM runtime.attempt WHERE run_id = @run_id;",
                pgConn))
            {
                wCmd.Parameters.AddWithValue("@run_id", runId);
                await using NpgsqlDataReader reader = await wCmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    workersExecuted.Add(reader.GetString(0));
                }
            }

            Assert.Contains("cli-mp-w1", workersExecuted);
            Assert.Contains("cli-mp-w2", workersExecuted);
        }
        finally
        {
            foreach (Process p in spawned)
            {
                try
                {
                    if (!p.HasExited)
                    {
                        p.Kill(entireProcessTree: true);
                        await p.WaitForExitAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(5), CancellationToken.None);
                    }
                }
                catch
                {
                }
                finally
                {
                    p.Dispose();
                }
            }

            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName);
            if (Directory.Exists(tempRoot))
            {
                try
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
                catch
                {
                }
            }
        }
    }

    private static async Task DropPgDatabaseAsync(string adminConn, string dbName)
    {
        await using NpgsqlConnection admin = new(adminConn);
        await admin.OpenAsync();
        await using NpgsqlCommand dropCmd = new($"DROP DATABASE IF EXISTS \"{dbName}\" WITH (FORCE);", admin);
        await dropCmd.ExecuteNonQueryAsync();
    }

    private static async Task<(Process Proc, string HttpUrl)> StartHostCliProcessAsync(
        string hostDll,
        IReadOnlyList<string> args,
        CancellationToken ct)
    {
        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("exec");
        psi.ArgumentList.Add(hostDll);
        foreach (string a in args)
        {
            psi.ArgumentList.Add(a);
        }

        Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start Maguire.Host CLI process.");
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync(ct);

        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(20));
        string? readyLine = await proc.StandardOutput.ReadLineAsync(timeoutCts.Token);
        if (string.IsNullOrWhiteSpace(readyLine))
        {
            string stderr = string.Empty;
            try
            {
                stderr = await stderrTask.WaitAsync(TimeSpan.FromSeconds(3), ct);
            }
            catch
            {
            }

            string exitInfo = proc.HasExited ? $"exitCode={proc.ExitCode}" : "stillRunning";
            throw new InvalidOperationException(
                $"Maguire.Host CLI exited before emitting ready JSON ({exitInfo}). stderr: {stderr}");
        }

        using JsonDocument doc = JsonDocument.Parse(readyLine);
        return (proc, doc.RootElement.GetProperty("httpUrl").GetString()!);
    }

    private static string FindMaguireHostDll()
    {
        string repoRoot = DynamicPluginBuildHelper.FindRepoRoot();
        string releaseDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Release", "net11.0", "Maguire.Host.dll");
        if (File.Exists(releaseDll))
        {
            return releaseDll;
        }

        string debugDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Debug", "net11.0", "Maguire.Host.dll");
        if (File.Exists(debugDll))
        {
            return debugDll;
        }

        throw new FileNotFoundException($"Could not find Maguire.Host.dll at '{releaseDll}' or '{debugDll}'.");
    }
}
