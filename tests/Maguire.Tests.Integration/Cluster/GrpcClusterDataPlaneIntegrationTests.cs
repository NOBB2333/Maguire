using System.Collections.Concurrent;
using System.Net;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Frontier;
using Maguire.Hosting.Api;
using Maguire.Hosting.Grpc;
using Maguire.Persistence.Sqlite;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Maguire.Tests.Integration.Cluster;

public sealed class GrpcClusterDataPlaneIntegrationTests
{
    [Fact]
    public async Task GrpcClusterDataPlane_EndToEnd_Register_Partition_Pull_Renew_Release_And_CommitBatch_Works_Over_Http2()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_grpc_dp_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        string? connStr = null;
        try
        {
            string dbPath = Path.Combine(tempRoot, "grpc_dp.db");
            connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Private";
            await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);

            await using SqliteFrontierStore frontierStore = new(connStr);
            SqliteOpenControlStore openControlStore = new(connStr);
            SqliteDeliveryStore deliveryStore = new(connStr);
            InMemoryClusterCoordinator coordinator = new();

            const string clusterToken = "grpc-dp-cluster-token";
            MaguireApiSecurityOptions securityOptions = new();
            securityOptions.AddApiKey(clusterToken, "tenant-grpc", isOperatorAdmin: true, "cluster:write", "runs:write");

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Services.AddSingleton(securityOptions);
            builder.Services.AddSingleton<IClusterCoordinator>(coordinator);
            builder.Services.AddSingleton<IOpenControlStore>(openControlStore);
            builder.Services.AddSingleton<IFrontierStore>(frontierStore);
            builder.Services.AddSingleton<IRunStore>(frontierStore);
            builder.Services.AddGrpc();
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, o => o.Protocols = HttpProtocols.Http2);
            });

            await using WebApplication app = builder.Build();
            app.MapMaguireClusterGrpcEndpoint();
            await app.StartAsync(ct);

            string grpcAddress = app.Services
                .GetRequiredService<IServer>()
                .Features
                .Get<IServerAddressesFeature>()!
                .Addresses
                .Single();

            WorkerIdentity worker = new(new WorkerId("grpc-worker-dp"), 1);
            SpiderVersionId spiderVersion = new("grpc.dp.spider", "1.0.0", "sha256:dp001");

            using GrpcClusterClient client = new(new GrpcClusterClientOptions
            {
                BaseAddress = new Uri(grpcAddress, UriKind.Absolute),
                BearerToken = clusterToken,
            });
            GrpcRemoteFrontierDataPlane dataPlane = new(client, worker);

            // 1. RegisterWorker + Heartbeat + AcquirePartition + RenewPartition
            WorkerState regState = await client.RegisterWorkerAsync(worker, [spiderVersion], ct);
            Assert.Equal(WorkerState.Active, regState);
            Assert.True(await client.HeartbeatAsync(worker, 1, ct));

            PartitionOwnership? owned = await client.AcquirePartitionAsync(new PartitionId(0), worker, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(owned);
            Assert.Equal(worker.WorkerId, owned!.OwnerWorkerId);

            PartitionOwnership? renewedPart = await client.RenewPartitionAsync(
                new PartitionId(0),
                worker,
                owned.OwnerEpoch,
                TimeSpan.FromSeconds(45),
                ct);
            Assert.NotNull(renewedPart);

            // 2. Create Run & Submit an Operation task + a Handler task (with RequestSpec)
            RunRecord run = await frontierStore.CreateRunAsync(
                new CreateRunRequest(
                    new TenantId("tenant-grpc"),
                    new SolutionId("sol-grpc"),
                    new SpiderId("grpc-spider"),
                    spiderVersion,
                    IsInputSealed: false,
                    InitialState: RunState.Running),
                ct);

            TaskSpec opSpec = new(
                TaskKind.Operation,
                new SpiderId("grpc-spider"),
                spiderVersion,
                "catalog.crawl",
                "CatalogInput",
                Encoding.UTF8.GetBytes("{\"page\":1}"),
                largeInputRef: null,
                declarativeRequest: null,
                businessKey: "bk-op-1",
                new TenantId("tenant-grpc"),
                new SolutionId("sol-grpc"),
                "src-grpc",
                "tenant:tenant-grpc",
                priority: 2);

            RequestSpec reqSpec = new(
                "GET",
                new Uri("https://example.invalid/items/2", UriKind.Absolute),
                RequestTarget.ForSource("src-grpc", "https://example.invalid/items/2", authorizationScope: "tenant:tenant-grpc"),
                headers: new Dictionary<string, IReadOnlyList<string>> { ["x-custom"] = ["v1"] },
                handlerId: "item.parse");

            TaskSpec handlerSpec = new(
                TaskKind.Handler,
                new SpiderId("grpc-spider"),
                spiderVersion,
                "item.parse",
                "ItemInput",
                Encoding.UTF8.GetBytes("{\"sku\":\"SKU-2\"}"),
                largeInputRef: null,
                declarativeRequest: reqSpec,
                businessKey: "bk-handler-2",
                new TenantId("tenant-grpc"),
                new SolutionId("sol-grpc"),
                "src-grpc",
                "tenant:tenant-grpc",
                priority: 1);

            IReadOnlyList<TaskSubmissionReceipt> receipts = await frontierStore.SubmitAsync(
                run.RunId,
                [
                    new TaskSubmissionItem(opSpec, DedupKeyFactory.CreateForTask(run.RunId, opSpec)),
                    new TaskSubmissionItem(handlerSpec, DedupKeyFactory.CreateForTask(run.RunId, handlerSpec)),
                ],
                ct);
            Assert.Equal(2, receipts.Count);

            // 3. PullTasks over gRPC
            IReadOnlyList<LeasedTask> pulled = await dataPlane.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker, 4, AvailablePluginVersions: [spiderVersion]),
                TimeSpan.FromSeconds(30),
                ct);

            Assert.Equal(2, pulled.Count);
            LeasedTask leasedOp = Assert.Single(pulled, t => t.Spec.Kind == TaskKind.Operation);
            LeasedTask leasedHandler = Assert.Single(pulled, t => t.Spec.Kind == TaskKind.Handler);

            Assert.Equal("catalog.crawl", leasedOp.Spec.TargetName);
            Assert.Equal("{\"page\":1}", Encoding.UTF8.GetString(leasedOp.Spec.InputUtf8Json.Span));
            Assert.Equal("bk-op-1", leasedOp.Spec.BusinessKey);
            Assert.Equal(run.RunId, leasedOp.RunId);
            Assert.NotNull(leasedHandler.Spec.DeclarativeRequest);
            Assert.Equal("item.parse", leasedHandler.Spec.DeclarativeRequest!.HandlerId);
            Assert.Equal("v1", Assert.Single(leasedHandler.Spec.DeclarativeRequest.Headers["x-custom"]));

            // 4. RenewLeases over gRPC
            IReadOnlyList<LeaseRenewResult> leaseRenewals = await dataPlane.RenewLeasesAsync(
                worker,
                [
                    new LeaseRenewItem(leasedOp.TaskId, leasedOp.AttemptEpoch),
                    new LeaseRenewItem(leasedHandler.TaskId, leasedHandler.AttemptEpoch),
                ],
                TimeSpan.FromSeconds(60),
                ct);
            Assert.Equal(2, leaseRenewals.Count);
            Assert.All(leaseRenewals, r => Assert.True(r.Renewed));

            // 5. ReleaseTask over gRPC (RetryableFailure on Handler task)
            bool released = await dataPlane.ReleaseOrFailAsync(
                leasedHandler.TaskId,
                leasedHandler.AttemptEpoch,
                new AttemptOutcome(
                    AttemptOutcomeKind.RetryableFailure,
                    TaskEffects.Empty,
                    "Transient",
                    "Simulated retry release",
                    TimeSpan.Zero,
                    DateTimeOffset.UtcNow),
                ct);
            Assert.True(released);

            // 6. CommitBatch over gRPC (Result + Derived Child Task + Outbox Event)
            TaskSpec childSpec = new(
                TaskKind.Operation,
                new SpiderId("grpc-spider"),
                spiderVersion,
                "sku.detail",
                "SkuInput",
                Encoding.UTF8.GetBytes("{\"sku\":\"SKU-99\"}"),
                largeInputRef: null,
                declarativeRequest: null,
                businessKey: "bk-child-99",
                new TenantId("tenant-grpc"),
                new SolutionId("sol-grpc"),
                "src-grpc",
                "tenant:tenant-grpc",
                parentTaskId: leasedOp.TaskId);

            EventId outboxEventId = new(9001);
            TaskEffects opEffects = new(
                results: [new ResultEffect("CatalogResult", "{\"count\":1}"u8.ToArray(), "bk-op-1")],
                childTasks: [new ChildTaskEffect(childSpec, DedupKeyFactory.CreateForTask(run.RunId, childSpec))],
                remoteAssets: [],
                inlineAssets: [],
                domainEvents: [new DomainEventEffect(outboxEventId, "catalog.item.collected", "{\"sku\":\"SKU-99\"}"u8.ToArray(), DateTimeOffset.UtcNow)],
                checkpoints: [new CheckpointEffect("page-cursor", "{\"page\":1}"u8.ToArray(), 1)]);

            CommitBatchItem commitItem = new(
                leasedOp.TaskId,
                leasedOp.AttemptEpoch,
                leasedOp.RunGeneration ?? RunGeneration.Initial,
                new AttemptOutcome(AttemptOutcomeKind.Succeeded, opEffects, CompletedAtUtc: DateTimeOffset.UtcNow));

            CommitBatchGrpcResult commitRes = await client.CommitBatchAsync(worker, [commitItem], ct: ct);
            Assert.Single(commitRes.AcceptedTaskIds);
            Assert.Equal(leasedOp.TaskId, commitRes.AcceptedTaskIds[0]);
            Assert.Empty(commitRes.FencedTaskIds);
            Assert.Empty(commitRes.RejectedTaskIds);

            // Verify persisted state in SqliteFrontierStore & SqliteDeliveryStore
            RunProgressSnapshot? progress = await frontierStore.GetRunProgressAsync(run.RunId, ct);
            Assert.NotNull(progress);
            Assert.Equal(3, progress!.Discovered); // 2 initial + 1 derived child task!
            Assert.Equal(1, progress.Succeeded);
            Assert.NotNull(await deliveryStore.GetEventAsync(outboxEventId, ct));

            // 7. Stale commit attempt over gRPC MUST be fenced/rejected (0 side effects)
            CommitBatchGrpcResult staleCommit = await client.CommitBatchAsync(worker, [commitItem], ct: ct);
            Assert.Empty(staleCommit.AcceptedTaskIds);
            Assert.Single(staleCommit.Results);
            Assert.False(staleCommit.Results[0].Committed);

            await app.StopAsync(ct);
        }
        finally
        {
            if (connStr is not null)
            {
                using SqliteConnection poolConn = new(SqliteDatabaseMigrator.NormalizeWalConnectionString(connStr));
                SqliteConnection.ClearPool(poolConn);
            }

            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }

    private sealed class InMemoryClusterCoordinator : IClusterCoordinator
    {
        private readonly ConcurrentDictionary<string, WorkerState> _workers = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<int, PartitionOwnership> _partitions = new();

        public ValueTask<WorkerState> RegisterWorkerAsync(WorkerIdentity worker, IReadOnlyList<SpiderVersionId> pluginVersions, CancellationToken ct = default, string? zone = null)
        {
            _workers[worker.WorkerId.Value] = WorkerState.Active;
            return ValueTask.FromResult(WorkerState.Active);
        }

        public ValueTask<bool> HeartbeatAsync(WorkerIdentity worker, long telemetrySequence, CancellationToken ct = default) =>
            ValueTask.FromResult(_workers.ContainsKey(worker.WorkerId.Value));

        public ValueTask<PartitionOwnership?> AcquirePartitionAsync(PartitionId partitionId, WorkerIdentity candidateOwner, TimeSpan leaseDuration, CancellationToken ct = default)
        {
            PartitionOwnership updated = _partitions.AddOrUpdate(
                partitionId.Value,
                _ => new PartitionOwnership(partitionId, candidateOwner.WorkerId, new OwnerEpoch(1), DateTimeOffset.UtcNow + leaseDuration, RebalancePhase.Active),
                (_, existing) => existing.LeaseExpiresAtUtc <= DateTimeOffset.UtcNow
                    ? new PartitionOwnership(partitionId, candidateOwner.WorkerId, existing.OwnerEpoch.Next(), DateTimeOffset.UtcNow + leaseDuration, RebalancePhase.Active)
                    : existing);
            return ValueTask.FromResult<PartitionOwnership?>(updated.OwnerWorkerId == candidateOwner.WorkerId ? updated : null);
        }

        public ValueTask<PartitionOwnership?> RenewPartitionAsync(PartitionId partitionId, WorkerIdentity currentOwner, OwnerEpoch expectedEpoch, TimeSpan leaseExtension, CancellationToken ct = default)
        {
            if (_partitions.TryGetValue(partitionId.Value, out PartitionOwnership? existing) &&
                existing.OwnerWorkerId == currentOwner.WorkerId &&
                existing.OwnerEpoch == expectedEpoch)
            {
                PartitionOwnership renewed = existing with { LeaseExpiresAtUtc = DateTimeOffset.UtcNow + leaseExtension };
                _partitions[partitionId.Value] = renewed;
                return ValueTask.FromResult<PartitionOwnership?>(renewed);
            }

            return ValueTask.FromResult<PartitionOwnership?>(null);
        }

        public ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<PartitionOwnership>>(_partitions.Values.ToArray());
    }
}
