using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Cluster;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Cluster;

public sealed class MultiShardClusterIntegrationTests
{
    [Fact]
    public async Task MultiShard_Two_Postgres16_Databases_Three_Coordinators_Four_Workers_EndToEnd()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbShard0 = $"maguire_test_s0_{Guid.NewGuid():N}"[..27];
        string dbShard1 = $"maguire_test_s1_{Guid.NewGuid():N}"[..27];

        await CreatePgDatabaseAsync(adminConn, dbShard0, ct);
        await CreatePgDatabaseAsync(adminConn, dbShard1, ct);

        try
        {
            string conn0 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard0 }.ConnectionString;
            string conn1 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard1 }.ConnectionString;

            await using PostgresFrontierStore shard0Store = new(conn0, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await using PostgresFrontierStore shard1Store = new(conn1, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await shard0Store.InitializeAsync(ct);
            await shard1Store.InitializeAsync(ct);

            // 3 Coordinator instances coordinating partition leases and route manifest
            await using PostgresClusterCoordinator coordA = new(conn0, "shard-0");
            await using PostgresClusterCoordinator coordB = new(conn0, "shard-0");
            await using PostgresClusterCoordinator coordC = new(conn1, "shard-1");

            ShardRouteManifest manifest = ShardRouter.CreateUniformManifest(1, 1024, ["shard-0", "shard-1"]);
            Assert.True(await coordA.SaveRouteManifestAsync(manifest, expectedPreviousRevision: 0, ct));
            ShardRouter router = new(manifest);

            WorkerIdentity coordIdentityA = new(new WorkerId("coord-a"), 1);
            WorkerIdentity coordIdentityB = new(new WorkerId("coord-b"), 1);
            WorkerIdentity coordIdentityC = new(new WorkerId("coord-c"), 1);
            SpiderVersionId spiderVersion = new("MultiShard.Catalog", "1.0.0", "sha256:multishard");

            await coordA.RegisterWorkerAsync(coordIdentityA, [spiderVersion], ct);
            await coordB.RegisterWorkerAsync(coordIdentityB, [spiderVersion], ct);
            await coordC.RegisterWorkerAsync(coordIdentityC, [spiderVersion], ct);

            PartitionOwnership? p0Owner = await coordA.AcquirePartitionAsync(new PartitionId(0), coordIdentityA, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p0Owner);
            // Competing coordinator cannot steal an unexpired active partition lease
            PartitionOwnership? p0Steal = await coordB.AcquirePartitionAsync(new PartitionId(0), coordIdentityB, TimeSpan.FromSeconds(15), ct);
            Assert.Null(p0Steal);

            PartitionOwnership? p1Owner = await coordC.AcquirePartitionAsync(new PartitionId(0), coordIdentityC, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p1Owner);

            await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);
            for (int i = 1; i <= 24; i++)
            {
                server.Stats.ConfigureConditionalProduct($"MSKU-{i:D3}", 50.00m + i, "v1");
            }

            TenantId tenant = new("tenant-ms");
            SolutionId solution = new("sol-ms");
            SpiderId spider = new("catalog-ms");

            RunRecord run0 = await shard0Store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVersion, new RunId(7001), IsInputSealed: false, RunState.Running),
                ct);
            RunRecord run1 = await shard1Store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVersion, new RunId(7001), IsInputSealed: false, RunState.Running),
                ct);

            // Submit 1 root seed task on shard-0
            TaskSpec seedSpec = new(
                TaskKind.Operation,
                spider,
                spiderVersion,
                "SeedCatalog",
                "seed.v1",
                Encoding.UTF8.GetBytes("{\"count\":24}"),
                null,
                null,
                "seed-root",
                tenant,
                solution,
                "catalog",
                "public");
            DedupScope seedScope = new(tenant, DedupScopeKind.Run, "7001", "catalog", "public", "SeedCatalog");
            DedupKey seedKey = new(seedScope, Encoding.UTF8.GetBytes("seed-root"), new UInt128(1, 2)); // even -> partition 0

            await shard0Store.SubmitAsync(run0.RunId, [new TaskSubmissionItem(seedSpec, seedKey)], ct);

            // Claim and execute root task on shard-0: derive 24 child tasks (with duplicates!) routed via ShardRouter
            IReadOnlyList<LeasedTask> rootClaim = await shard0Store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), coordIdentityA, 4),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            LeasedTask rootTask = Assert.Single(rootClaim);

            List<ChildTaskEffect> localShard0Children = [];
            List<ShardTransferRecord> crossShardToShard1 = [];
            HashSet<string> expectedSkus = [];

            // Submit each SKU twice (testing dedup across shard-0 local and shard-1 cross-shard)
            for (int pass = 0; pass < 2; pass++)
            {
                for (int i = 1; i <= 24; i++)
                {
                    string sku = $"MSKU-{i:D3}";
                    expectedSkus.Add(sku);

                    TaskSpec childSpec = new(
                        TaskKind.Operation,
                        spider,
                        spiderVersion,
                        "FetchProduct",
                        "prod.v1",
                        Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new { sku })),
                        null,
                        null,
                        sku,
                        tenant,
                        solution,
                        "catalog",
                        "public",
                        parentTaskId: rootTask.TaskId);

                    DedupScope childScope = new(tenant, DedupScopeKind.Run, "7001", "catalog", "public", "FetchProduct");
                    byte[] cKeyBytes = Encoding.UTF8.GetBytes(sku);
                    DedupKey cDedup = new(childScope, cKeyBytes, new UInt128(100, (ulong)i));
                    ShardRouteDecision decision = router.RouteDedupKey(cDedup, expectedRouteRevision: 1);

                    if (decision.ShardId == "shard-0")
                    {
                        localShard0Children.Add(new ChildTaskEffect(childSpec, cDedup));
                    }
                    else
                    {
                        crossShardToShard1.Add(new ShardTransferRecord(
                            TransferId: 0,
                            run0.RunId,
                            rootTask.TaskId,
                            SourceShardId: "shard-0",
                            TargetShardId: "shard-1",
                            decision.PartitionId,
                            childSpec,
                            cDedup,
                            ShardTransferStatus.Pending,
                            DateTimeOffset.UtcNow));
                    }
                }
            }

            Assert.NotEmpty(localShard0Children);
            Assert.NotEmpty(crossShardToShard1);

            TaskEffects rootEffects = new(
                [],
                localShard0Children,
                [],
                [],
                [],
                []);

            IReadOnlyList<CommitItemResult> rootCommit = await shard0Store.CommitBatchFencedAsync(
                new PartitionId(0),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                [new CommitBatchItem(rootTask.TaskId, rootTask.AttemptEpoch, run0.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, rootEffects))],
                crossShardToShard1,
                ct);
            Assert.True(Assert.Single(rootCommit).Committed);

            // Seal input on shard-0 while TransferPending > 0 -> TryFinalizeRunAsync MUST return null!
            await shard0Store.SealInputAsync(run0.RunId, ct);
            RunProgressSnapshot? progressWhilePending = await shard0Store.GetRunProgressAsync(run0.RunId, ct);
            Assert.NotNull(progressWhilePending);
            Assert.Equal(crossShardToShard1.Count, progressWhilePending.TransferPending);
            Assert.Null(await shard0Store.TryFinalizeRunAsync(run0.RunId, ct));

            // Drain cross-shard transfers idempotently to shard-1 (and test duplicate transfer delivery idempotency)
            CrossShardTransferCoordinator transferCoord = new(batchSize: 128);
            int drained = await transferCoord.DrainOnceAsync(
                shard0Store,
                targetShardId => targetShardId == "shard-1" ? shard1Store : shard0Store,
                ct);
            Assert.Equal(crossShardToShard1.Count, drained);

            // Verify TransferPending dropped to 0 on shard-0
            RunProgressSnapshot? progressAfterTransfer = await shard0Store.GetRunProgressAsync(run0.RunId, ct);
            Assert.Equal(0, progressAfterTransfer!.TransferPending);

            // Register 4 Workers across shard-0 (worker-1 owns P0, worker-2 owns P1) and shard-1 (worker-3 owns P0, worker-4 owns P1),
            // gracefully handing off P0 from coordA -> worker-1 and coordC -> worker-3 before workers claim.
            WorkerIdentity w1 = new(new WorkerId("worker-1"), 1);
            WorkerIdentity w2 = new(new WorkerId("worker-2"), 1);
            WorkerIdentity w3 = new(new WorkerId("worker-3"), 1);
            WorkerIdentity w4 = new(new WorkerId("worker-4"), 1);

            await coordA.RegisterWorkerAsync(w1, [spiderVersion], ct);
            await coordA.RegisterWorkerAsync(w2, [spiderVersion], ct);
            await coordC.RegisterWorkerAsync(w3, [spiderVersion], ct);
            await coordC.RegisterWorkerAsync(w4, [spiderVersion], ct);

            RebalanceCoordinator rebShard0 = new(coordA);
            await rebShard0.ExecuteGracefulTransferAsync(
                "ms-reb-s0-p0",
                new PartitionId(0),
                coordIdentityA.WorkerId,
                w1.WorkerId,
                p0Owner.OwnerEpoch,
                "{\"cursor\":\"s0\"}",
                TimeSpan.FromSeconds(15),
                ct: ct);
            Assert.NotNull(await coordA.AcquirePartitionAsync(new PartitionId(1), w2, TimeSpan.FromSeconds(15), ct));

            RebalanceCoordinator rebShard1 = new(coordC);
            await rebShard1.ExecuteGracefulTransferAsync(
                "ms-reb-s1-p0",
                new PartitionId(0),
                coordIdentityC.WorkerId,
                w3.WorkerId,
                p1Owner.OwnerEpoch,
                "{\"cursor\":\"s1\"}",
                TimeSpan.FromSeconds(15),
                ct: ct);
            Assert.NotNull(await coordC.AcquirePartitionAsync(new PartitionId(1), w4, TimeSpan.FromSeconds(15), ct));

            using HttpClient http = new() { BaseAddress = server.BaseUri };
            ConcurrentBag<(string Shard, string Sku)> executedResults = [];

            async Task RunWorkerAsync(WorkerIdentity worker, PartitionId ownedPartition, PostgresFrontierStore store)
            {
                while (true)
                {
                    IReadOnlyList<LeasedTask> claimed = await store.ClaimAsync(
                        new TaskClaimRequest(ownedPartition, worker, 4),
                        TimeSpan.FromSeconds(15),
                        ct);
                    if (claimed.Count == 0)
                    {
                        break;
                    }

                    List<CommitBatchItem> commits = [];
                    foreach (LeasedTask t in claimed)
                    {
                        using JsonDocument doc = JsonDocument.Parse(t.Spec.InputUtf8Json);
                        string sku = doc.RootElement.GetProperty("sku").GetString()!;
                        using HttpResponseMessage resp = await http.GetAsync($"/api/conditional-product/{sku}", ct);
                        resp.EnsureSuccessStatusCode();
                        byte[] payload = await resp.Content.ReadAsByteArrayAsync(ct);

                        executedResults.Add((store == shard0Store ? "shard-0" : "shard-1", sku));
                        TaskEffects eff = new(
                            [new ResultEffect("prod.v1", payload, sku, $"res-{sku}")],
                            [],
                            [],
                            [],
                            [],
                            []);
                        commits.Add(new CommitBatchItem(t.TaskId, t.AttemptEpoch, RunGeneration.Initial, new AttemptOutcome(AttemptOutcomeKind.Succeeded, eff)));
                    }

                    IReadOnlyList<CommitItemResult> acks = await store.CommitBatchAsync(commits, ct);
                    Assert.All(acks, static a => Assert.True(a.Committed));
                }
            }

            await Task.WhenAll(
                RunWorkerAsync(w1, new PartitionId(0), shard0Store),
                RunWorkerAsync(w2, new PartitionId(1), shard0Store),
                RunWorkerAsync(w3, new PartitionId(0), shard1Store),
                RunWorkerAsync(w4, new PartitionId(1), shard1Store));

            await shard1Store.SealInputAsync(run1.RunId, ct);
            RunRecord? finalized0 = await shard0Store.TryFinalizeRunAsync(run0.RunId, ct);
            RunRecord? finalized1 = await shard1Store.TryFinalizeRunAsync(run1.RunId, ct);
            Assert.Equal(RunState.Succeeded, finalized0?.State);
            Assert.Equal(RunState.Succeeded, finalized1?.State);

            // Verify golden results across shard_0 + shard_1: all 24 SKUs completed with 0 duplicates!
            IReadOnlyList<CommittedResultRecord> res0 = await shard0Store.QueryResultsAsync(run0.RunId, ct: ct);
            IReadOnlyList<CommittedResultRecord> res1 = await shard1Store.QueryResultsAsync(run1.RunId, ct: ct);

            string[] allBusinessKeys = res0.Concat(res1).Select(static r => r.BusinessKey!).OrderBy(static s => s, StringComparer.Ordinal).ToArray();
            Assert.Equal(24, allBusinessKeys.Length);
            Assert.Equal(expectedSkus.OrderBy(static s => s, StringComparer.Ordinal).ToArray(), allBusinessKeys);
            Assert.Equal(24, executedResults.Count);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbShard0, CancellationToken.None);
            await DropPgDatabaseAsync(adminConn, dbShard1, CancellationToken.None);
        }
    }

    [Fact]
    public async Task CommitBatchFencedAsync_With_Stale_Parent_Epoch_Or_Mixed_Batch_Preserves_CrossShard_Atomicity_R04_R15()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbShard0 = $"maguire_test_q04_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbShard0, ct);

        try
        {
            string conn0 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard0 }.ConnectionString;
            await using PostgresFrontierStore shard0Store = new(conn0, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await shard0Store.InitializeAsync(ct);

            await using PostgresClusterCoordinator coordA = new(conn0, "shard-0");
            WorkerIdentity coordIdentityA = new(new WorkerId("coord-a"), 1);
            SpiderVersionId spiderVersion = new("MultiShard.Q04", "1.0.0", "sha256:q04");
            await coordA.RegisterWorkerAsync(coordIdentityA, [spiderVersion], ct);
            PartitionOwnership p0Owner = (await coordA.AcquirePartitionAsync(new PartitionId(0), coordIdentityA, TimeSpan.FromSeconds(15), ct))!;

            TenantId tenant = new("tenant-q04");
            SolutionId solution = new("sol-q04");
            SpiderId spider = new("catalog-q04");
            RunRecord run = await shard0Store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVersion, new RunId(7101), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec MakeSpec(string key) => new(
                TaskKind.Operation,
                spider,
                spiderVersion,
                "SeedCatalog",
                "seed.v1",
                Encoding.UTF8.GetBytes($"{{\"k\":\"{key}\"}}"),
                null,
                null,
                key,
                tenant,
                solution,
                "catalog",
                "public");

            DedupKey MakeKey(string key, ulong lo) => new(
                new DedupScope(tenant, DedupScopeKind.Run, "7101", "catalog", "public", "SeedCatalog"),
                Encoding.UTF8.GetBytes(key),
                new UInt128(1, lo));

            await shard0Store.SubmitAsync(
                run.RunId,
                [
                    new TaskSubmissionItem(MakeSpec("parent-valid"), MakeKey("parent-valid", 1)),
                    new TaskSubmissionItem(MakeSpec("parent-stale"), MakeKey("parent-stale", 2)),
                ],
                ct);

            IReadOnlyList<LeasedTask> claimed = await shard0Store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), coordIdentityA, 2),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            Assert.Equal(2, claimed.Count);
            LeasedTask validTask = claimed[0];
            LeasedTask staleTask = claimed[1];

            List<ShardTransferRecord> BuildTransfers(GlobalTaskId parentId, int count, ulong fpBase)
            {
                List<ShardTransferRecord> list = new(count);
                for (int i = 0; i < count; i++)
                {
                    string childKey = $"child-{parentId.Value}-{i}";
                    list.Add(new ShardTransferRecord(
                        0,
                        run.RunId,
                        parentId,
                        "shard-0",
                        "shard-1",
                        new PartitionId(0),
                        MakeSpec(childKey),
                        MakeKey(childKey, fpBase + (ulong)i),
                        ShardTransferStatus.Pending,
                        DateTimeOffset.UtcNow));
                }

                return list;
            }

            // 1. Single stale parent commit with 22 outgoingTransfers -> MUST fail AND stage ZERO transfers!
            List<ShardTransferRecord> staleOnlyTransfers = BuildTransfers(staleTask.TaskId, 22, 1000);
            IReadOnlyList<CommitItemResult> staleCommit = await shard0Store.CommitBatchFencedAsync(
                new PartitionId(0),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                [new CommitBatchItem(staleTask.TaskId, new AttemptEpoch(staleTask.AttemptEpoch.Value + 100), run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                staleOnlyTransfers,
                ct);
            Assert.False(Assert.Single(staleCommit).Committed);
            RunProgressSnapshot? afterStale = await shard0Store.GetRunProgressAsync(run.RunId, ct);
            Assert.Equal(0, afterStale!.TransferPending);

            // 2. Mixed batch (1 valid parent + 1 stale parent) -> ONLY valid parent's 2 transfers are staged!
            List<ShardTransferRecord> mixedTransfers =
            [
                .. BuildTransfers(validTask.TaskId, 2, 2000),
                .. BuildTransfers(staleTask.TaskId, 5, 3000),
            ];
            IReadOnlyList<CommitItemResult> mixedCommit = await shard0Store.CommitBatchFencedAsync(
                new PartitionId(0),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                [
                    new CommitBatchItem(validTask.TaskId, validTask.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty)),
                    new CommitBatchItem(staleTask.TaskId, new AttemptEpoch(staleTask.AttemptEpoch.Value + 100), run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty)),
                ],
                mixedTransfers,
                ct);

            Assert.Equal(2, mixedCommit.Count);
            Assert.True(mixedCommit[0].Committed);
            Assert.False(mixedCommit[1].Committed);

            IReadOnlyList<ShardTransferRecord> staged = await shard0Store.ClaimPendingTransfersAsync(100, ct);
            Assert.Equal(2, staged.Count);
            Assert.All(staged, t => Assert.Equal(validTask.TaskId, t.SourceTaskId));
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbShard0, CancellationToken.None);
        }
    }

    [Fact]
    public async Task CommitBatchFencedAsync_Rejects_CrossPartition_Fence_EmptyItems_And_PermanentFailure_Transfers_Q04()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbShard0 = $"maguire_test_q04ce_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbShard0, ct);

        try
        {
            string conn0 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard0 }.ConnectionString;
            await using PostgresFrontierStore shard0Store = new(conn0, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await shard0Store.InitializeAsync(ct);

            await using PostgresClusterCoordinator coordA = new(conn0, "shard-0");
            WorkerIdentity coordIdentityA = new(new WorkerId("coord-a"), 1);
            SpiderVersionId spiderVersion = new("MultiShard.Q04CE", "1.0.0", "sha256:q04ce");
            await coordA.RegisterWorkerAsync(coordIdentityA, [spiderVersion], ct);
            PartitionOwnership p0Owner = (await coordA.AcquirePartitionAsync(new PartitionId(0), coordIdentityA, TimeSpan.FromSeconds(15), ct))!;
            PartitionOwnership p1Owner = (await coordA.AcquirePartitionAsync(new PartitionId(1), coordIdentityA, TimeSpan.FromSeconds(15), ct))!;

            TenantId tenant = new("tenant-q04-ce");
            SolutionId solution = new("sol-q04-ce");
            SpiderId spider = new("catalog-q04-ce");
            RunRecord run = await shard0Store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVersion, new RunId(7201), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec MakeSpec(string key) => new(
                TaskKind.Operation,
                spider,
                spiderVersion,
                "SeedCatalog",
                "seed.v1",
                Encoding.UTF8.GetBytes($"{{\"k\":\"{key}\"}}"),
                null,
                null,
                key,
                tenant,
                solution,
                "catalog",
                "public");

            DedupKey MakeKey(string key, ulong lo) => new(
                new DedupScope(tenant, DedupScopeKind.Run, "7201", "catalog", "public", "SeedCatalog"),
                Encoding.UTF8.GetBytes(key),
                new UInt128(1, lo));

            ShardTransferRecord MakeTransfer(GlobalTaskId sourceTaskId, string childKey, ulong fp) => new(
                0,
                run.RunId,
                sourceTaskId,
                "shard-0",
                "shard-1",
                new PartitionId(1),
                MakeSpec(childKey),
                MakeKey(childKey, fp),
                ShardTransferStatus.Pending,
                DateTimeOffset.UtcNow);

            // Submit candidates until we have at least 2 tasks on partition 0.
            List<TaskSubmissionItem> seeds = [];
            for (int i = 0; i < 16; i++)
            {
                string key = $"p0-probe-{i}";
                seeds.Add(new TaskSubmissionItem(MakeSpec(key), MakeKey(key, (ulong)(100 + i))));
            }

            await shard0Store.SubmitAsync(run.RunId, seeds, ct);
            IReadOnlyList<LeasedTask> p0Claimed = await shard0Store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), coordIdentityA, 16),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            Assert.True(p0Claimed.Count >= 2, $"Expected >=2 tasks on partition 0, got {p0Claimed.Count}");

            LeasedTask p0TaskA = p0Claimed[0];
            LeasedTask p0TaskB = p0Claimed[1];

            // Counterexample 1: Partition 0 task committed using Partition 1's valid fence -> MUST fail & stage 0 transfers!
            IReadOnlyList<CommitItemResult> crossPartCommit = await shard0Store.CommitBatchFencedAsync(
                new PartitionId(1),
                coordIdentityA.WorkerId,
                p1Owner.OwnerEpoch,
                [new CommitBatchItem(p0TaskA.TaskId, p0TaskA.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                [MakeTransfer(p0TaskA.TaskId, "cross-part-child", 9001)],
                ct);
            Assert.False(Assert.Single(crossPartCommit).Committed);

            // Counterexample 2: Empty items with outgoingTransfers -> MUST stage 0 transfers!
            IReadOnlyList<CommitItemResult> emptyCommit = await shard0Store.CommitBatchFencedAsync(
                new PartitionId(0),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                [],
                [MakeTransfer(p0TaskA.TaskId, "empty-items-child", 9002)],
                ct);
            Assert.Empty(emptyCommit);

            // Counterexample 3: Parent commits with PermanentFailure + outgoingTransfers -> parent commits Dead, MUST stage 0 transfers!
            IReadOnlyList<CommitItemResult> failedParentCommit = await shard0Store.CommitBatchFencedAsync(
                new PartitionId(0),
                coordIdentityA.WorkerId,
                p0Owner.OwnerEpoch,
                [new CommitBatchItem(
                    p0TaskB.TaskId,
                    p0TaskB.AttemptEpoch,
                    run.Generation,
                    new AttemptOutcome(AttemptOutcomeKind.PermanentFailure, TaskEffects.Empty, "PERM_ERR", "permanent failure"))],
                [MakeTransfer(p0TaskB.TaskId, "perm-fail-child", 9003)],
                ct);
            Assert.True(Assert.Single(failedParentCommit).Committed);

            IReadOnlyList<ShardTransferRecord> staged = await shard0Store.ClaimPendingTransfersAsync(100, ct);
            Assert.Empty(staged);
            RunProgressSnapshot? progress = await shard0Store.GetRunProgressAsync(run.RunId, ct);
            Assert.Equal(0, progress!.TransferPending);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbShard0, CancellationToken.None);
        }
    }

    [Fact]
    public async Task WorkerIncarnationTakeover_Fences_OldIncarnation_Heartbeat_PartitionRenew_TaskRenew_Commit_And_Transfers()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbShard0 = $"maguire_inc_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbShard0, ct);

        try
        {
            string conn0 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard0 }.ConnectionString;
            await using PostgresFrontierStore store = new(conn0, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);

            await using PostgresClusterCoordinator coord = new(conn0, "shard-0");

            SpiderVersionId spiderVer = new("Inc.Pkg", "1.0.0", "sha256:inc");
            WorkerIdentity w1Inc1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w1Inc2 = new(new WorkerId("w1"), 2);

            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w1Inc1, [spiderVer], ct));

            PartitionOwnership? p0Inc1 = await coord.AcquirePartitionAsync(new PartitionId(0), w1Inc1, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p0Inc1);
            Assert.Equal(new OwnerEpoch(1), p0Inc1.OwnerEpoch);

            TenantId tenant = new("tenant-inc");
            SolutionId solution = new("sol-inc");
            SpiderId spider = new("sp-inc");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7301), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec parentSpec = new(
                TaskKind.Operation, spider, spiderVer, "Op", "op.v1",
                Encoding.UTF8.GetBytes("{\"id\":1}"), null, null, "bk-parent", tenant, solution, "src", "public");
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7301", "src", "public", "Op");
            DedupKey parentKey = new(scope, Encoding.UTF8.GetBytes("bk-parent"), new UInt128(0, 2)); // partition 0
            await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(parentSpec, parentKey)], ct);
            await store.SealInputAsync(run.RunId, ct);

            IReadOnlyList<LeasedTask> claimedInc1 = await store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc1, 1),
                w1Inc1.WorkerId,
                p0Inc1.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            LeasedTask taskInc1 = Assert.Single(claimedInc1);

            // Same worker restarts with incarnation = 2 -> atomically revokes old partitions and expires old in-flight task leases!
            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w1Inc2, [spiderVer], ct));

            // Old incarnation = 1 MUST be completely fenced on Heartbeat, PartitionRenew, TaskRenew, and CommitBatchFencedAsync!
            Assert.False(await coord.HeartbeatAsync(w1Inc1, telemetrySequence: 1, ct));
            Assert.Null(await coord.RenewPartitionAsync(new PartitionId(0), w1Inc1, p0Inc1.OwnerEpoch, TimeSpan.FromSeconds(15), ct));

            IReadOnlyList<LeaseRenewResult> staleTaskRenew = await store.RenewLeasesAsync(
                w1Inc1,
                [new LeaseRenewItem(taskInc1.TaskId, taskInc1.AttemptEpoch)],
                TimeSpan.FromSeconds(15),
                ct);
            Assert.False(Assert.Single(staleTaskRenew).Renewed);

            TaskSpec childSpec = new(
                TaskKind.Operation, spider, spiderVer, "OpChild", "op.v1",
                Encoding.UTF8.GetBytes("{\"child\":1}"), null, null, "bk-child", tenant, solution, "src", "public",
                parentTaskId: taskInc1.TaskId);
            DedupKey childKey = new(scope, Encoding.UTF8.GetBytes("bk-child"), new UInt128(0, 3));
            ShardTransferRecord transfer = new(
                0,
                run.RunId,
                taskInc1.TaskId,
                "shard-0",
                "shard-1",
                new PartitionId(1),
                childSpec,
                childKey,
                ShardTransferStatus.Pending,
                DateTimeOffset.UtcNow);

            IReadOnlyList<CommitItemResult> staleCommit = await store.CommitBatchFencedAsync(
                new PartitionId(0),
                w1Inc1.WorkerId,
                p0Inc1.OwnerEpoch,
                [new CommitBatchItem(
                    taskInc1.TaskId,
                    taskInc1.AttemptEpoch,
                    run.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"stale\":true}"), "bk-parent", "res-stale")],
                            [],
                            [],
                            [],
                            [],
                            [])))],
                [transfer],
                ct);
            Assert.False(Assert.Single(staleCommit).Committed);
            Assert.Empty(await store.ClaimPendingTransfersAsync(100, ct));
            Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));

            // New incarnation = 2 acquires partition 0, recovers expired lease, claims, and commits cleanly!
            PartitionOwnership? p0Inc2 = await coord.AcquirePartitionAsync(new PartitionId(0), w1Inc2, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p0Inc2);
            Assert.True(p0Inc2.OwnerEpoch.Value > p0Inc1.OwnerEpoch.Value);

            int recovered = await store.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 10, ct);
            Assert.Equal(1, recovered);

            IReadOnlyList<LeasedTask> claimedInc2 = await store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc2, 1),
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            LeasedTask taskInc2 = Assert.Single(claimedInc2);
            Assert.Equal(new AttemptEpoch(2), taskInc2.AttemptEpoch);

            IReadOnlyList<CommitItemResult> validCommit = await store.CommitBatchFencedAsync(
                new PartitionId(0),
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                [new CommitBatchItem(
                    taskInc2.TaskId,
                    taskInc2.AttemptEpoch,
                    run.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"winner\":\"inc2\"}"), "bk-parent", "res-inc2")],
                            [],
                            [],
                            [],
                            [],
                            [])))],
                ct: ct);
            Assert.True(Assert.Single(validCommit).Committed);
            CommittedResultRecord committedRes = Assert.Single(await store.QueryResultsAsync(run.RunId, ct: ct));
            Assert.Contains("inc2", Encoding.UTF8.GetString(committedRes.PayloadUtf8Json.Span), StringComparison.Ordinal);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbShard0, CancellationToken.None);
        }
    }

    [Fact]
    public async Task SupersededWorkerIncarnation_Rejected_With_ZeroSideEffects_On_Both_ClaimAsync_And_ClaimFencedAsync_P0_1A()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbShard0 = $"maguire_p01a_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbShard0, ct);

        try
        {
            string conn0 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard0 }.ConnectionString;
            await using PostgresFrontierStore store = new(conn0, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);

            await using PostgresClusterCoordinator coord = new(conn0, "shard-0");

            SpiderVersionId spiderVer = new("Inc.Claim.Pkg", "1.0.0", "sha256:inc-claim");
            WorkerIdentity w1Inc1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w1Inc2 = new(new WorkerId("w1"), 2);
            WorkerIdentity w2Inc1 = new(new WorkerId("w2"), 1);

            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w1Inc1, [spiderVer], ct));
            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w2Inc1, [spiderVer], ct));

            PartitionOwnership? p0Inc1 = await coord.AcquirePartitionAsync(new PartitionId(0), w1Inc1, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p0Inc1);
            Assert.Equal(new OwnerEpoch(1), p0Inc1.OwnerEpoch);

            // Supersede w1(inc=1) with w1(inc=2), who acquires partition 0 at new epoch (epoch = 3).
            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w1Inc2, [spiderVer], ct));
            PartitionOwnership? p0Inc2 = await coord.AcquirePartitionAsync(new PartitionId(0), w1Inc2, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p0Inc2);
            Assert.True(p0Inc2.OwnerEpoch.Value > p0Inc1.OwnerEpoch.Value);

            TenantId tenant = new("tenant-p01a");
            SolutionId solution = new("sol-p01a");
            SpiderId spider = new("sp-p01a");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7401), IsInputSealed: false, RunState.Running),
                ct);

            // Never-claimed RetryPolicy.None (MaxAttempts = 1) task on partition 0.
            TaskSpec spec = new(
                TaskKind.Operation,
                spider,
                spiderVer,
                "OpNone",
                "op.v1",
                Encoding.UTF8.GetBytes("{\"id\":42}"),
                null,
                null,
                "bk-p01a",
                tenant,
                solution,
                "src",
                "public",
                retryPolicy: RetryPolicy.None);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7401", "src", "public", "OpNone");
            DedupKey key = new(scope, Encoding.UTF8.GetBytes("bk-p01a"), new UInt128(0, 2)); // partition 0
            TaskSubmissionReceipt receipt = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, key)], ct));
            await store.SealInputAsync(run.RunId, ct);

            // 1. Stale w1(inc=1) calling plain ClaimAsync -> MUST return 0 tasks!
            IReadOnlyList<LeasedTask> plainStale = await store.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc1, 4),
                TimeSpan.FromSeconds(15),
                ct);
            Assert.Empty(plainStale);

            // 2. Stale w1(inc=1) calling ClaimFencedAsync passing NEW epoch -> MUST return 0 tasks!
            IReadOnlyList<LeasedTask> fencedStale = await store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc1, 4),
                w1Inc1.WorkerId,
                p0Inc2.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            Assert.Empty(fencedStale);

            // 3. Cross-WorkerId mismatch (w2 calling ClaimFencedAsync with expectedOwner = w1) -> MUST return 0 tasks!
            IReadOnlyList<LeasedTask> crossWorker = await store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), w2Inc1, 4),
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            Assert.Empty(crossWorker);

            // Assert ZERO DB side effects on runtime.task, runtime.attempt, and runtime.tenant_fairness!
            await using (NpgsqlConnection checkConn = new(conn0))
            {
                await checkConn.OpenAsync(ct);
                await using NpgsqlCommand taskCmd = new("SELECT state, attempt_count, lease_owner, lease_owner_incarnation FROM runtime.task WHERE task_id = @tid;", checkConn);
                taskCmd.Parameters.AddWithValue("@tid", receipt.TaskId.Value);
                await using (NpgsqlDataReader reader = await taskCmd.ExecuteReaderAsync(ct))
                {
                    Assert.True(await reader.ReadAsync(ct));
                    Assert.Equal((int)TaskState.Ready, reader.GetInt32(0));
                    Assert.Equal(0, reader.GetInt32(1));
                    Assert.True(reader.IsDBNull(2));
                    Assert.True(reader.IsDBNull(3));
                }

                await using NpgsqlCommand attCmd = new("SELECT COUNT(*) FROM runtime.attempt WHERE task_id = @tid;", checkConn);
                attCmd.Parameters.AddWithValue("@tid", receipt.TaskId.Value);
                Assert.Equal(0L, (long)(await attCmd.ExecuteScalarAsync(ct))!);

                await using NpgsqlCommand fairCmd = new("SELECT COUNT(*) FROM runtime.tenant_fairness;", checkConn);
                Assert.Equal(0L, (long)(await fairCmd.ExecuteScalarAsync(ct))!);
            }

            // 4. Current incarnation w1(inc=2) subsequently claims (AttemptEpoch == 1) and executes it to Succeeded!
            IReadOnlyList<LeasedTask> validClaim = await store.ClaimFencedAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc2, 4),
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            LeasedTask leased = Assert.Single(validClaim);
            Assert.Equal(new AttemptEpoch(1), leased.AttemptEpoch);

            IReadOnlyList<CommitItemResult> commit = await store.CommitBatchFencedAsync(
                new PartitionId(0),
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                [new CommitBatchItem(
                    leased.TaskId,
                    leased.AttemptEpoch,
                    run.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"winner\":\"inc2\"}"), "bk-p01a", "res-p01a")],
                            [], [], [], [], [])))],
                ct: ct);
            Assert.True(Assert.Single(commit).Committed);
            RunRecord? finalized = await store.TryFinalizeRunAsync(run.RunId, ct);
            Assert.Equal(RunState.Succeeded, finalized?.State);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbShard0, CancellationToken.None);
        }
    }

    [Fact]
    public async Task Concurrent_IncarnationRegistration_And_ClaimFenced_Never_Deadlocks_Or_Grants_Superseded_Attempt_P0_1A()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbShard0 = $"maguire_p01a_race_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbShard0, ct);

        try
        {
            string conn0 = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbShard0 }.ConnectionString;
            await using PostgresFrontierStore store = new(conn0, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await store.InitializeAsync(ct);

            await using PostgresClusterCoordinator coord = new(conn0, "shard-0");
            SpiderVersionId spiderVer = new("Inc.Race.Pkg", "1.0.0", "sha256:inc-race");
            WorkerIdentity w1Inc1 = new(new WorkerId("w-race"), 1);
            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w1Inc1, [spiderVer], ct));
            PartitionOwnership? p0 = await coord.AcquirePartitionAsync(new PartitionId(0), w1Inc1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0);

            TenantId tenant = new("tenant-race");
            SolutionId solution = new("sol-race");
            SpiderId spider = new("sp-race");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7501), IsInputSealed: false, RunState.Running),
                ct);

            List<TaskSubmissionItem> items = new(20);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7501", "src", "public", "OpRace");
            for (int i = 0; i < 20; i++)
            {
                TaskSpec spec = new(
                    TaskKind.Operation, spider, spiderVer, "OpRace", "op.v1",
                    Encoding.UTF8.GetBytes($"{{\"i\":{i}}}"), null, null, $"bk-{i}", tenant, solution, "src", "public",
                    retryPolicy: RetryPolicy.None);
                items.Add(new TaskSubmissionItem(spec, new DedupKey(scope, Encoding.UTF8.GetBytes($"bk-{i}"), new UInt128(0, (ulong)i))));
            }

            await store.SubmitAsync(run.RunId, items, ct);
            await store.SealInputAsync(run.RunId, ct);

            long registeredLatestInc = 1;
            using Barrier startBarrier = new(2);

            Task regTask = Task.Run(async () =>
            {
                startBarrier.SignalAndWait(ct);
                for (long inc = 2; inc <= 12; inc++)
                {
                    WorkerIdentity nextId = new(new WorkerId("w-race"), inc);
                    await coord.RegisterWorkerAsync(nextId, [spiderVer], ct);
                    Volatile.Write(ref registeredLatestInc, inc);
                    await coord.AcquirePartitionAsync(new PartitionId(0), nextId, TimeSpan.FromSeconds(30), ct);
                }
            }, ct);

            Task staleClaimTask = Task.Run(async () =>
            {
                startBarrier.SignalAndWait(ct);
                for (int round = 0; round < 30; round++)
                {
                    long observedIncBefore = Volatile.Read(ref registeredLatestInc);
                    IReadOnlyList<LeasedTask> plain = await store.ClaimAsync(
                        new TaskClaimRequest(new PartitionId(0), w1Inc1, 1),
                        TimeSpan.FromSeconds(15),
                        ct);
                    if (observedIncBefore >= 2)
                    {
                        Assert.Empty(plain);
                    }

                    IReadOnlyList<PartitionOwnership> parts = await coord.GetPartitionsAsync(ct);
                    OwnerEpoch curEpoch = parts.FirstOrDefault()?.OwnerEpoch ?? p0.OwnerEpoch;
                    long observedIncFenced = Volatile.Read(ref registeredLatestInc);
                    IReadOnlyList<LeasedTask> fenced = await store.ClaimFencedAsync(
                        new TaskClaimRequest(new PartitionId(0), w1Inc1, 1),
                        w1Inc1.WorkerId,
                        curEpoch,
                        TimeSpan.FromSeconds(15),
                        ct);
                    if (observedIncFenced >= 2)
                    {
                        Assert.Empty(fenced);
                    }
                }
            }, ct);

            await Task.WhenAll(regTask, staleClaimTask);

            await using NpgsqlConnection auditConn = new(conn0);
            await auditConn.OpenAsync(ct);
            await using NpgsqlCommand checkMaxAtt = new("SELECT COALESCE(MAX(attempt_count), 0) FROM runtime.task WHERE run_id = @r;", auditConn);
            checkMaxAtt.Parameters.AddWithValue("@r", run.RunId.Value);
            Assert.True((int)(await checkMaxAtt.ExecuteScalarAsync(ct))! <= 1);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbShard0, CancellationToken.None);
        }
    }

    [Fact]
    public async Task Sqlite_ClaimAsync_Rejects_Superseded_Or_NonActive_WorkerIncarnation_With_ZeroSideEffects_P0_1A()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_sq_p01a_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);

        try
        {
            string connStr = $"Data Source={Path.Combine(tempDir, "p01a.db")};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore store = new(connStr);
            await store.InitializeAsync(ct);

            SpiderVersionId spiderVer = new("Sq.Inc.Pkg", "1.0.0", "sha256:sq-inc");
            WorkerIdentity w1Inc1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w1Inc2 = new(new WorkerId("w1"), 2);

            await using (SqliteConnection setupConn = new(connStr))
            {
                await setupConn.OpenAsync(ct);
                await using SqliteCommand insWorker = setupConn.CreateCommand();
                insWorker.CommandText = """
                    INSERT INTO cluster_worker (
                        worker_id, incarnation, zone, capabilities_json, plugin_versions_json, capacity_json,
                        state, last_seen_utc, telemetry_seq)
                    VALUES ('w1', 2, NULL, X'7B7D', X'5B5D', X'7B7D', @active, @now, 1);
                    """;
                insWorker.Parameters.AddWithValue("@active", (int)WorkerState.Active);
                insWorker.Parameters.AddWithValue("@now", DateTimeOffset.UtcNow.ToString("O", CultureInfo.InvariantCulture));
                await insWorker.ExecuteNonQueryAsync(ct);
            }

            TenantId tenant = new("tenant-sq-p01a");
            SolutionId solution = new("sol-sq");
            SpiderId spider = new("sp-sq");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7601), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec spec = new(
                TaskKind.Operation, spider, spiderVer, "OpSq", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":1}"), null, null, "bk-sq", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7601", "src", "public", "OpSq");
            DedupKey key = new(scope, Encoding.UTF8.GetBytes("bk-sq"), new UInt128(0, 1));
            TaskSubmissionReceipt receipt = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, key)], ct));
            await store.SealInputAsync(run.RunId, ct);

            // Stale incarnation w1(inc=1) MUST be rejected with ZERO DB side effects!
            IReadOnlyList<LeasedTask> stale = await store.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc1, 4),
                TimeSpan.FromSeconds(15),
                ct);
            Assert.Empty(stale);

            await using (SqliteConnection verifyConn = new(connStr))
            {
                await verifyConn.OpenAsync(ct);
                await using SqliteCommand taskCmd = verifyConn.CreateCommand();
                taskCmd.CommandText = "SELECT state, attempt_count, lease_owner, lease_owner_incarnation FROM runtime_task WHERE task_id = @tid;";
                taskCmd.Parameters.AddWithValue("@tid", receipt.TaskId.Value);
                await using (SqliteDataReader reader = await taskCmd.ExecuteReaderAsync(ct))
                {
                    Assert.True(await reader.ReadAsync(ct));
                    Assert.Equal((int)TaskState.Ready, reader.GetInt32(0));
                    Assert.Equal(0, reader.GetInt32(1));
                    Assert.True(reader.IsDBNull(2));
                    Assert.True(reader.IsDBNull(3));
                }

                await using SqliteCommand attCmd = verifyConn.CreateCommand();
                attCmd.CommandText = "SELECT COUNT(*) FROM runtime_attempt WHERE task_id = @tid;";
                attCmd.Parameters.AddWithValue("@tid", receipt.TaskId.Value);
                Assert.Equal(0L, (long)(await attCmd.ExecuteScalarAsync(ct))!);

                await using SqliteCommand fairCmd = verifyConn.CreateCommand();
                fairCmd.CommandText = "SELECT COUNT(*) FROM runtime_tenant_fairness;";
                Assert.Equal(0L, (long)(await fairCmd.ExecuteScalarAsync(ct))!);
            }

            // Current incarnation w1(inc=2) claims with AttemptEpoch == 1 and completes!
            LeasedTask valid = Assert.Single(await store.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), w1Inc2, 4),
                TimeSpan.FromSeconds(15),
                ct));
            Assert.Equal(new AttemptEpoch(1), valid.AttemptEpoch);

            IReadOnlyList<CommitItemResult> commit = await store.CommitBatchAsync(
                [new CommitBatchItem(valid.TaskId, valid.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                ct);
            Assert.True(Assert.Single(commit).Committed);
            RunRecord? finalized = await store.TryFinalizeRunAsync(run.RunId, ct);
            Assert.Equal(RunState.Succeeded, finalized?.State);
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

    [Fact]
    public async Task ClusterAuthority_Enforces_WorkerRegistration_And_PartitionOwnership_Across_Plain_And_Fenced_Ports()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_auth_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("Auth.Pkg", "1.0.0", "sha256:auth");
            WorkerIdentity w1Inc2 = new(new WorkerId("w1"), 2);
            WorkerIdentity w2Inc1 = new(new WorkerId("w2"), 1);
            WorkerIdentity unregistered = new(new WorkerId("unreg-worker"), 1);
            PartitionId p0 = new(0);
            PartitionId p1 = new(1);

            await coord.RegisterWorkerAsync(w1Inc2, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2Inc1, [spiderVer], ct);

            // 1. Unregistered worker MUST be rejected on AcquirePartitionAsync, ClaimFencedAsync, CommitBatchFencedAsync, and plain ClaimAsync!
            Assert.Null(await coord.AcquirePartitionAsync(p0, unregistered, TimeSpan.FromSeconds(30), ct));
            Assert.Null(await coord.RenewPartitionAsync(p0, unregistered, new OwnerEpoch(1), TimeSpan.FromSeconds(30), ct));

            PartitionOwnership? p0W1 = await coord.AcquirePartitionAsync(p0, w1Inc2, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0W1);
            Assert.Equal(new OwnerEpoch(1), p0W1.OwnerEpoch);

            // w2 owns partition 1 (NOT partition 0!)
            PartitionOwnership? p1W2 = await coord.AcquirePartitionAsync(p1, w2Inc1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p1W2);

            TenantId tenant = new("tenant-auth");
            SolutionId solution = new("sol-auth");
            SpiderId spider = new("sp-auth");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7701), IsInputSealed: false, RunState.Running),
                ct);

            // Submit a RetryPolicy.None task routed to partition 0 (lo = 2 -> even -> partition 0)
            TaskSpec spec0 = new(
                TaskKind.Operation, spider, spiderVer, "OpAuth", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":0}"), null, null, "bk-auth-0", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7701", "src", "public", "OpAuth");
            DedupKey key0 = new(scope, Encoding.UTF8.GetBytes("bk-auth-0"), new UInt128(0, 2)); // partition 0
            TaskSubmissionReceipt rec0 = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec0, key0)], ct));

            // 2. Unregistered worker calling plain ClaimAsync, ClaimFencedAsync, CommitBatchFencedAsync -> 0 claimed, Committed=false, 0 side effects!
            Assert.Empty(await store.ClaimAsync(new TaskClaimRequest(p0, unregistered, 4), TimeSpan.FromSeconds(30), ct));
            Assert.Empty(await store.ClaimFencedAsync(new TaskClaimRequest(p0, unregistered, 4), unregistered.WorkerId, p0W1.OwnerEpoch, TimeSpan.FromSeconds(30), ct));
            IReadOnlyList<CommitItemResult> unregFencedCommit = await store.CommitBatchFencedAsync(
                p0, unregistered.WorkerId, p0W1.OwnerEpoch,
                [new CommitBatchItem(rec0.TaskId, new AttemptEpoch(1), run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                ct: ct);
            Assert.False(Assert.Single(unregFencedCommit).Committed);

            // 3. Registered Active worker w2 (does NOT own partition 0!) calling plain ClaimAsync on p0 -> 0 claimed, 0 side effects!
            Assert.Empty(await store.ClaimAsync(new TaskClaimRequest(p0, w2Inc1, 4), TimeSpan.FromSeconds(30), ct));

            // Assert ZERO DB side effects from unregistered and non-owner calls
            await AssertZeroTaskSideEffectsAsync(connStr, rec0.TaskId.Value, ct);

            // 4. Former owner w1Inc2 hands partition 0 over cleanly to w2Inc1; w1Inc2 ALSO had an older lease on a second p0 task prior to handoff.
            TaskSpec spec1 = new(
                TaskKind.Operation, spider, spiderVer, "OpAuth", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":1}"), null, null, "bk-auth-1", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupKey key1 = new(scope, Encoding.UTF8.GetBytes("bk-auth-1"), new UInt128(0, 4)); // partition 0
            TaskSubmissionReceipt rec1 = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec1, key1)], ct));
            await store.SealInputAsync(run.RunId, ct);

            // w1Inc2 claims ONLY rec0 (MaxBatch=1), leaving rec1 Ready in partition 0.
            // Wait: pick deterministically by claiming 1 and recording which task was claimed vs still Ready.
            LeasedTask preHandoffLease = Assert.Single(await store.ClaimFencedAsync(
                new TaskClaimRequest(p0, w1Inc2, 1),
                w1Inc2.WorkerId,
                p0W1.OwnerEpoch,
                TimeSpan.FromSeconds(30),
                ct));
            long stillReadyTaskId = preHandoffLease.TaskId == rec0.TaskId ? rec1.TaskId.Value : rec0.TaskId.Value;

            // Clean graceful handoff of partition 0 from w1Inc2 -> w2Inc1
            RebalanceCoordinator reb = new(coord);
            RebalanceOperationRecord handoff = await reb.ExecuteGracefulTransferAsync(
                "reb-handoff-p0",
                p0,
                w1Inc2.WorkerId,
                w2Inc1.WorkerId,
                p0W1.OwnerEpoch,
                "{\"cursor\":1}",
                TimeSpan.FromSeconds(30),
                ct: ct);
            Assert.Equal(RebalancePhase.Active, handoff.Phase);

            // Former owner w1Inc2 (still Active & latest incarnation 2!) MUST be rejected on:
            // (a) plain ClaimAsync on p0 (leaves stillReadyTaskId Ready with 0 attempts and unchanged tenant_fairness!)
            Assert.Empty(await store.ClaimAsync(new TaskClaimRequest(p0, w1Inc2, 4), TimeSpan.FromSeconds(30), ct));
            await AssertZeroTaskSideEffectsAsync(connStr, stillReadyTaskId, ct, expectedMaxFairnessSeq: 1);

            // (b) plain RenewLeasesAsync, ReleaseOrFailAsync, and plain CommitBatchAsync on its pre-handoff lease!
            IReadOnlyList<LeaseRenewResult> formerRenew = await store.RenewLeasesAsync(
                w1Inc2,
                [new LeaseRenewItem(preHandoffLease.TaskId, preHandoffLease.AttemptEpoch)],
                TimeSpan.FromSeconds(30),
                ct);
            Assert.False(Assert.Single(formerRenew).Renewed);

            Assert.False(await store.ReleaseOrFailAsync(
                preHandoffLease.TaskId,
                preHandoffLease.AttemptEpoch,
                new AttemptOutcome(AttemptOutcomeKind.LeaseLost, TaskEffects.Empty),
                ct));

            IReadOnlyList<CommitItemResult> formerPlainCommit = await store.CommitBatchAsync(
                [new CommitBatchItem(
                    preHandoffLease.TaskId,
                    preHandoffLease.AttemptEpoch,
                    run.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"stale\":\"w1\"}"), "stale-bk", "res-stale")],
                            [], [], [], [], [])))],
                ct);
            Assert.False(Assert.Single(formerPlainCommit).Committed);
            Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));

            // 5. New owner w2Inc1 claims the untouched Ready task at AttemptEpoch == 1 and commits Succeeded!
            LeasedTask w2Claimed = Assert.Single(await store.ClaimAsync(
                new TaskClaimRequest(p0, w2Inc1, 4),
                TimeSpan.FromSeconds(30),
                ct));
            Assert.Equal(stillReadyTaskId, w2Claimed.TaskId.Value);
            Assert.Equal(new AttemptEpoch(1), w2Claimed.AttemptEpoch);

            IReadOnlyList<CommitItemResult> w2Commit = await store.CommitBatchAsync(
                [new CommitBatchItem(
                    w2Claimed.TaskId,
                    w2Claimed.AttemptEpoch,
                    run.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"winner\":\"w2\"}"), "win-bk", "res-win")],
                            [], [], [], [], [])))],
                ct);
            Assert.True(Assert.Single(w2Commit).Committed);
            CommittedResultRecord singleResult = Assert.Single(await store.QueryResultsAsync(run.RunId, ct: ct));
            Assert.Equal("res-win", singleResult.IdempotencyKey);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    private static async Task AssertZeroTaskSideEffectsAsync(
        string connStr,
        long taskId,
        CancellationToken ct,
        long expectedMaxFairnessSeq = 0)
    {
        await using NpgsqlConnection checkConn = new(connStr);
        await checkConn.OpenAsync(ct);

        await using NpgsqlCommand taskCmd = new(
            "SELECT state, attempt_count, lease_owner, lease_owner_incarnation FROM runtime.task WHERE task_id = @tid;",
            checkConn);
        taskCmd.Parameters.AddWithValue("@tid", taskId);
        await using (NpgsqlDataReader reader = await taskCmd.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal((int)TaskState.Ready, reader.GetInt32(0));
            Assert.Equal(0, reader.GetInt32(1));
            Assert.True(reader.IsDBNull(2));
            Assert.True(reader.IsDBNull(3));
        }

        await using NpgsqlCommand attCmd = new("SELECT COUNT(*) FROM runtime.attempt WHERE task_id = @tid;", checkConn);
        attCmd.Parameters.AddWithValue("@tid", taskId);
        Assert.Equal(0L, (long)(await attCmd.ExecuteScalarAsync(ct))!);

        await using NpgsqlCommand fairCmd = new("SELECT COALESCE(MAX(last_claim_seq), 0) FROM runtime.tenant_fairness;", checkConn);
        Assert.Equal(expectedMaxFairnessSeq, (long)(await fairCmd.ExecuteScalarAsync(ct))!);
    }

    [Theory]
    [InlineData("plain")]
    [InlineData("renew")]
    [InlineData("release")]
    [InlineData("old-fence")]
    [InlineData("current-fence")]
    [InlineData("still-away")]
    [InlineData("valid")]
    public async Task Partition_ABA_Handoff_A_To_B_To_A_Rejects_PreHandoff_Task_Renew_Release_PlainCommit_And_FencedCommit(
        string mode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_test_aba_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("Aba.Pkg", "1.0.0", "sha256:aba");
            WorkerIdentity w1 = new(new WorkerId("worker-1"), 2);
            WorkerIdentity w2 = new(new WorkerId("worker-2"), 1);
            PartitionId p0 = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2, [spiderVer], ct);

            PartitionOwnership? p0Epoch1 = await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0Epoch1);
            Assert.Equal(new OwnerEpoch(1), p0Epoch1.OwnerEpoch);

            TenantId tenant = new("tenant-aba");
            SolutionId solution = new("sol-aba");
            SpiderId spider = new("sp-aba");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7901), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec specA = new(
                TaskKind.Operation, spider, spiderVer, "OpAba", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":\"A\"}"), null, null, "bk-aba-a", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7901", "src", "public", "OpAba");
            DedupKey keyA = new(scope, Encoding.UTF8.GetBytes("bk-aba-a"), new UInt128(0, 2)); // partition 0
            TaskSubmissionReceipt recA = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(specA, keyA)], ct));

            TaskSpec specB = new(
                TaskKind.Operation, spider, spiderVer, "OpAba", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":\"B\"}"), null, null, "bk-aba-b", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupKey keyB = new(scope, Encoding.UTF8.GetBytes("bk-aba-b"), new UInt128(0, 4)); // partition 0
            TaskSubmissionReceipt recB = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(specB, keyB)], ct));
            await store.SealInputAsync(run.RunId, ct);

            // w1(inc=2) claims 1 task at owner_epoch = 1.
            LeasedTask preHandoffLease = Assert.Single(await store.ClaimFencedAsync(
                new TaskClaimRequest(p0, w1, 1),
                w1.WorkerId,
                p0Epoch1.OwnerEpoch,
                TimeSpan.FromSeconds(30),
                ct));
            long otherTaskId = preHandoffLease.TaskId == recA.TaskId ? recB.TaskId.Value : recA.TaskId.Value;

            // Partition 0 moves w1(epoch 1) -> w2(epoch 2) via forced takeover.
            RebalanceCoordinator reb = new(coord);
            RebalanceOperationRecord toW2 = await reb.ExecuteForcedTakeoverAsync(
                "reb-aba-1to2",
                p0,
                w1.WorkerId,
                w2.WorkerId,
                p0Epoch1.OwnerEpoch,
                TimeSpan.FromSeconds(30),
                ct: ct,
                sourceIncarnation: w1.Incarnation,
                targetIncarnation: w2.Incarnation);
            Assert.Equal(RebalancePhase.Active, toW2.Phase);
            Assert.Equal(new OwnerEpoch(2), toW2.NewEpoch);

            if (string.Equals(mode, "still-away", StringComparison.Ordinal))
            {
                Assert.False(Assert.Single(await store.RenewLeasesAsync(
                    w1, [new LeaseRenewItem(preHandoffLease.TaskId, preHandoffLease.AttemptEpoch)], TimeSpan.FromSeconds(30), ct)).Renewed);
                Assert.False(await store.ReleaseOrFailAsync(
                    preHandoffLease.TaskId, preHandoffLease.AttemptEpoch, new AttemptOutcome(AttemptOutcomeKind.LeaseLost, TaskEffects.Empty), ct));
                Assert.False(Assert.Single(await store.CommitBatchAsync(
                    [new CommitBatchItem(preHandoffLease.TaskId, preHandoffLease.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))], ct)).Committed);
                Assert.False(Assert.Single(await store.CommitBatchFencedAsync(
                    p0, w1.WorkerId, p0Epoch1.OwnerEpoch,
                    [new CommitBatchItem(preHandoffLease.TaskId, preHandoffLease.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))], ct: ct)).Committed);
                Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));
                return;
            }

            // Partition 0 moves BACK w2(epoch 2) -> w1(epoch 3) via forced takeover (A -> B -> A!).
            RebalanceOperationRecord backToW1 = await reb.ExecuteForcedTakeoverAsync(
                "reb-aba-2to3",
                p0,
                w2.WorkerId,
                w1.WorkerId,
                new OwnerEpoch(2),
                TimeSpan.FromSeconds(30),
                ct: ct,
                sourceIncarnation: w2.Incarnation,
                targetIncarnation: w1.Incarnation);
            Assert.Equal(RebalancePhase.Active, backToW1.Phase);
            Assert.Equal(new OwnerEpoch(3), backToW1.NewEpoch);

            switch (mode)
            {
                case "plain":
                {
                    IReadOnlyList<CommitItemResult> plainCommit = await store.CommitBatchAsync(
                        [new CommitBatchItem(
                            preHandoffLease.TaskId,
                            preHandoffLease.AttemptEpoch,
                            run.Generation,
                            new AttemptOutcome(
                                AttemptOutcomeKind.Succeeded,
                                new TaskEffects(
                                    [new ResultEffect("op.v1", "{\"stale\":\"plain\"}"u8.ToArray(), "bk-stale", "res-stale-plain")],
                                    [], [], [], [], [])))],
                        ct);
                    Assert.False(Assert.Single(plainCommit).Committed);
                    Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));
                    break;
                }

                case "renew":
                {
                    IReadOnlyList<LeaseRenewResult> renew = await store.RenewLeasesAsync(
                        w1,
                        [new LeaseRenewItem(preHandoffLease.TaskId, preHandoffLease.AttemptEpoch)],
                        TimeSpan.FromSeconds(30),
                        ct);
                    Assert.False(Assert.Single(renew).Renewed);
                    break;
                }

                case "release":
                {
                    bool released = await store.ReleaseOrFailAsync(
                        preHandoffLease.TaskId,
                        preHandoffLease.AttemptEpoch,
                        new AttemptOutcome(AttemptOutcomeKind.LeaseLost, TaskEffects.Empty),
                        ct);
                    Assert.False(released);
                    TaskQueryRecord? q = await store.QueryTaskAsync(preHandoffLease.TaskId, ct);
                    Assert.NotNull(q);
                    Assert.Equal(TaskState.Leased, q.State);
                    break;
                }

                case "old-fence":
                {
                    IReadOnlyList<CommitItemResult> oldFence = await store.CommitBatchFencedAsync(
                        p0,
                        w1.WorkerId,
                        new OwnerEpoch(1),
                        [new CommitBatchItem(
                            preHandoffLease.TaskId,
                            preHandoffLease.AttemptEpoch,
                            run.Generation,
                            new AttemptOutcome(
                                AttemptOutcomeKind.Succeeded,
                                new TaskEffects(
                                    [new ResultEffect("op.v1", "{\"stale\":\"old-fence\"}"u8.ToArray(), "bk-stale", "res-stale-old-fence")],
                                    [], [], [], [], [])))],
                        ct: ct);
                    Assert.False(Assert.Single(oldFence).Committed);
                    Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));
                    break;
                }

                case "current-fence":
                {
                    IReadOnlyList<CommitItemResult> currentFence = await store.CommitBatchFencedAsync(
                        p0,
                        w1.WorkerId,
                        new OwnerEpoch(3),
                        [new CommitBatchItem(
                            preHandoffLease.TaskId,
                            preHandoffLease.AttemptEpoch,
                            run.Generation,
                            new AttemptOutcome(
                                AttemptOutcomeKind.Succeeded,
                                new TaskEffects(
                                    [new ResultEffect("op.v1", "{\"stale\":\"curr-fence\"}"u8.ToArray(), "bk-stale", "res-stale-curr-fence")],
                                    [], [], [], [], [])))],
                        ct: ct);
                    Assert.False(Assert.Single(currentFence).Committed);
                    Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));
                    break;
                }

                case "valid":
                {
                    // Pre-handoff lease at epoch=1 is still rejected even at epoch=3...
                    Assert.False(Assert.Single(await store.CommitBatchFencedAsync(
                        p0,
                        w1.WorkerId,
                        new OwnerEpoch(3),
                        [new CommitBatchItem(preHandoffLease.TaskId, preHandoffLease.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                        ct: ct)).Committed);

                    // ...while a task freshly claimed by w1 at epoch=3 commits cleanly!
                    LeasedTask freshLease = Assert.Single(await store.ClaimFencedAsync(
                        new TaskClaimRequest(p0, w1, 4),
                        w1.WorkerId,
                        new OwnerEpoch(3),
                        TimeSpan.FromSeconds(30),
                        ct));
                    Assert.Equal(otherTaskId, freshLease.TaskId.Value);
                    Assert.True(Assert.Single(await store.CommitBatchFencedAsync(
                        p0,
                        w1.WorkerId,
                        new OwnerEpoch(3),
                        [new CommitBatchItem(
                            freshLease.TaskId,
                            freshLease.AttemptEpoch,
                            run.Generation,
                            new AttemptOutcome(
                                AttemptOutcomeKind.Succeeded,
                                new TaskEffects(
                                    [new ResultEffect("op.v1", "{\"fresh\":\"epoch3\"}"u8.ToArray(), "bk-fresh", "res-fresh-epoch3")],
                                    [], [], [], [], [])))],
                        ct: ct)).Committed);
                    CommittedResultRecord res = Assert.Single(await store.QueryResultsAsync(run.RunId, ct: ct));
                    Assert.Equal("res-fresh-epoch3", res.IdempotencyKey);
                    break;
                }

                default:
                    throw new ArgumentOutOfRangeException(nameof(mode));
            }
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Claim_BlockedPastPartitionLeaseExpiry_By_ConcurrentRunLock_ClaimsZero_And_Preserves_SingleAttempt(
        bool fenced)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_test_exp_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("Exp.Pkg", "1.0.0", "sha256:exp");
            WorkerIdentity w1 = new(new WorkerId("worker-exp-1"), 2);
            PartitionId p0 = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            PartitionOwnership? p0Own = await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromMilliseconds(1500), ct);
            Assert.NotNull(p0Own);

            TenantId tenant = new("tenant-exp");
            SolutionId solution = new("sol-exp");
            SpiderId spider = new("sp-exp");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7911), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec spec = new(
                TaskKind.Operation, spider, spiderVer, "OpExp", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":1}"), null, null, "bk-exp-1", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7911", "src", "public", "OpExp");
            DedupKey key = new(scope, Encoding.UTF8.GetBytes("bk-exp-1"), new UInt128(0, 2)); // partition 0
            TaskSubmissionReceipt rec = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, key)], ct));
            await store.SealInputAsync(run.RunId, ct);

            // Hold an exclusive FOR UPDATE lock on runtime.run so ClaimAsync/ClaimFencedAsync blocks on FOR SHARE OF r
            // while its 1.5s partition lease is still valid, then keep blocking until after lease_until expires.
            await using NpgsqlConnection blockerConn = new(connStr);
            await blockerConn.OpenAsync(ct);
            await using NpgsqlTransaction blockerTx = await blockerConn.BeginTransactionAsync(ct);
            await using (NpgsqlCommand lockRunCmd = new("SELECT run_id FROM runtime.run WHERE run_id = @rid FOR UPDATE;", blockerConn, blockerTx))
            {
                lockRunCmd.Parameters.AddWithValue("@rid", run.RunId.Value);
                Assert.Equal(run.RunId.Value, (long)(await lockRunCmd.ExecuteScalarAsync(ct))!);
            }

            Task<IReadOnlyList<LeasedTask>> claimTask = Task.Run(async () => fenced
                ? await store.ClaimFencedAsync(new TaskClaimRequest(p0, w1, 4), w1.WorkerId, p0Own.OwnerEpoch, TimeSpan.FromSeconds(30), ct)
                : await store.ClaimAsync(new TaskClaimRequest(p0, w1, 4), TimeSpan.FromSeconds(30), ct), ct);

            // Confirm claimTask has blocked waiting on the runtime.run lock before releasing after lease expiry.
            bool observedWait = false;
            DateTimeOffset waitDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
            await using (NpgsqlConnection obsConn = new(connStr))
            {
                await obsConn.OpenAsync(ct);
                while (DateTimeOffset.UtcNow < waitDeadline)
                {
                    await using NpgsqlCommand obsCmd = new("""
                        SELECT COUNT(*)
                        FROM pg_stat_activity
                        WHERE datname = @db
                          AND wait_event_type = 'Lock'
                          AND query LIKE '%FROM runtime.run%';
                        """, obsConn);
                    obsCmd.Parameters.AddWithValue("@db", dbName);
                    if ((long)(await obsCmd.ExecuteScalarAsync(ct))! > 0)
                    {
                        observedWait = true;
                        break;
                    }

                    await Task.Delay(25, ct);
                }
            }

            Assert.True(observedWait, "Claim task must block on runtime.run FOR SHARE lock before lease expiry.");

            // Wait until cluster.partition.lease_until has definitively passed clock_timestamp().
            await using (NpgsqlConnection expConn = new(connStr))
            {
                await expConn.OpenAsync(ct);
                DateTimeOffset expDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
                bool expired = false;
                while (DateTimeOffset.UtcNow < expDeadline)
                {
                    await using NpgsqlCommand expCmd = new(
                        "SELECT lease_until <= clock_timestamp() FROM cluster.partition WHERE partition_id = 0;",
                        expConn);
                    if (await expCmd.ExecuteScalarAsync(ct) is true)
                    {
                        expired = true;
                        break;
                    }

                    await Task.Delay(50, ct);
                }

                Assert.True(expired);
            }

            await blockerTx.CommitAsync(ct);

            IReadOnlyList<LeasedTask> claimed = await claimTask;
            Assert.Empty(claimed);

            // Single RetryPolicy.None attempt MUST remain untouched (attempt_count=0, state=Ready, 0 attempts, 0 fairness update).
            await AssertZeroTaskSideEffectsAsync(connStr, rec.TaskId.Value, ct);

            // Re-acquiring partition 0 allows w1 to claim and commit that preserved single attempt cleanly.
            PartitionOwnership? reacquired = await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(reacquired);
            LeasedTask recoveredClaim = Assert.Single(await store.ClaimAsync(new TaskClaimRequest(p0, w1, 4), TimeSpan.FromSeconds(30), ct));
            Assert.Equal(rec.TaskId, recoveredClaim.TaskId);
            Assert.Equal(new AttemptEpoch(1), recoveredClaim.AttemptEpoch);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("bad-owner")]
    [InlineData("bad-epoch")]
    [InlineData("control")]
    public async Task AdvanceRebalance_Rejects_Mismatched_CommittedOwner_Or_NewEpoch_Without_Mutating_Partition(
        string mode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_test_jnl_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("Jnl.Pkg", "1.0.0", "sha256:jnl");
            WorkerIdentity w1 = new(new WorkerId("worker-1"), 1);
            WorkerIdentity w2 = new(new WorkerId("worker-2"), 1);
            WorkerIdentity w3 = new(new WorkerId("worker-3"), 1);
            PartitionId p0 = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w3, [spiderVer], ct);

            PartitionOwnership? p0Own = await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0Own);
            Assert.Equal(new OwnerEpoch(1), p0Own.OwnerEpoch);

            RebalanceOperationRecord started = await coord.BeginRebalanceAsync(
                new RebalanceOperationRecord(
                    "reb-jnl-1",
                    p0,
                    w1.WorkerId,
                    w2.WorkerId,
                    new OwnerEpoch(1),
                    new OwnerEpoch(2),
                    RebalancePhase.Active,
                    null,
                    DateTimeOffset.UtcNow,
                    SourceIncarnation: w1.Incarnation,
                    SourceEpoch: 1,
                    TargetIncarnation: w2.Incarnation),
                ct);
            Assert.Equal(RebalancePhase.Active, started.Phase);

            await coord.AdvanceRebalanceAsync(
                "reb-jnl-1",
                RebalancePhase.Active,
                RebalancePhase.Draining,
                checkpointJson: null,
                expectedEpoch: new OwnerEpoch(1),
                ct: ct);
            await coord.AdvanceRebalanceAsync(
                "reb-jnl-1",
                RebalancePhase.Draining,
                RebalancePhase.Checkpointed,
                checkpointJson: "{\"cursor\":7}",
                expectedEpoch: new OwnerEpoch(1),
                ct: ct);

            if (string.Equals(mode, "bad-owner", StringComparison.Ordinal))
            {
                await Assert.ThrowsAsync<InvalidStateTransitionException>(() => coord.AdvanceRebalanceAsync(
                    "reb-jnl-1",
                    RebalancePhase.Checkpointed,
                    RebalancePhase.OwnerTransferred,
                    checkpointJson: "{\"cursor\":7}",
                    committedOwner: w3.WorkerId,
                    expectedEpoch: new OwnerEpoch(1),
                    newEpoch: new OwnerEpoch(2),
                    leaseDuration: TimeSpan.FromSeconds(30),
                    ct: ct).AsTask());

                RebalanceOperationRecord? rebAfter = await coord.GetRebalanceAsync("reb-jnl-1", ct);
                Assert.NotNull(rebAfter);
                Assert.Equal(RebalancePhase.Checkpointed, rebAfter.Phase);

                PartitionOwnership partAfter = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
                Assert.Equal(w1.WorkerId, partAfter.OwnerWorkerId);
                Assert.Equal(new OwnerEpoch(1), partAfter.OwnerEpoch);
                Assert.Equal(RebalancePhase.Checkpointed, partAfter.Phase);
            }
            else if (string.Equals(mode, "bad-epoch", StringComparison.Ordinal))
            {
                await Assert.ThrowsAsync<InvalidStateTransitionException>(() => coord.AdvanceRebalanceAsync(
                    "reb-jnl-1",
                    RebalancePhase.Checkpointed,
                    RebalancePhase.OwnerTransferred,
                    checkpointJson: "{\"cursor\":7}",
                    committedOwner: w2.WorkerId,
                    expectedEpoch: new OwnerEpoch(1),
                    newEpoch: new OwnerEpoch(1),
                    leaseDuration: TimeSpan.FromSeconds(30),
                    ct: ct).AsTask());

                await Assert.ThrowsAsync<InvalidStateTransitionException>(() => coord.AdvanceRebalanceAsync(
                    "reb-jnl-1",
                    RebalancePhase.Checkpointed,
                    RebalancePhase.OwnerTransferred,
                    checkpointJson: "{\"cursor\":7}",
                    committedOwner: w2.WorkerId,
                    expectedEpoch: new OwnerEpoch(1),
                    newEpoch: new OwnerEpoch(99),
                    leaseDuration: TimeSpan.FromSeconds(30),
                    ct: ct).AsTask());

                RebalanceOperationRecord? rebAfter = await coord.GetRebalanceAsync("reb-jnl-1", ct);
                Assert.NotNull(rebAfter);
                Assert.Equal(RebalancePhase.Checkpointed, rebAfter.Phase);

                PartitionOwnership partAfter = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
                Assert.Equal(w1.WorkerId, partAfter.OwnerWorkerId);
                Assert.Equal(new OwnerEpoch(1), partAfter.OwnerEpoch);
                Assert.Equal(RebalancePhase.Checkpointed, partAfter.Phase);
            }
            else
            {
                RebalanceOperationRecord cutover = await coord.AdvanceRebalanceAsync(
                    "reb-jnl-1",
                    RebalancePhase.Checkpointed,
                    RebalancePhase.OwnerTransferred,
                    checkpointJson: "{\"cursor\":7}",
                    committedOwner: w2.WorkerId,
                    expectedEpoch: new OwnerEpoch(1),
                    newEpoch: new OwnerEpoch(2),
                    leaseDuration: TimeSpan.FromSeconds(30),
                    ct: ct);
                Assert.Equal(RebalancePhase.OwnerTransferred, cutover.Phase);

                PartitionOwnership partAfter = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
                Assert.Equal(w2.WorkerId, partAfter.OwnerWorkerId);
                Assert.Equal(new OwnerEpoch(2), partAfter.OwnerEpoch);
                Assert.Equal(RebalancePhase.OwnerTransferred, partAfter.Phase);
            }
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("plain-commit")]
    [InlineData("fenced-commit")]
    [InlineData("release-lease-lost")]
    [InlineData("renew-lease")]
    [InlineData("positive-control-commit")]
    public async Task Write_BlockedPastPartitionLeaseExpiry_By_ConcurrentRowLock_Rejects_With_Zero_Writes(string mode)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_test_wexp_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("WriteExp.Pkg", "1.0.0", "sha256:wexp");
            WorkerIdentity w1 = new(new WorkerId("worker-wexp-1"), 1);
            PartitionId p0 = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            PartitionOwnership? p0Own = await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromMilliseconds(1500), ct);
            Assert.NotNull(p0Own);

            TenantId tenant = new("tenant-wexp");
            SolutionId solution = new("sol-wexp");
            SpiderId spider = new("sp-wexp");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7921), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec spec = new(
                TaskKind.Operation, spider, spiderVer, "OpWexp", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":1}"), null, null, "bk-wexp-1", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            DedupScope scope = new(tenant, DedupScopeKind.Run, "7921", "src", "public", "OpWexp");
            DedupKey key = new(scope, Encoding.UTF8.GetBytes("bk-wexp-1"), new UInt128(0, 2)); // partition 0
            TaskSubmissionReceipt rec = Assert.Single(await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, key)], ct));
            await store.SealInputAsync(run.RunId, ct);

            LeasedTask leased = Assert.Single(await store.ClaimAsync(new TaskClaimRequest(p0, w1, 4), TimeSpan.FromSeconds(30), ct));
            Assert.Equal(rec.TaskId, leased.TaskId);

            await using NpgsqlConnection blockerConn = new(connStr);
            await blockerConn.OpenAsync(ct);
            await using NpgsqlTransaction blockerTx = await blockerConn.BeginTransactionAsync(ct);

            int blockerPid;
            await using (NpgsqlCommand pidCmd = new("SELECT pg_backend_pid();", blockerConn, blockerTx))
            {
                blockerPid = (int)(await pidCmd.ExecuteScalarAsync(ct))!;
            }

            bool lockRunRow = mode is "plain-commit" or "fenced-commit" or "positive-control-commit";
            if (lockRunRow)
            {
                await using NpgsqlCommand lockRunCmd = new("SELECT run_id FROM runtime.run WHERE run_id = @rid FOR UPDATE;", blockerConn, blockerTx);
                lockRunCmd.Parameters.AddWithValue("@rid", run.RunId.Value);
                Assert.Equal(run.RunId.Value, (long)(await lockRunCmd.ExecuteScalarAsync(ct))!);
            }
            else
            {
                await using NpgsqlCommand lockTaskCmd = new("SELECT task_id FROM runtime.task WHERE task_id = @tid FOR UPDATE;", blockerConn, blockerTx);
                lockTaskCmd.Parameters.AddWithValue("@tid", leased.TaskId.Value);
                Assert.Equal(leased.TaskId.Value, (long)(await lockTaskCmd.ExecuteScalarAsync(ct))!);
            }

            TaskSpec childSpec = new(
                TaskKind.Operation, spider, spiderVer, "OpChild", "op.v1",
                Encoding.UTF8.GetBytes("{\"child\":1}"), null, null, "bk-wexp-child", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None, parentTaskId: leased.TaskId);
            DedupKey childKey = new(scope, Encoding.UTF8.GetBytes("bk-wexp-child"), new UInt128(0, 3)); // partition 1
            TaskEffects richEffects = new(
                [new ResultEffect("op.v1", "{\"ok\":true}"u8.ToArray(), "bk-wexp-1", $"res-{mode}")],
                [new ChildTaskEffect(childSpec, childKey)],
                [],
                [],
                [new DomainEventEffect(new EventId(991001), "item.done", "{\"ok\":true}"u8.ToArray(), DateTimeOffset.UtcNow)],
                [],
                [new StagedAssetCommitRecord(
                    "obj-1",
                    tenant,
                    "local",
                    "k/1",
                    "deadbeef01",
                    12,
                    "application/octet-stream",
                    "a.bin",
                    "bk-wexp-1",
                    $"asset-{mode}",
                    "assets",
                    "https://example.invalid/a.bin",
                    "public",
                    "etag-1")]);

            CommitBatchItem commitItem = new(
                leased.TaskId,
                leased.AttemptEpoch,
                run.Generation,
                new AttemptOutcome(AttemptOutcomeKind.Succeeded, richEffects));

            ShardTransferRecord outgoingTransfer = new(
                TransferId: 0,
                run.RunId,
                leased.TaskId,
                "shard-0",
                "shard-1",
                new PartitionId(1),
                childSpec,
                childKey,
                ShardTransferStatus.Pending,
                DateTimeOffset.UtcNow);

            Task<IReadOnlyList<CommitItemResult>>? commitOp = null;
            Task<bool>? releaseOp = null;
            Task<IReadOnlyList<LeaseRenewResult>>? renewOp = null;

            switch (mode)
            {
                case "plain-commit":
                case "positive-control-commit":
                    commitOp = Task.Run(async () => await store.CommitBatchAsync([commitItem], ct), ct);
                    break;
                case "fenced-commit":
                    commitOp = Task.Run(async () => await store.CommitBatchFencedAsync(
                        p0, w1.WorkerId, p0Own.OwnerEpoch, [commitItem], [outgoingTransfer], ct), ct);
                    break;
                case "release-lease-lost":
                    releaseOp = Task.Run(async () => await store.ReleaseOrFailAsync(
                        leased.TaskId,
                        leased.AttemptEpoch,
                        new AttemptOutcome(AttemptOutcomeKind.LeaseLost, TaskEffects.Empty, "LeaseLost", "lost"),
                        ct), ct);
                    break;
                case "renew-lease":
                    renewOp = Task.Run(async () => await store.RenewLeasesAsync(
                        w1,
                        [new LeaseRenewItem(leased.TaskId, leased.AttemptEpoch)],
                        TimeSpan.FromSeconds(45),
                        ct), ct);
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(mode));
            }

            // Confirm via pg_blocking_pids() that the tested operation is blocked specifically on blockerPid.
            bool observedBlockingPid = false;
            await using (NpgsqlConnection obsConn = new(connStr))
            {
                await obsConn.OpenAsync(ct);
                DateTimeOffset waitDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
                while (DateTimeOffset.UtcNow < waitDeadline)
                {
                    await using NpgsqlCommand obsCmd = new("""
                        SELECT COUNT(*)
                        FROM pg_stat_activity a
                        WHERE a.datname = @db
                          AND a.pid <> @blocker_pid
                          AND @blocker_pid = ANY(pg_blocking_pids(a.pid));
                        """, obsConn);
                    obsCmd.Parameters.AddWithValue("@db", dbName);
                    obsCmd.Parameters.AddWithValue("@blocker_pid", blockerPid);
                    if ((long)(await obsCmd.ExecuteScalarAsync(ct))! > 0)
                    {
                        observedBlockingPid = true;
                        break;
                    }

                    await Task.Delay(20, ct);
                }
            }

            Assert.True(observedBlockingPid, $"Mode '{mode}' must block on blockerPid={blockerPid} via pg_blocking_pids.");

            await using (NpgsqlConnection clockConn = new(connStr))
            {
                await clockConn.OpenAsync(ct);
                if (string.Equals(mode, "positive-control-commit", StringComparison.Ordinal))
                {
                    await using NpgsqlCommand remCmd = new(
                        "SELECT EXTRACT(EPOCH FROM (lease_until - clock_timestamp())) * 1000.0 FROM cluster.partition WHERE partition_id = 0;",
                        clockConn);
                    double remainingMs = Convert.ToDouble(await remCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
                    Assert.True(remainingMs > 250.0, $"Expected positive control to unlock well before expiry, remainingMs={remainingMs:F1}");
                }
                else
                {
                    DateTimeOffset expDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
                    bool past100Ms = false;
                    while (DateTimeOffset.UtcNow < expDeadline)
                    {
                        await using NpgsqlCommand remCmd = new(
                            "SELECT EXTRACT(EPOCH FROM (lease_until - clock_timestamp())) * 1000.0 FROM cluster.partition WHERE partition_id = 0;",
                            clockConn);
                        double remainingMs = Convert.ToDouble(await remCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
                        if (remainingMs <= -100.0)
                        {
                            past100Ms = true;
                            break;
                        }

                        await Task.Delay(30, ct);
                    }

                    Assert.True(past100Ms, "Partition 0 lease_until did not pass <= -100ms past clock_timestamp().");
                }
            }

            await blockerTx.CommitAsync(ct);

            if (string.Equals(mode, "positive-control-commit", StringComparison.Ordinal))
            {
                CommitItemResult ok = Assert.Single(await commitOp!);
                Assert.True(ok.Committed);
                Assert.Single(await store.QueryResultsAsync(run.RunId, ct: ct));
                return;
            }

            if (commitOp is not null)
            {
                CommitItemResult rejected = Assert.Single(await commitOp);
                Assert.False(rejected.Committed);
            }
            else if (releaseOp is not null)
            {
                Assert.False(await releaseOp);
            }
            else if (renewOp is not null)
            {
                LeaseRenewResult renewRes = Assert.Single(await renewOp);
                Assert.False(renewRes.Renewed);
            }

            // Assert ZERO writes across runtime.result, child runtime.task, assets.reference, events.outbox, frontier.shard_transfer,
            // and verify leased task remained Leased at attempt_count == 1 with NULL outcome.
            await using NpgsqlConnection verifyConn = new(connStr);
            await verifyConn.OpenAsync(ct);
            Assert.Empty(await store.QueryResultsAsync(run.RunId, ct: ct));
            Assert.Equal(1L, (long)(await new NpgsqlCommand("SELECT COUNT(*) FROM runtime.task;", verifyConn).ExecuteScalarAsync(ct))!);
            Assert.Equal(0L, (long)(await new NpgsqlCommand("SELECT COUNT(*) FROM assets.reference;", verifyConn).ExecuteScalarAsync(ct))!);
            Assert.Equal(0L, (long)(await new NpgsqlCommand("SELECT COUNT(*) FROM events.outbox;", verifyConn).ExecuteScalarAsync(ct))!);
            Assert.Equal(0L, (long)(await new NpgsqlCommand("SELECT COUNT(*) FROM frontier.shard_transfer;", verifyConn).ExecuteScalarAsync(ct))!);

            await using (NpgsqlCommand taskCheckCmd = new(
                "SELECT state, attempt_count, lease_until FROM runtime.task WHERE task_id = @tid;",
                verifyConn))
            {
                taskCheckCmd.Parameters.AddWithValue("@tid", leased.TaskId.Value);
                await using NpgsqlDataReader tr = await taskCheckCmd.ExecuteReaderAsync(ct);
                Assert.True(await tr.ReadAsync(ct));
                Assert.Equal((int)TaskState.Leased, tr.GetInt32(0));
                Assert.Equal(1, tr.GetInt32(1));
                Assert.Equal(leased.LeaseExpiresAtUtc.ToUniversalTime(), tr.GetFieldValue<DateTimeOffset>(2).ToUniversalTime());
            }

            await using (NpgsqlCommand attCmd = new(
                "SELECT outcome FROM runtime.attempt WHERE task_id = @tid AND lease_epoch = @ep;",
                verifyConn))
            {
                attCmd.Parameters.AddWithValue("@tid", leased.TaskId.Value);
                attCmd.Parameters.AddWithValue("@ep", leased.AttemptEpoch.Value);
                object? outcomeObj = await attCmd.ExecuteScalarAsync(ct);
                Assert.True(outcomeObj is null or DBNull);
            }
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Fact]
    public async Task CommitBatch_MixedPartitions_BlockedPastOnePartitionExpiry_CommitsOnlyUnexpiredPartition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_test_mixp_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("MixExp.Pkg", "1.0.0", "sha256:mix");
            WorkerIdentity w1 = new(new WorkerId("worker-mix-1"), 1);
            PartitionId p0 = new(0);
            PartitionId p1 = new(1);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            Assert.NotNull(await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromMilliseconds(1500), ct));
            Assert.NotNull(await coord.AcquirePartitionAsync(p1, w1, TimeSpan.FromSeconds(30), ct));

            TenantId tenant = new("tenant-mix");
            SolutionId solution = new("sol-mix");
            SpiderId spider = new("sp-mix");
            RunRecord run = await store.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, spiderVer, new RunId(7931), IsInputSealed: false, RunState.Running),
                ct);

            DedupScope scope = new(tenant, DedupScopeKind.Run, "7931", "src", "public", "OpMix");
            TaskSpec spec0 = new(
                TaskKind.Operation, spider, spiderVer, "OpMix", "op.v1",
                Encoding.UTF8.GetBytes("{\"p\":0}"), null, null, "bk-mix-0", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);
            TaskSpec spec1 = new(
                TaskKind.Operation, spider, spiderVer, "OpMix", "op.v1",
                Encoding.UTF8.GetBytes("{\"p\":1}"), null, null, "bk-mix-1", tenant, solution, "src", "public",
                retryPolicy: RetryPolicy.None);

            // PartitionId = (int)((ulong)fpLo % 2)
            DedupKey key0 = new(scope, Encoding.UTF8.GetBytes("bk-mix-0"), new UInt128(0, 2)); // partition 0
            DedupKey key1 = new(scope, Encoding.UTF8.GetBytes("bk-mix-1"), new UInt128(0, 3)); // partition 1
            await store.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec0, key0), new TaskSubmissionItem(spec1, key1)], ct);
            await store.SealInputAsync(run.RunId, ct);

            LeasedTask lease0 = Assert.Single(await store.ClaimAsync(new TaskClaimRequest(p0, w1, 2), TimeSpan.FromSeconds(30), ct));
            LeasedTask lease1 = Assert.Single(await store.ClaimAsync(new TaskClaimRequest(p1, w1, 2), TimeSpan.FromSeconds(30), ct));

            await using NpgsqlConnection blockerConn = new(connStr);
            await blockerConn.OpenAsync(ct);
            await using NpgsqlTransaction blockerTx = await blockerConn.BeginTransactionAsync(ct);
            int blockerPid = (int)(await new NpgsqlCommand("SELECT pg_backend_pid();", blockerConn, blockerTx).ExecuteScalarAsync(ct))!;
            await using (NpgsqlCommand lockRunCmd = new("SELECT run_id FROM runtime.run WHERE run_id = @rid FOR UPDATE;", blockerConn, blockerTx))
            {
                lockRunCmd.Parameters.AddWithValue("@rid", run.RunId.Value);
                Assert.Equal(run.RunId.Value, (long)(await lockRunCmd.ExecuteScalarAsync(ct))!);
            }

            CommitBatchItem item0 = new(
                lease0.TaskId,
                lease0.AttemptEpoch,
                run.Generation,
                new AttemptOutcome(
                    AttemptOutcomeKind.Succeeded,
                    new TaskEffects([new ResultEffect("op.v1", "{\"p\":0}"u8.ToArray(), "bk-mix-0", "res-mix-0")], [], [], [], [], [])));
            CommitBatchItem item1 = new(
                lease1.TaskId,
                lease1.AttemptEpoch,
                run.Generation,
                new AttemptOutcome(
                    AttemptOutcomeKind.Succeeded,
                    new TaskEffects([new ResultEffect("op.v1", "{\"p\":1}"u8.ToArray(), "bk-mix-1", "res-mix-1")], [], [], [], [], [])));

            Task<IReadOnlyList<CommitItemResult>> commitTask = Task.Run(
                async () => await store.CommitBatchAsync([item0, item1], ct),
                ct);

            await using (NpgsqlConnection obsConn = new(connStr))
            {
                await obsConn.OpenAsync(ct);
                DateTimeOffset waitDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
                bool blocked = false;
                while (DateTimeOffset.UtcNow < waitDeadline)
                {
                    await using NpgsqlCommand obsCmd = new("""
                        SELECT COUNT(*)
                        FROM pg_stat_activity a
                        WHERE a.datname = @db
                          AND a.pid <> @blocker_pid
                          AND @blocker_pid = ANY(pg_blocking_pids(a.pid));
                        """, obsConn);
                    obsCmd.Parameters.AddWithValue("@db", dbName);
                    obsCmd.Parameters.AddWithValue("@blocker_pid", blockerPid);
                    if ((long)(await obsCmd.ExecuteScalarAsync(ct))! > 0)
                    {
                        blocked = true;
                        break;
                    }

                    await Task.Delay(20, ct);
                }

                Assert.True(blocked);

                DateTimeOffset expDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
                bool p0Expired = false;
                while (DateTimeOffset.UtcNow < expDeadline)
                {
                    double rem0 = Convert.ToDouble(
                        await new NpgsqlCommand("SELECT EXTRACT(EPOCH FROM (lease_until - clock_timestamp())) * 1000.0 FROM cluster.partition WHERE partition_id = 0;", obsConn).ExecuteScalarAsync(ct),
                        CultureInfo.InvariantCulture);
                    if (rem0 <= -100.0)
                    {
                        p0Expired = true;
                        break;
                    }

                    await Task.Delay(30, ct);
                }

                Assert.True(p0Expired);
            }

            await blockerTx.CommitAsync(ct);

            IReadOnlyList<CommitItemResult> batchResults = await commitTask;
            Assert.Equal(2, batchResults.Count);
            Assert.False(batchResults[0].Committed);
            Assert.True(batchResults[1].Committed);

            CommittedResultRecord committed = Assert.Single(await store.QueryResultsAsync(run.RunId, ct: ct));
            Assert.Equal("res-mix-1", committed.IdempotencyKey);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Fact]
    public async Task AdvanceRebalance_Rejects_CommittedOwner_And_NewEpoch_On_PreCutover_Transitions_And_CutsOver_Strictly_Once()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_test_precut_{Guid.NewGuid():N}"[..27];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore store = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await store.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            SpiderVersionId spiderVer = new("PreCut.Pkg", "1.0.0", "sha256:precut");
            WorkerIdentity w1 = new(new WorkerId("worker-1"), 1);
            WorkerIdentity w2 = new(new WorkerId("worker-2"), 1);
            PartitionId p0 = new(0);
            PartitionId p1 = new(1);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2, [spiderVer], ct);

            PartitionOwnership? p0Own = await coord.AcquirePartitionAsync(p0, w1, TimeSpan.FromSeconds(30), ct);
            PartitionOwnership? p1Own = await coord.AcquirePartitionAsync(p1, w1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0Own);
            Assert.NotNull(p1Own);

            await coord.BeginRebalanceAsync(
                new RebalanceOperationRecord(
                    "reb-precut-1",
                    p0,
                    w1.WorkerId,
                    w2.WorkerId,
                    new OwnerEpoch(1),
                    new OwnerEpoch(2),
                    RebalancePhase.Active,
                    null,
                    DateTimeOffset.UtcNow,
                    SourceIncarnation: w1.Incarnation,
                    SourceEpoch: 1,
                    TargetIncarnation: w2.Incarnation),
                ct);

            // Passing matching committedOwner + newEpoch during Active -> Draining MUST be rejected with zero mutation!
            await Assert.ThrowsAsync<InvalidStateTransitionException>(() => coord.AdvanceRebalanceAsync(
                "reb-precut-1",
                RebalancePhase.Active,
                RebalancePhase.Draining,
                checkpointJson: null,
                committedOwner: w2.WorkerId,
                expectedEpoch: new OwnerEpoch(1),
                newEpoch: new OwnerEpoch(2),
                leaseDuration: TimeSpan.FromSeconds(30),
                ct: ct).AsTask());

            PartitionOwnership partAfterReject1 = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
            Assert.Equal(w1.WorkerId, partAfterReject1.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(1), partAfterReject1.OwnerEpoch);
            Assert.Equal(RebalancePhase.Active, partAfterReject1.Phase);

            // Normal Active -> Draining succeeds without changing owner or epoch
            RebalanceOperationRecord draining = await coord.AdvanceRebalanceAsync(
                "reb-precut-1",
                RebalancePhase.Active,
                RebalancePhase.Draining,
                checkpointJson: null,
                expectedEpoch: new OwnerEpoch(1),
                ct: ct);
            Assert.Equal(RebalancePhase.Draining, draining.Phase);
            PartitionOwnership partDraining = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
            Assert.Equal(w1.WorkerId, partDraining.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(1), partDraining.OwnerEpoch);
            Assert.Equal(RebalancePhase.Draining, partDraining.Phase);

            // Passing matching committedOwner + newEpoch during Draining -> Checkpointed MUST also be rejected!
            await Assert.ThrowsAsync<InvalidStateTransitionException>(() => coord.AdvanceRebalanceAsync(
                "reb-precut-1",
                RebalancePhase.Draining,
                RebalancePhase.Checkpointed,
                checkpointJson: "{\"cursor\":1}",
                committedOwner: w2.WorkerId,
                expectedEpoch: new OwnerEpoch(1),
                newEpoch: new OwnerEpoch(2),
                ct: ct).AsTask());

            PartitionOwnership partAfterReject2 = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
            Assert.Equal(w1.WorkerId, partAfterReject2.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(1), partAfterReject2.OwnerEpoch);
            Assert.Equal(RebalancePhase.Draining, partAfterReject2.Phase);

            // Normal Checkpointed -> OwnerTransferred -> Active completes cutover strictly at OwnerTransferred
            await coord.AdvanceRebalanceAsync(
                "reb-precut-1",
                RebalancePhase.Draining,
                RebalancePhase.Checkpointed,
                checkpointJson: "{\"cursor\":1}",
                expectedEpoch: new OwnerEpoch(1),
                ct: ct);
            PartitionOwnership partCheckpointed = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
            Assert.Equal(w1.WorkerId, partCheckpointed.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(1), partCheckpointed.OwnerEpoch);

            await coord.AdvanceRebalanceAsync(
                "reb-precut-1",
                RebalancePhase.Checkpointed,
                RebalancePhase.OwnerTransferred,
                checkpointJson: "{\"cursor\":1}",
                committedOwner: w2.WorkerId,
                expectedEpoch: new OwnerEpoch(1),
                newEpoch: new OwnerEpoch(2),
                leaseDuration: TimeSpan.FromSeconds(30),
                ct: ct);
            PartitionOwnership partCutover = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
            Assert.Equal(w2.WorkerId, partCutover.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(2), partCutover.OwnerEpoch);
            Assert.Equal(RebalancePhase.OwnerTransferred, partCutover.Phase);

            await coord.AdvanceRebalanceAsync(
                "reb-precut-1",
                RebalancePhase.OwnerTransferred,
                RebalancePhase.Active,
                checkpointJson: "{\"cursor\":1}",
                committedOwner: w2.WorkerId,
                expectedEpoch: new OwnerEpoch(2),
                newEpoch: new OwnerEpoch(2),
                leaseDuration: TimeSpan.FromSeconds(30),
                ct: ct);
            PartitionOwnership partActive = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p0);
            Assert.Equal(w2.WorkerId, partActive.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(2), partActive.OwnerEpoch);
            Assert.Equal(RebalancePhase.Active, partActive.Phase);

            // Crash-recovery replay on p1 starting from Draining completes cleanly via RebalanceCoordinator
            await coord.BeginRebalanceAsync(
                new RebalanceOperationRecord(
                    "reb-precut-replay-p1",
                    p1,
                    w1.WorkerId,
                    w2.WorkerId,
                    new OwnerEpoch(1),
                    new OwnerEpoch(2),
                    RebalancePhase.Active,
                    null,
                    DateTimeOffset.UtcNow,
                    SourceIncarnation: w1.Incarnation,
                    SourceEpoch: 1,
                    TargetIncarnation: w2.Incarnation),
                ct);
            await coord.AdvanceRebalanceAsync(
                "reb-precut-replay-p1",
                RebalancePhase.Active,
                RebalancePhase.Draining,
                checkpointJson: null,
                expectedEpoch: new OwnerEpoch(1),
                ct: ct);

            RebalanceCoordinator rebCoord = new(coord);
            IReadOnlyList<RebalanceOperationRecord> recovered = await rebCoord.RecoverPendingRebalancesAsync(TimeSpan.FromSeconds(30), ct);
            RebalanceOperationRecord p1Recovered = Assert.Single(recovered, r => r.OperationId == "reb-precut-replay-p1");
            Assert.Equal(RebalancePhase.Active, p1Recovered.Phase);

            PartitionOwnership p1Final = Assert.Single(await coord.GetPartitionsAsync(ct), p => p.PartitionId == p1);
            Assert.Equal(w2.WorkerId, p1Final.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(2), p1Final.OwnerEpoch);
            Assert.Equal(RebalancePhase.Active, p1Final.Phase);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    private static async Task CreatePgDatabaseAsync(string adminConn, string dbName, CancellationToken ct)
    {
        await using NpgsqlConnection admin = new(adminConn);
        await admin.OpenAsync(ct);
        await using NpgsqlCommand cmd = new($"""CREATE DATABASE "{dbName}";""", admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropPgDatabaseAsync(string adminConn, string dbName, CancellationToken ct)
    {
        await using NpgsqlConnection admin = new(adminConn);
        await admin.OpenAsync(ct);
        await using NpgsqlCommand cmd = new($"""DROP DATABASE IF EXISTS "{dbName}" WITH (FORCE);""", admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }
}
