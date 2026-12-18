using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Persistence.PostgreSql;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Fault;

public sealed class ClusterEpochRebalanceFaultTests
{
    public static TheoryData<RebalancePhase> GracefulCrashSteps() =>
    [
        RebalancePhase.Draining,
        RebalancePhase.Checkpointed,
        RebalancePhase.OwnerTransferred,
        RebalancePhase.Active,
    ];

    public static TheoryData<RebalancePhase> ForcedCrashSteps() =>
    [
        RebalancePhase.Expired,
        RebalancePhase.Fenced,
        RebalancePhase.Recovering,
        RebalancePhase.Active,
    ];

    [Theory]
    [MemberData(nameof(GracefulCrashSteps))]
    public async Task R15_Graceful_Partition_Transfer_Crash_At_Every_Step_Recovers_Without_Dual_Owners_Or_Stale_Writes(
        RebalancePhase crashBeforePhase)
    {
        await VerifyStepCrashAndRecoveryAsync(isGraceful: true, crashBeforePhase);
    }

    [Theory]
    [MemberData(nameof(ForcedCrashSteps))]
    public async Task R15_Forced_Partition_Takeover_Crash_At_Every_Step_Recovers_Without_Dual_Owners_Or_Stale_Writes(
        RebalancePhase crashBeforePhase)
    {
        await VerifyStepCrashAndRecoveryAsync(isGraceful: false, crashBeforePhase);
    }

    private static async Task VerifyStepCrashAndRecoveryAsync(bool isGraceful, RebalancePhase crashBeforePhase)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_r15_{Guid.NewGuid():N}"[..25];

        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore frontierStore = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);

            await using PostgresClusterCoordinator coordOld = new(connStr, "shard-0");
            await using PostgresClusterCoordinator coordNew = new(connStr, "shard-0");

            WorkerIdentity oldIdentity = new(new WorkerId("coord-old"), 1);
            WorkerIdentity newIdentity = new(new WorkerId("coord-new"), 1);
            SpiderVersionId spiderVer = new("Fault.Spider", "1.0.0", "sha256:r15");
            PartitionId partition = new(0);

            await coordOld.RegisterWorkerAsync(oldIdentity, [spiderVer], ct);
            await coordNew.RegisterWorkerAsync(newIdentity, [spiderVer], ct);

            // coord-old acquires partition 0 at OwnerEpoch = 1
            PartitionOwnership? initial = await coordOld.AcquirePartitionAsync(partition, oldIdentity, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(initial);
            Assert.Equal(new OwnerEpoch(1), initial.OwnerEpoch);

            // Create Run and submit 1 task
            TenantId tenant = new("tenant-r15");
            RunRecord run = await frontierStore.CreateRunAsync(
                new CreateRunRequest(tenant, new SolutionId("sol-r15"), new SpiderId("sp-r15"), spiderVer, new RunId(8001), IsInputSealed: false, RunState.Running),
                ct);

            TaskSpec spec = new(TaskKind.Operation, new SpiderId("sp-r15"), spiderVer, "Op", "op.v1", Encoding.UTF8.GetBytes("{\"k\":1}"), null, null, "bk-1", tenant, new SolutionId("sol-r15"), "src", "public");
            DedupScope scope = new(tenant, DedupScopeKind.Run, "8001", "src", "public", "Op");
            await frontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, new DedupKey(scope, Encoding.UTF8.GetBytes("bk-1"), new UInt128(1, 2)))], ct);
            await frontierStore.SealInputAsync(run.RunId, ct);

            // coord-old claims a task while still owning epoch 1 with a short lease so it expires cleanly without clock forging
            IReadOnlyList<LeasedTask> oldClaimed = await frontierStore.ClaimFencedAsync(
                new TaskClaimRequest(partition, oldIdentity, 1),
                oldIdentity.WorkerId,
                initial.OwnerEpoch,
                TimeSpan.FromMilliseconds(300),
                ct);
            LeasedTask staleTask = Assert.Single(oldClaimed);

            // Start rebalance with fault injection right before crashBeforePhase
            RebalanceCoordinator rebOld = new(coordOld);
            string opId = $"reb-{dbName}";

            await Assert.ThrowsAsync<SimulatedCoordinatorCrashException>(async () =>
            {
                if (isGraceful)
                {
                    await rebOld.ExecuteGracefulTransferAsync(
                        opId,
                        partition,
                        oldIdentity.WorkerId,
                        newIdentity.WorkerId,
                        initial.OwnerEpoch,
                        "{\"cursor\":1}",
                        TimeSpan.FromSeconds(15),
                        phase => phase == crashBeforePhase
                            ? ValueTask.FromException(new SimulatedCoordinatorCrashException(phase))
                            : ValueTask.CompletedTask,
                        ct);
                }
                else
                {
                    await rebOld.ExecuteForcedTakeoverAsync(
                        opId,
                        partition,
                        oldIdentity.WorkerId,
                        newIdentity.WorkerId,
                        initial.OwnerEpoch,
                        TimeSpan.FromSeconds(15),
                        phase => phase == crashBeforePhase
                            ? ValueTask.FromException(new SimulatedCoordinatorCrashException(phase))
                            : ValueTask.CompletedTask,
                        ct);
                }
            });

            // At the crash point: never dual active owners!
            IReadOnlyList<PartitionOwnership> midPartitions = await coordNew.GetPartitionsAsync(ct);
            Assert.True(midPartitions.Count(static p => p.Phase == RebalancePhase.Active) <= 1);

            // If old owner was already drained/fenced/transferred, PG immediately rejects old renew/claim/commit
            if (crashBeforePhase != RebalancePhase.Draining && crashBeforePhase != RebalancePhase.Expired)
            {
                Assert.Null(await coordOld.RenewPartitionAsync(partition, oldIdentity, initial.OwnerEpoch, TimeSpan.FromSeconds(15), ct));
                IReadOnlyList<CommitItemResult> midStaleCommit = await frontierStore.CommitBatchFencedAsync(
                    partition,
                    oldIdentity.WorkerId,
                    initial.OwnerEpoch,
                    [new CommitBatchItem(staleTask.TaskId, staleTask.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                    ct: ct);
                Assert.False(Assert.Single(midStaleCommit).Committed);
            }

            // Surviving coord-new recovers interrupted rebalance journal to Active at OwnerEpoch = 2
            RebalanceCoordinator rebNew = new(coordNew);
            IReadOnlyList<RebalanceOperationRecord> recovered = await rebNew.RecoverPendingRebalancesAsync(TimeSpan.FromSeconds(15), ct);
            RebalanceOperationRecord completedOp = Assert.Single(recovered);
            Assert.Equal(RebalancePhase.Active, completedOp.Phase);
            Assert.Equal(new OwnerEpoch(2), completedOp.NewEpoch);

            // Verify single Active owner = coord-new at OwnerEpoch = 2
            IReadOnlyList<PartitionOwnership> finalPartitions = await coordNew.GetPartitionsAsync(ct);
            PartitionOwnership activeOwner = Assert.Single(finalPartitions);
            Assert.Equal(newIdentity.WorkerId, activeOwner.OwnerWorkerId);
            Assert.Equal(new OwnerEpoch(2), activeOwner.OwnerEpoch);
            Assert.Equal(RebalancePhase.Active, activeOwner.Phase);

            // Old coordinator (epoch 1) MUST be 100% rejected on renew, fenced claim, and fenced commit!
            Assert.Null(await coordOld.RenewPartitionAsync(partition, oldIdentity, initial.OwnerEpoch, TimeSpan.FromSeconds(15), ct));
            Assert.Empty(await frontierStore.ClaimFencedAsync(
                new TaskClaimRequest(partition, oldIdentity, 4),
                oldIdentity.WorkerId,
                initial.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct));

            IReadOnlyList<CommitItemResult> staleCommit = await frontierStore.CommitBatchFencedAsync(
                partition,
                oldIdentity.WorkerId,
                initial.OwnerEpoch,
                [new CommitBatchItem(staleTask.TaskId, staleTask.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, new TaskEffects([new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"stale\":true}"), "bk-1", "stale-res")], [], [], [], [], [])))],
                ct: ct);
            Assert.False(Assert.Single(staleCommit).Committed);

            // Recover expired lease after actual lease expiration, then new owner (epoch 2) executes cleanly with 0 duplicates!
            await Task.Delay(350, ct);
            await frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 10, ct);
            IReadOnlyList<LeasedTask> newClaimed = await frontierStore.ClaimFencedAsync(
                new TaskClaimRequest(partition, newIdentity, 4),
                newIdentity.WorkerId,
                activeOwner.OwnerEpoch,
                TimeSpan.FromSeconds(15),
                ct);
            LeasedTask validTask = Assert.Single(newClaimed);
            Assert.Equal(new AttemptEpoch(2), validTask.AttemptEpoch);

            IReadOnlyList<CommitItemResult> validCommit = await frontierStore.CommitBatchFencedAsync(
                partition,
                newIdentity.WorkerId,
                activeOwner.OwnerEpoch,
                [new CommitBatchItem(validTask.TaskId, validTask.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, new TaskEffects([new ResultEffect("op.v1", Encoding.UTF8.GetBytes("{\"valid\":true}"), "bk-1", "valid-res")], [], [], [], [], [])))],
                ct: ct);
            Assert.True(Assert.Single(validCommit).Committed);

            RunRecord? finalized = await frontierStore.TryFinalizeRunAsync(run.RunId, ct);
            Assert.Equal(RunState.Succeeded, finalized?.State);

            IReadOnlyList<CommittedResultRecord> results = await frontierStore.QueryResultsAsync(run.RunId, ct: ct);
            CommittedResultRecord singleResult = Assert.Single(results);
            Assert.Equal("valid-res", singleResult.IdempotencyKey);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    private sealed class SimulatedCoordinatorCrashException(RebalancePhase phase)
        : Exception($"Simulated coordinator crash before RebalancePhase.{phase}.")
    {
    }

    [Theory]
    [InlineData(RebalancePhase.Draining)]
    [InlineData(RebalancePhase.Checkpointed)]
    [InlineData(RebalancePhase.OwnerTransferred)]
    public async Task P0_1B_WorkerIncarnationTakeover_During_InFlight_GracefulTransfer_Fails_Cleanly_Without_Poisoning_New_Partition(
        RebalancePhase injectTakeoverBeforePhase)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_p01b_{Guid.NewGuid():N}"[..25];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore frontierStore = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);

            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            WorkerIdentity w1Inc1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w1Inc2 = new(new WorkerId("w1"), 2);
            WorkerIdentity w2Inc1 = new(new WorkerId("w2"), 1);
            SpiderVersionId spiderVer = new("Fault.P01B", "1.0.0", "sha256:p01b");
            PartitionId partition = new(0);

            await coord.RegisterWorkerAsync(w1Inc1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2Inc1, [spiderVer], ct);

            PartitionOwnership? p0Epoch1 = await coord.AcquirePartitionAsync(partition, w1Inc1, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0Epoch1);
            Assert.Equal(new OwnerEpoch(1), p0Epoch1.OwnerEpoch);

            TenantId tenant = new("tenant-p01b");
            RunRecord run = await frontierStore.CreateRunAsync(
                new CreateRunRequest(tenant, new SolutionId("sol-p01b"), new SpiderId("sp-p01b"), spiderVer, new RunId(8101), IsInputSealed: false, RunState.Running),
                ct);
            TaskSpec spec = new(
                TaskKind.Operation, new SpiderId("sp-p01b"), spiderVer, "Op", "op.v1",
                Encoding.UTF8.GetBytes("{\"k\":1}"), null, null, "bk-p01b", tenant, new SolutionId("sol-p01b"), "src", "public");
            DedupScope scope = new(tenant, DedupScopeKind.Run, "8101", "src", "public", "Op");
            await frontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, new DedupKey(scope, Encoding.UTF8.GetBytes("bk-p01b"), new UInt128(0, 1)))], ct);
            await frontierStore.SealInputAsync(run.RunId, ct);

            RebalanceCoordinator reb = new(coord);
            string opId = $"reb-p01b-{injectTakeoverBeforePhase}";
            PartitionOwnership? p0Inc2 = null;

            await Assert.ThrowsAsync<InvalidStateTransitionException>(async () =>
            {
                await reb.ExecuteGracefulTransferAsync(
                    opId,
                    partition,
                    w1Inc1.WorkerId,
                    w2Inc1.WorkerId,
                    p0Epoch1.OwnerEpoch,
                    "{\"cursor\":1}",
                    TimeSpan.FromSeconds(30),
                    async phase =>
                    {
                        if (phase == injectTakeoverBeforePhase)
                        {
                            await coord.RegisterWorkerAsync(w1Inc2, [spiderVer], ct);
                            p0Inc2 = await coord.AcquirePartitionAsync(partition, w1Inc2, TimeSpan.FromSeconds(30), ct);
                        }
                    },
                    ct);
            });

            Assert.NotNull(p0Inc2);
            Assert.Equal(new OwnerEpoch(3), p0Inc2.OwnerEpoch);

            // Authoritative partition MUST remain owner=w1, incarnation=2, epoch=3, status='active'!
            await using (NpgsqlConnection verifyConn = new(connStr))
            {
                await verifyConn.OpenAsync(ct);
                await using NpgsqlCommand cmd = new(
                    "SELECT owner_id, owner_incarnation, owner_epoch, status FROM cluster.partition WHERE partition_id = 0;",
                    verifyConn);
                await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("w1", reader.GetString(0));
                Assert.Equal(2L, reader.GetInt64(1));
                Assert.Equal(3L, reader.GetInt64(2));
                Assert.Equal("active", reader.GetString(3));
            }

            RebalanceOperationRecord? rebRecord = await coord.GetRebalanceAsync(opId, ct);
            Assert.NotNull(rebRecord);
            Assert.Equal(RebalancePhase.Aborted, rebRecord.Phase);

            // Journal replay recovery MUST leave w1(inc=2)'s partition completely untouched!
            IReadOnlyList<RebalanceOperationRecord> replayed = await reb.RecoverPendingRebalancesAsync(TimeSpan.FromSeconds(30), ct);
            Assert.Empty(replayed);

            // w1(inc=2) can renew partition 0, claim the task, and commit Succeeded!
            PartitionOwnership? renewed = await coord.RenewPartitionAsync(partition, w1Inc2, p0Inc2.OwnerEpoch, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(renewed);
            Assert.Equal(RebalancePhase.Active, renewed.Phase);

            LeasedTask leased = Assert.Single(await frontierStore.ClaimFencedAsync(
                new TaskClaimRequest(partition, w1Inc2, 4),
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                TimeSpan.FromSeconds(30),
                ct));
            IReadOnlyList<CommitItemResult> commit = await frontierStore.CommitBatchFencedAsync(
                partition,
                w1Inc2.WorkerId,
                p0Inc2.OwnerEpoch,
                [new CommitBatchItem(leased.TaskId, leased.AttemptEpoch, run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                ct: ct);
            Assert.True(Assert.Single(commit).Committed);
            Assert.Equal(RunState.Succeeded, (await frontierStore.TryFinalizeRunAsync(run.RunId, ct))?.State);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Fact]
    public async Task P0_1B_JournalReplayRecovery_Aborts_Superseded_Rebalance_Without_Touching_New_Partition()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_p01b_rec_{Guid.NewGuid():N}"[..25];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore frontierStore = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);

            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");
            WorkerIdentity w1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w2 = new(new WorkerId("w2"), 1);
            WorkerIdentity w3 = new(new WorkerId("w3"), 1);
            SpiderVersionId spiderVer = new("Fault.P01B.Rec", "1.0.0", "sha256:p01b-rec");
            PartitionId partition = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w3, [spiderVer], ct);

            PartitionOwnership? p0Epoch1 = await coord.AcquirePartitionAsync(partition, w1, TimeSpan.FromSeconds(15), ct);
            Assert.NotNull(p0Epoch1);

            RebalanceCoordinator reb = new(coord);
            const string opId = "reb-crash-before-cutover";
            await Assert.ThrowsAsync<SimulatedCoordinatorCrashException>(async () =>
            {
                await reb.ExecuteGracefulTransferAsync(
                    opId,
                    partition,
                    w1.WorkerId,
                    w2.WorkerId,
                    p0Epoch1.OwnerEpoch,
                    "{\"cursor\":1}",
                    TimeSpan.FromSeconds(15),
                    phase => phase == RebalancePhase.OwnerTransferred
                        ? ValueTask.FromException(new SimulatedCoordinatorCrashException(phase))
                        : ValueTask.CompletedTask,
                    ct);
            });

            // Simulate partition lease expiration and takeover by w3 at epoch = 2 while coordinator was down.
            await using (NpgsqlConnection mutateConn = new(connStr))
            {
                await mutateConn.OpenAsync(ct);
                await using NpgsqlCommand expireCmd = new(
                    "UPDATE cluster.partition SET status = 'expired', lease_until = clock_timestamp() - interval '1 second' WHERE partition_id = 0;",
                    mutateConn);
                await expireCmd.ExecuteNonQueryAsync(ct);
            }

            PartitionOwnership? p0W3 = await coord.AcquirePartitionAsync(partition, w3, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(p0W3);
            Assert.Equal(new OwnerEpoch(2), p0W3.OwnerEpoch);

            // Replay interrupted rebalance journal -> MUST abort the stale journal entry without touching w3's active partition!
            IReadOnlyList<RebalanceOperationRecord> recovered = await reb.RecoverPendingRebalancesAsync(TimeSpan.FromSeconds(30), ct);
            RebalanceOperationRecord abortedOp = Assert.Single(recovered);
            Assert.Equal(RebalancePhase.Aborted, abortedOp.Phase);

            await using (NpgsqlConnection verifyConn = new(connStr))
            {
                await verifyConn.OpenAsync(ct);
                await using NpgsqlCommand cmd = new(
                    "SELECT owner_id, owner_incarnation, owner_epoch, status FROM cluster.partition WHERE partition_id = 0;",
                    verifyConn);
                await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("w3", reader.GetString(0));
                Assert.Equal(1L, reader.GetInt64(1));
                Assert.Equal(2L, reader.GetInt64(2));
                Assert.Equal("active", reader.GetString(3));
            }

            Assert.NotNull(await coord.RenewPartitionAsync(partition, w3, p0W3.OwnerEpoch, TimeSpan.FromSeconds(30), ct));
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(RebalancePhase.Checkpointed)]
    [InlineData(RebalancePhase.OwnerTransferred)]
    public async Task Round5_GracefulPreCutover_TargetIncarnationChange_AbortsRebalance_And_Restores_Source_Active(
        RebalancePhase crashBeforePhase)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_r5_pre_{Guid.NewGuid():N}"[..25];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore frontierStore = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            WorkerIdentity w1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w2Inc1 = new(new WorkerId("w2"), 1);
            WorkerIdentity w2Inc2 = new(new WorkerId("w2"), 2);
            SpiderVersionId spiderVer = new("Fault.R5Pre", "1.0.0", "sha256:r5pre");
            PartitionId partition = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2Inc1, [spiderVer], ct);
            PartitionOwnership p0 = (await coord.AcquirePartitionAsync(partition, w1, TimeSpan.FromSeconds(30), ct))!;

            RebalanceCoordinator reb = new(coord);
            string opId = $"reb-pre-tgt-{crashBeforePhase}";

            // Crash right before Checkpointed (so DB is Draining) or right before OwnerTransferred (so DB is Checkpointed).
            await Assert.ThrowsAsync<SimulatedCoordinatorCrashException>(async () =>
            {
                await reb.ExecuteGracefulTransferAsync(
                    opId,
                    partition,
                    w1.WorkerId,
                    w2Inc1.WorkerId,
                    p0.OwnerEpoch,
                    "{\"cursor\":1}",
                    TimeSpan.FromSeconds(30),
                    phase => phase == crashBeforePhase
                        ? ValueTask.FromException(new SimulatedCoordinatorCrashException(phase))
                        : ValueTask.CompletedTask,
                    ct);
            });

            // Target w2 restarts with incarnation 2 BEFORE cutover -> rebalance MUST abort AND w1's partition MUST return to 'active'!
            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w2Inc2, [spiderVer], ct));

            RebalanceOperationRecord? abortedOp = await coord.GetRebalanceAsync(opId, ct);
            Assert.NotNull(abortedOp);
            Assert.Equal(RebalancePhase.Aborted, abortedOp.Phase);

            Assert.Empty(await reb.RecoverPendingRebalancesAsync(TimeSpan.FromSeconds(30), ct));

            PartitionOwnership? w1Renewed = await coord.RenewPartitionAsync(partition, w1, p0.OwnerEpoch, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(w1Renewed);
            Assert.Equal(RebalancePhase.Active, w1Renewed.Phase);
            Assert.Equal(p0.OwnerEpoch, w1Renewed.OwnerEpoch);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(true, RebalancePhase.Active)]
    [InlineData(false, RebalancePhase.Recovering)]
    [InlineData(false, RebalancePhase.Active)]
    public async Task Round5_PostCutover_OldSourceIncarnationChange_Allows_Recovery_To_Activate_NewOwner(
        bool isGraceful,
        RebalancePhase crashBeforePhase)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_r5_post_{Guid.NewGuid():N}"[..25];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore frontierStore = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            WorkerIdentity w1Inc1 = new(new WorkerId("w1"), 1);
            WorkerIdentity w1Inc2 = new(new WorkerId("w1"), 2);
            WorkerIdentity w2 = new(new WorkerId("w2"), 1);
            SpiderVersionId spiderVer = new("Fault.R5Post", "1.0.0", "sha256:r5post");
            PartitionId partition = new(0);

            await coord.RegisterWorkerAsync(w1Inc1, [spiderVer], ct);
            await coord.RegisterWorkerAsync(w2, [spiderVer], ct);
            PartitionOwnership p0 = (await coord.AcquirePartitionAsync(partition, w1Inc1, TimeSpan.FromSeconds(30), ct))!;

            RebalanceCoordinator reb = new(coord);
            string opId = $"reb-post-src-{(isGraceful ? "g" : "f")}-{crashBeforePhase}";

            await Assert.ThrowsAsync<SimulatedCoordinatorCrashException>(async () =>
            {
                if (isGraceful)
                {
                    await reb.ExecuteGracefulTransferAsync(
                        opId,
                        partition,
                        w1Inc1.WorkerId,
                        w2.WorkerId,
                        p0.OwnerEpoch,
                        "{\"cursor\":1}",
                        TimeSpan.FromSeconds(30),
                        phase => phase == crashBeforePhase
                            ? ValueTask.FromException(new SimulatedCoordinatorCrashException(phase))
                            : ValueTask.CompletedTask,
                        ct);
                }
                else
                {
                    await reb.ExecuteForcedTakeoverAsync(
                        opId,
                        partition,
                        w1Inc1.WorkerId,
                        w2.WorkerId,
                        p0.OwnerEpoch,
                        TimeSpan.FromSeconds(30),
                        phase => phase == crashBeforePhase
                            ? ValueTask.FromException(new SimulatedCoordinatorCrashException(phase))
                            : ValueTask.CompletedTask,
                        ct);
                }
            });

            // Old source w1 restarts with incarnation 2 AFTER cutover (w2 already owns epoch 2 in transferring/fenced/recovering) ->
            // MUST NOT abort rebalance or touch w2's partition!
            Assert.Equal(WorkerState.Active, await coord.RegisterWorkerAsync(w1Inc2, [spiderVer], ct));

            RebalanceOperationRecord? midOp = await coord.GetRebalanceAsync(opId, ct);
            Assert.NotNull(midOp);
            Assert.NotEqual(RebalancePhase.Aborted, midOp.Phase);

            IReadOnlyList<RebalanceOperationRecord> recovered = await reb.RecoverPendingRebalancesAsync(TimeSpan.FromSeconds(30), ct);
            RebalanceOperationRecord completed = Assert.Single(recovered);
            Assert.Equal(RebalancePhase.Active, completed.Phase);
            Assert.Equal(new OwnerEpoch(2), completed.NewEpoch);

            PartitionOwnership? w2Renewed = await coord.RenewPartitionAsync(partition, w2, completed.NewEpoch, TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(w2Renewed);
            Assert.Equal(w2.WorkerId, w2Renewed.OwnerWorkerId);
            Assert.Equal(RebalancePhase.Active, w2Renewed.Phase);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DropPgDatabaseAsync(adminConn, dbName, CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Round5_Rebalance_Targeting_Unregistered_Worker_Rejected_Without_ZeroIncarnationWrites(bool isGraceful)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string dbName = $"maguire_r5_unreg_{Guid.NewGuid():N}"[..25];
        await CreatePgDatabaseAsync(adminConn, dbName, ct);

        try
        {
            string connStr = new NpgsqlConnectionStringBuilder(adminConn) { Database = dbName }.ConnectionString;
            await using PostgresFrontierStore frontierStore = new(connStr, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);
            await using PostgresClusterCoordinator coord = new(connStr, "shard-0");

            WorkerIdentity w1 = new(new WorkerId("w1"), 1);
            WorkerId wUnreg = new("w-unregistered");
            SpiderVersionId spiderVer = new("Fault.R5Unreg", "1.0.0", "sha256:r5unreg");
            PartitionId partition = new(0);

            await coord.RegisterWorkerAsync(w1, [spiderVer], ct);
            PartitionOwnership p0 = (await coord.AcquirePartitionAsync(partition, w1, TimeSpan.FromSeconds(30), ct))!;

            RebalanceCoordinator reb = new(coord);
            string opId = $"reb-unreg-{(isGraceful ? "g" : "f")}";

            await Assert.ThrowsAsync<InvalidStateTransitionException>(async () =>
            {
                if (isGraceful)
                {
                    await reb.ExecuteGracefulTransferAsync(
                        opId,
                        partition,
                        w1.WorkerId,
                        wUnreg,
                        p0.OwnerEpoch,
                        "{\"cursor\":1}",
                        TimeSpan.FromSeconds(30),
                        ct: ct);
                }
                else
                {
                    await reb.ExecuteForcedTakeoverAsync(
                        opId,
                        partition,
                        w1.WorkerId,
                        wUnreg,
                        p0.OwnerEpoch,
                        TimeSpan.FromSeconds(30),
                        ct: ct);
                }
            });

            await using NpgsqlConnection verifyConn = new(connStr);
            await verifyConn.OpenAsync(ct);
            await using NpgsqlCommand cmd = new(
                "SELECT owner_id, owner_incarnation, owner_epoch, status FROM cluster.partition WHERE partition_id = 0;",
                verifyConn);
            await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal("w1", reader.GetString(0));
            Assert.Equal(1L, reader.GetInt64(1));
            Assert.Equal(1L, reader.GetInt64(2));
            Assert.Equal("active", reader.GetString(3));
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
