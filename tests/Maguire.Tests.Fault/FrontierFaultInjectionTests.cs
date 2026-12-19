using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Fault;

public enum FaultStoreBackend
{
    Sqlite = 0,
    PostgreSql = 1,
}

public sealed class FrontierFaultInjectionTests
{
    private static readonly SpiderVersionId TestVersion = new("Fault.Wp02", "1.0.0", "sha256:fault");

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite, true)]
    [InlineData(FaultStoreBackend.Sqlite, false)]
    [InlineData(FaultStoreBackend.PostgreSql, true)]
    [InlineData(FaultStoreBackend.PostgreSql, false)]
    public async Task ExpiredLease_BeforeRecoverySweep_Rejects_Both_Renew_And_Commit_R03(
        FaultStoreBackend backend,
        bool renew)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-r03-exp");
        SolutionId solutionId = new("sol-r03-exp");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec rootSpec = CreateOpSpec("root-1", tenantId, solutionId, spiderId);
        TaskSpec childSpec = CreateOpSpec("child-1", tenantId, solutionId, spiderId);
        IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
            ct);
        GlobalTaskId taskId = submitted[0].TaskId;

        WorkerIdentity worker1 = new(new WorkerId("worker-1"), 1);
        IReadOnlyList<LeasedTask> w1Claim = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker1, 1),
            TimeSpan.FromMilliseconds(150),
            ct);
        LeasedTask w1Lease = Assert.Single(w1Claim);

        // Wait past lease expiry WITHOUT calling RecoverExpiredLeasesAsync.
        await Task.Delay(250, ct);

        if (renew)
        {
            IReadOnlyList<LeaseRenewResult> renewRes = await fixture.FrontierStore.RenewLeasesAsync(
                worker1,
                [new LeaseRenewItem(taskId, w1Lease.AttemptEpoch)],
                TimeSpan.FromSeconds(30),
                ct);
            Assert.False(Assert.Single(renewRes).Renewed);
        }
        else
        {
            AttemptOutcome lateOutcome = new(
                AttemptOutcomeKind.Succeeded,
                new TaskEffects(
                    [new ResultEffect("schema", Encoding.UTF8.GetBytes("{\"late\":true}"), "root-1", "res-late")],
                    [new ChildTaskEffect(childSpec, DedupKeyFactory.CreateForTask(run.RunId, childSpec))],
                    [],
                    [],
                    [],
                    []));

            IReadOnlyList<CommitItemResult> commitRes = await fixture.FrontierStore.CommitBatchAsync(
                [new CommitBatchItem(taskId, w1Lease.AttemptEpoch, run.Generation, lateOutcome)],
                ct);
            Assert.False(Assert.Single(commitRes).Committed);
            Assert.Empty(await fixture.RunStore.QueryResultsAsync(run.RunId, null, ct));
            RunProgressSnapshot? progress = await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct);
            Assert.Equal(1, progress!.Admitted);
            Assert.Equal(1, progress.Leased);
        }
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task Stale_Worker_Lease_Expiry_And_Epoch_Fencing_Rejects_Late_Renew_And_Commit_R03_R06(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-r03");
        SolutionId solutionId = new("sol-r03");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec rootSpec = CreateOpSpec("root-1", tenantId, solutionId, spiderId);
        TaskSpec childSpec = CreateOpSpec("child-1", tenantId, solutionId, spiderId);
        IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
            ct);
        GlobalTaskId taskId = submitted[0].TaskId;

        // Worker 1 claims with short 150ms lease (epoch = 1) and stalls
        WorkerIdentity worker1 = new(new WorkerId("worker-1"), 1);
        IReadOnlyList<LeasedTask> w1Claim = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker1, 1),
            TimeSpan.FromMilliseconds(150),
            ct);
        LeasedTask w1Lease = Assert.Single(w1Claim);
        Assert.Equal(new AttemptEpoch(1), w1Lease.AttemptEpoch);

        // Wait past lease expiry and run recovery (R06)
        await Task.Delay(230, ct);
        int recovered = await fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 100, ct);
        Assert.Equal(1, recovered);

        TaskQueryRecord afterRecover = (await fixture.FrontierStore.QueryTaskAsync(taskId, ct))!;
        Assert.Equal(TaskState.Ready, afterRecover.State);
        Assert.Equal(new AttemptEpoch(1), afterRecover.AttemptEpoch);

        // Worker 2 claims recovered task (epoch = 2) and commits result + child task
        WorkerIdentity worker2 = new(new WorkerId("worker-2"), 1);
        IReadOnlyList<LeasedTask> w2Claim = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker2, 1),
            TimeSpan.FromSeconds(30),
            ct);
        LeasedTask w2Lease = Assert.Single(w2Claim);
        Assert.Equal(new AttemptEpoch(2), w2Lease.AttemptEpoch);

        AttemptOutcome w2Outcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                [new ResultEffect("schema", Encoding.UTF8.GetBytes("{\"winner\":\"w2\"}"), "root-1", "res-root-1")],
                [new ChildTaskEffect(childSpec, DedupKeyFactory.CreateForTask(run.RunId, childSpec))],
                [],
                [],
                [],
                []));

        IReadOnlyList<CommitItemResult> w2Commit = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(w2Lease.TaskId, w2Lease.AttemptEpoch, run.Generation, w2Outcome)],
            ct);
        Assert.True(Assert.Single(w2Commit).Committed);

        // Stale Worker 1 wakes up with epoch=1: BOTH RenewLeasesAsync and CommitBatchAsync MUST be rejected (R03)
        IReadOnlyList<LeaseRenewResult> lateRenew = await fixture.FrontierStore.RenewLeasesAsync(
            worker1,
            [new LeaseRenewItem(w1Lease.TaskId, w1Lease.AttemptEpoch)],
            TimeSpan.FromSeconds(30),
            ct);
        Assert.False(Assert.Single(lateRenew).Renewed);

        AttemptOutcome staleW1Outcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                [new ResultEffect("schema", Encoding.UTF8.GetBytes("{\"winner\":\"stale-w1\"}"), "root-1", "res-stale-w1")],
                [new ChildTaskEffect(CreateOpSpec("stale-child", tenantId, solutionId, spiderId))],
                [],
                [],
                [],
                []));

        IReadOnlyList<CommitItemResult> lateCommit = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(w1Lease.TaskId, w1Lease.AttemptEpoch, run.Generation, staleW1Outcome)],
            ct);
        Assert.False(Assert.Single(lateCommit).Committed);

        // Verify strictly 1 committed result, 1 child task, and 2 historical attempt records
        IReadOnlyList<CommittedResultRecord> results = await fixture.RunStore.QueryResultsAsync(run.RunId, null, ct);
        Assert.Single(results);
        Assert.Contains("\"w2\"", Encoding.UTF8.GetString(results[0].PayloadUtf8Json.Span), StringComparison.Ordinal);

        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(2, progress.Admitted); // root-1 + child-1 (no stale-child)
        Assert.Equal(1, progress.Succeeded);
        Assert.Equal(1, progress.Ready);

        IReadOnlyList<TaskAttemptRecord> attempts = await fixture.RunStore.QueryAttemptsAsync(taskId, ct);
        Assert.Equal(2, attempts.Count);
        Assert.Equal(AttemptOutcomeKind.LeaseLost, attempts[0].Outcome);
        Assert.Equal(AttemptOutcomeKind.Succeeded, attempts[1].Outcome);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task MidTransaction_Crash_Rolls_Back_Atomically_And_Recovers_Cleanly_R04(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-r04");
        SolutionId solutionId = new("sol-r04");
        SpiderId spiderId = new("fault-r04");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec rootSpec = CreateOpSpec("r04-root", tenantId, solutionId, spiderId);
        TaskSpec childSpec = CreateOpSpec("r04-child", tenantId, solutionId, spiderId);
        IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
            ct);
        GlobalTaskId rootId = submitted[0].TaskId;

        WorkerIdentity worker1 = new(new WorkerId("worker-crash"), 1);
        LeasedTask lease1 = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker1, 1),
            TimeSpan.FromMilliseconds(150),
            ct));

        AttemptOutcome outcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                [new ResultEffect("schema", Encoding.UTF8.GetBytes("{\"ok\":true}"), "r04-root", "r04-res-1")],
                [new ChildTaskEffect(childSpec, DedupKeyFactory.CreateForTask(run.RunId, childSpec))],
                [],
                [],
                [new DomainEventEffect(new EventId(40001), "r04.completed", Encoding.UTF8.GetBytes("{\"id\":1}"), DateTimeOffset.UtcNow)],
                [new CheckpointEffect("cursor-a", Encoding.UTF8.GetBytes("{\"seq\":7}"), 7)]));

        // Inject mid-transaction failure right before COMMIT after result/child/checkpoint/outbox SQL inserts
        fixture.SetBeforeCommitHook(_ => throw new IOException("Simulated power loss before commit"));

        await Assert.ThrowsAsync<IOException>(async () =>
        {
            await fixture.FrontierStore.CommitBatchAsync(
                [new CommitBatchItem(lease1.TaskId, lease1.AttemptEpoch, run.Generation, outcome)],
                ct);
        });

        // Verify 100% atomic rollback across ALL tables
        (long resultRows, long taskRows, long checkpointRows, long outboxRows) =
            await fixture.ReadRawCountsAsync(run.RunId, ct);
        Assert.Equal(0, resultRows);
        Assert.Equal(1, taskRows); // only original root task, 0 children
        Assert.Equal(0, checkpointRows);
        Assert.Equal(0, outboxRows);

        TaskQueryRecord afterAbort = (await fixture.FrontierStore.QueryTaskAsync(rootId, ct))!;
        Assert.Equal(TaskState.Leased, afterAbort.State);

        // Remove fault, wait for lease expiry, recover, re-claim with Worker 2, and commit cleanly
        fixture.SetBeforeCommitHook(null);
        await Task.Delay(220, ct);
        int recovered = await fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 100, ct);
        Assert.Equal(1, recovered);

        WorkerIdentity worker2 = new(new WorkerId("worker-recover"), 2);
        LeasedTask lease2 = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker2, 1),
            TimeSpan.FromSeconds(30),
            ct));
        Assert.Equal(new AttemptEpoch(2), lease2.AttemptEpoch);

        IReadOnlyList<CommitItemResult> commit2 = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(lease2.TaskId, lease2.AttemptEpoch, run.Generation, outcome)],
            ct);
        Assert.True(Assert.Single(commit2).Committed);

        (long resAfter, long taskAfter, long cpAfter, long outAfter) =
            await fixture.ReadRawCountsAsync(run.RunId, ct);
        Assert.Equal(1, resAfter);
        Assert.Equal(2, taskAfter); // root + 1 child
        Assert.Equal(1, cpAfter);
        Assert.Equal(1, outAfter);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task Store_Reopen_Preserves_All_Admitted_Tasks_Progress_And_Results_R01(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-r01");
        SolutionId solutionId = new("sol-r01");
        SpiderId spiderId = new("fault-r01");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        List<TaskSubmissionItem> items = [];
        for (int i = 0; i < 25; i++)
        {
            TaskSpec spec = CreateOpSpec($"r01-{i:D2}", tenantId, solutionId, spiderId);
            items.Add(new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec)));
        }

        await fixture.FrontierStore.SubmitAsync(run.RunId, items, ct);

        WorkerIdentity worker = new(new WorkerId("worker-r01"), 1);
        IReadOnlyList<LeasedTask> claimed = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 10),
            TimeSpan.FromSeconds(30),
            ct);
        Assert.Equal(10, claimed.Count);

        CommitBatchItem[] commits = claimed.Select(t => new CommitBatchItem(
            t.TaskId,
            t.AttemptEpoch,
            run.Generation,
            new AttemptOutcome(
                AttemptOutcomeKind.Succeeded,
                new TaskEffects(
                    [new ResultEffect("schema", Encoding.UTF8.GetBytes($"{{\"task\":{t.TaskId.Value}}}"), t.Spec.BusinessKey)],
                    [],
                    [],
                    [],
                    [],
                    [])))).ToArray();

        IReadOnlyList<CommitItemResult> commitResults = await fixture.FrontierStore.CommitBatchAsync(commits, ct);
        Assert.All(commitResults, static r => Assert.True(r.Committed));

        // Close/dispose store & pools completely, then reopen fresh instance against the same WAL/PG database!
        await fixture.ReopenAsync(ct);

        RunRecord persistedRun = (await fixture.RunStore.GetRunAsync(run.RunId, ct))!;
        Assert.Equal(25, persistedRun.DiscoveredCount);
        Assert.Equal(0, persistedRun.DuplicateCount);

        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(25, progress.Admitted);
        Assert.Equal(10, progress.Succeeded);
        Assert.Equal(15, progress.Ready);

        IReadOnlyList<CommittedResultRecord> results = await fixture.RunStore.QueryResultsAsync(run.RunId, null, ct);
        Assert.Equal(10, results.Count);

        IReadOnlyList<LeasedTask> remainingClaims = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-reopen"), 2), 20),
            TimeSpan.FromSeconds(30),
            ct);
        Assert.Equal(15, remainingClaims.Count);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task RecoverExpiredLeasesAsync_Respects_MaxAttempts_And_Transitions_NonRetryable_To_Dead_Q06(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-q06-s0");
        SolutionId solutionId = new("sol-q06-s0");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec nonRetrySpec = new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "fault.op",
            "FaultInput",
            Encoding.UTF8.GetBytes("{\"k\":\"non-retry\"}"),
            null,
            null,
            retryPolicy: RetryPolicy.None,
            businessKey: "non-retry",
            tenantId: tenantId,
            solutionId: solutionId,
            sourceId: "offline",
            authorizationScope: "scope-fault");

        TaskSpec twoAttemptsSpec = new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "fault.op",
            "FaultInput",
            Encoding.UTF8.GetBytes("{\"k\":\"two-attempts\"}"),
            null,
            null,
            retryPolicy: new RetryPolicy(2, TimeSpan.Zero, TimeSpan.Zero, 1.0),
            businessKey: "two-attempts",
            tenantId: tenantId,
            solutionId: solutionId,
            sourceId: "offline",
            authorizationScope: "scope-fault");

        IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [
                new TaskSubmissionItem(nonRetrySpec, DedupKeyFactory.CreateForTask(run.RunId, nonRetrySpec)),
                new TaskSubmissionItem(twoAttemptsSpec, DedupKeyFactory.CreateForTask(run.RunId, twoAttemptsSpec)),
            ],
            ct);

        WorkerIdentity worker = new(new WorkerId("worker-expire"), 1);
        IReadOnlyList<LeasedTask> firstClaims = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 10),
            TimeSpan.FromMilliseconds(120),
            ct);
        Assert.Equal(2, firstClaims.Count);

        await Task.Delay(220, ct);
        int recovered1 = await fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 100, ct);
        Assert.Equal(2, recovered1);

        TaskQueryRecord nonRetryAfter1 = (await fixture.FrontierStore.QueryTaskAsync(submitted[0].TaskId, ct))!;
        TaskQueryRecord twoAfter1 = (await fixture.FrontierStore.QueryTaskAsync(submitted[1].TaskId, ct))!;
        Assert.Equal(TaskState.Dead, nonRetryAfter1.State);
        Assert.Equal(TaskState.Ready, twoAfter1.State);

        IReadOnlyList<LeasedTask> secondClaims = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 10),
            TimeSpan.FromMilliseconds(120),
            ct);
        LeasedTask secondTwoClaim = Assert.Single(secondClaims);
        Assert.Equal(submitted[1].TaskId, secondTwoClaim.TaskId);

        await Task.Delay(220, ct);
        int recovered2 = await fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 100, ct);
        Assert.Equal(1, recovered2);

        TaskQueryRecord twoAfter2 = (await fixture.FrontierStore.QueryTaskAsync(submitted[1].TaskId, ct))!;
        Assert.Equal(TaskState.Dead, twoAfter2.State);
        Assert.Empty(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 10),
            TimeSpan.FromSeconds(10),
            ct));
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task SealInputAsync_Blocks_External_Seed_Append_While_Preserving_Internal_Child_Tasks_Q06(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-q06-s1");
        SolutionId solutionId = new("sol-q06-s1");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec rootSpec = CreateOpSpec("seed-initial", tenantId, solutionId, spiderId);
        IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
            ct);
        Assert.Single(submitted);

        await fixture.RunStore.SealInputAsync(run.RunId, ct);

        TaskSpec extraSeed = CreateOpSpec("seed-after-seal", tenantId, solutionId, spiderId);
        await Assert.ThrowsAnyAsync<InvalidOperationException>(() =>
            fixture.FrontierStore.SubmitAsync(
                run.RunId,
                [new TaskSubmissionItem(extraSeed, DedupKeyFactory.CreateForTask(run.RunId, extraSeed))],
                ct).AsTask());

        LeasedTask leasedRoot = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-seal"), 1), 1),
            TimeSpan.FromSeconds(10),
            ct));

        TaskSpec childSpec = CreateOpSpec("internal-child-after-seal", tenantId, solutionId, spiderId);
        IReadOnlyList<CommitItemResult> commit = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(
                leasedRoot.TaskId,
                leasedRoot.AttemptEpoch,
                run.Generation,
                new AttemptOutcome(
                    AttemptOutcomeKind.Succeeded,
                    new TaskEffects(
                        [],
                        [new ChildTaskEffect(childSpec, DedupKeyFactory.CreateForTask(run.RunId, childSpec))],
                        [],
                        [],
                        [],
                        [])))],
            ct);
        Assert.True(Assert.Single(commit).Committed);

        LeasedTask leasedChild = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-seal"), 1), 1),
            TimeSpan.FromSeconds(10),
            ct));
        Assert.Equal("internal-child-after-seal", leasedChild.Spec.BusinessKey);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task ReleaseOrFailAsync_After_Lease_Expiry_Returns_False_Even_For_LeaseLost_Q03(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-q03-s3");
        SolutionId solutionId = new("sol-q03-s3");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec spec = CreateOpSpec("lease-lost-expired", tenantId, solutionId, spiderId);
        await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))],
            ct);

        LeasedTask lease = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-1"), 1), 1),
            TimeSpan.FromMilliseconds(120),
            ct));

        await Task.Delay(220, ct);

        bool released = await fixture.FrontierStore.ReleaseOrFailAsync(
            lease.TaskId,
            lease.AttemptEpoch,
            new AttemptOutcome(AttemptOutcomeKind.LeaseLost, TaskEffects.Empty, "LATE_LEASE_LOST", "worker detected stall late"),
            ct);
        Assert.False(released);

        TaskQueryRecord stillLeased = (await fixture.FrontierStore.QueryTaskAsync(lease.TaskId, ct))!;
        Assert.Equal(TaskState.Leased, stillLeased.State);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task RecoverExpiredLeasesAsync_Clamps_Synthetic_Future_Cutoff_To_Authoritative_Clock_Q03(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-q03-s4");
        SolutionId solutionId = new("sol-q03-s4");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec spec = CreateOpSpec("live-30s-lease", tenantId, solutionId, spiderId);
        await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))],
            ct);

        LeasedTask lease = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-live"), 1), 1),
            TimeSpan.FromSeconds(30),
            ct));

        int recovered = await fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow.AddSeconds(60), 100, ct);
        Assert.Equal(0, recovered);

        TaskQueryRecord stillLive = (await fixture.FrontierStore.QueryTaskAsync(lease.TaskId, ct))!;
        Assert.Equal(TaskState.Leased, stillLive.State);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task ReleaseOrFailAsync_Rejects_Succeeded_Outcome_With_ArgumentException_Q03(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-q03-s5");
        SolutionId solutionId = new("sol-q03-s5");
        SpiderId spiderId = new("fault-spider");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec spec = CreateOpSpec("no-bypass-succeeded", tenantId, solutionId, spiderId);
        await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))],
            ct);

        LeasedTask lease = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-bypass"), 1), 1),
            TimeSpan.FromSeconds(30),
            ct));

        await Assert.ThrowsAsync<ArgumentException>(() =>
            fixture.FrontierStore.ReleaseOrFailAsync(
                lease.TaskId,
                lease.AttemptEpoch,
                new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty),
                ct).AsTask());

        TaskQueryRecord unchanged = (await fixture.FrontierStore.QueryTaskAsync(lease.TaskId, ct))!;
        Assert.Equal(TaskState.Leased, unchanged.State);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task ClaimAsync_Interleaves_Tenants_Without_Starving_Lower_Priority_Tenant_Q03(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        SolutionId solutionId = new("sol-q03-fair");
        SpiderId spiderId = new("fault-spider");
        TenantId tenantHigh = new("tenant-high");
        TenantId tenantLow = new("tenant-low");

        RunRecord highRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantHigh, solutionId, spiderId, TestVersion),
            ct);
        RunRecord lowRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantLow, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec MakePrioritySpec(string key, TenantId t, int priority) => new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "fault.op",
            "FaultInput",
            Encoding.UTF8.GetBytes($"{{\"key\":\"{key}\"}}"),
            null,
            null,
            priority: priority,
            businessKey: key,
            tenantId: t,
            solutionId: solutionId,
            sourceId: "offline",
            authorizationScope: "scope-fault");

        await fixture.FrontierStore.SubmitAsync(
            highRun.RunId,
            Enumerable.Range(0, 5)
                .Select(i =>
                {
                    TaskSpec s = MakePrioritySpec($"high-{i}", tenantHigh, 1000);
                    return new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(highRun.RunId, s));
                })
                .ToArray(),
            ct);

        await fixture.FrontierStore.SubmitAsync(
            lowRun.RunId,
            [new TaskSubmissionItem(
                MakePrioritySpec("low-0", tenantLow, 1),
                DedupKeyFactory.CreateForTask(lowRun.RunId, MakePrioritySpec("low-0", tenantLow, 1)))],
            ct);

        IReadOnlyList<LeasedTask> claimed = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("worker-fair"), 1), 2),
            TimeSpan.FromSeconds(15),
            ct);

        Assert.Equal(2, claimed.Count);
        Assert.Contains(claimed, c => c.RunId == highRun.RunId);
        Assert.Contains(claimed, c => c.RunId == lowRun.RunId);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite, true)]
    [InlineData(FaultStoreBackend.Sqlite, false)]
    [InlineData(FaultStoreBackend.PostgreSql, true)]
    [InlineData(FaultStoreBackend.PostgreSql, false)]
    public async Task LeaseLost_With_RetryPolicy_None_Transitions_To_Dead_Across_ReleaseOrFail_And_CommitBatch_P0_2(
        FaultStoreBackend backend,
        bool useCommitBatch)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-noretry-ll");
        SolutionId solutionId = new("sol-noretry-ll");
        SpiderId spiderId = new("sp-noretry-ll");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec nonRetryableSpec = new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "op.nonretry",
            "void",
            Encoding.UTF8.GetBytes("{\"id\":1}"),
            null,
            null,
            "bk-noretry-ll",
            tenantId,
            solutionId,
            "src",
            "public",
            retryPolicy: RetryPolicy.None);

        IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(nonRetryableSpec, DedupKeyFactory.CreateForTask(run.RunId, nonRetryableSpec))],
            ct);
        await fixture.RunStore.SealInputAsync(run.RunId, ct);

        WorkerIdentity worker1 = new(new WorkerId("w1"), 1);
        LeasedTask leased = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker1, 1),
            TimeSpan.FromSeconds(15),
            ct));
        Assert.Equal(new AttemptEpoch(1), leased.AttemptEpoch);

        AttemptOutcome leaseLost = new(AttemptOutcomeKind.LeaseLost, TaskEffects.Empty, "LeaseLost", "simulated lease loss");
        if (useCommitBatch)
        {
            IReadOnlyList<CommitItemResult> commitRes = await fixture.FrontierStore.CommitBatchAsync(
                [new CommitBatchItem(leased.TaskId, leased.AttemptEpoch, run.Generation, leaseLost)],
                ct);
            Assert.True(Assert.Single(commitRes).Committed);
        }
        else
        {
            Assert.True(await fixture.FrontierStore.ReleaseOrFailAsync(leased.TaskId, leased.AttemptEpoch, leaseLost, ct));
        }

        TaskQueryRecord? finalTask = await fixture.FrontierStore.QueryTaskAsync(submitted[0].TaskId, ct);
        Assert.NotNull(finalTask);
        Assert.Equal(TaskState.Dead, finalTask.State);

        // Second claim MUST return 0 tasks (never automatically produce attempt 2)!
        Assert.Empty(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w2"), 1), 10),
            TimeSpan.FromSeconds(15),
            ct));
        Assert.Single(await fixture.RunStore.QueryAttemptsAsync(submitted[0].TaskId, ct));
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task Initially_Sealed_Empty_Run_Rejects_External_SubmitAsync_P0_2(FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-sealed-empty");
        SolutionId solutionId = new("sol-sealed-empty");
        SpiderId spiderId = new("sp-sealed-empty");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion, IsInputSealed: true, InitialState: RunState.Running),
            ct);
        Assert.True(run.IsInputSealed);

        TaskSpec seedSpec = CreateOpSpec("seed-forbidden", tenantId, solutionId, spiderId);
        await Assert.ThrowsAsync<InvalidStateTransitionException>(async () =>
            await fixture.FrontierStore.SubmitAsync(
                run.RunId,
                [new TaskSubmissionItem(seedSpec, DedupKeyFactory.CreateForTask(run.RunId, seedSpec))],
                ct));
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task ClaimAsync_SingleSlot_CrossBatch_Tenant_Fairness_Prevents_HighPriority_Starvation_P0_2(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FaultFixture fixture = await FaultFixture.CreateAsync(backend, ct);

        SolutionId solutionId = new("sol-fair");
        SpiderId spiderId = new("sp-fair");
        TenantId tenantA = new("tenant-a");
        TenantId tenantB = new("tenant-b");

        RunRecord runA = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantA, solutionId, spiderId, TestVersion, IsInputSealed: false, InitialState: RunState.Running),
            ct);
        RunRecord runB = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantB, solutionId, spiderId, TestVersion, IsInputSealed: false, InitialState: RunState.Running),
            ct);

        TaskSubmissionItem[] itemsA = Enumerable.Range(0, 5)
            .Select(i =>
            {
                TaskSpec s = new(
                    TaskKind.Operation, spiderId, TestVersion, "op", "void",
                    Encoding.UTF8.GetBytes($"{{\"i\":{i}}}"), null, null, $"a-{i}", tenantA, solutionId, "src", "pub",
                    priority: 100);
                return new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(runA.RunId, s));
            })
            .ToArray();
        await fixture.FrontierStore.SubmitAsync(runA.RunId, itemsA, ct);
        await fixture.RunStore.SealInputAsync(runA.RunId, ct);

        TaskSpec specB = new(
            TaskKind.Operation, spiderId, TestVersion, "op", "void",
            Encoding.UTF8.GetBytes("{\"i\":0}"), null, null, "b-0", tenantB, solutionId, "src", "pub",
            priority: 0);
        await fixture.FrontierStore.SubmitAsync(
            runB.RunId,
            [new TaskSubmissionItem(specB, DedupKeyFactory.CreateForTask(runB.RunId, specB))],
            ct);
        await fixture.RunStore.SealInputAsync(runB.RunId, ct);

        WorkerIdentity worker = new(new WorkerId("w-fair"), 1);
        Dictionary<string, int> claimedByTenant = new(StringComparer.Ordinal)
        {
            [tenantA.Value] = 0,
            [tenantB.Value] = 0,
        };

        for (int step = 0; step < 5; step++)
        {
            IReadOnlyList<LeasedTask> batch = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker, 1),
                TimeSpan.FromSeconds(15),
                ct);
            LeasedTask leased = Assert.Single(batch);
            claimedByTenant[leased.Spec.TenantId.Value]++;
        }

        Assert.Equal(4, claimedByTenant[tenantA.Value]);
        Assert.Equal(1, claimedByTenant[tenantB.Value]);
    }

    private static TaskSpec CreateOpSpec(string key, TenantId tenantId, SolutionId solutionId, SpiderId spiderId) =>
        new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "fault.op",
            "FaultInput",
            Encoding.UTF8.GetBytes($"{{\"key\":\"{key}\"}}"),
            null,
            null,
            key,
            tenantId,
            solutionId,
            "offline",
            "scope-fault");

    private sealed class FaultFixture : IAsyncDisposable
    {
        private readonly FaultStoreBackend _backend;
        private readonly string _connectionString;
        private readonly string? _sqliteTempDir;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDbName;
        private SqliteFrontierStore? _sqliteStore;
        private PostgresFrontierStore? _postgresStore;
        private SqliteFrontierStoreOptions? _sqliteOptions;
        private PostgresFrontierStoreOptions? _postgresOptions;

        private FaultFixture(
            FaultStoreBackend backend,
            string connectionString,
            string? sqliteTempDir,
            string? pgAdminConn,
            string? pgDbName)
        {
            _backend = backend;
            _connectionString = connectionString;
            _sqliteTempDir = sqliteTempDir;
            _pgAdminConn = pgAdminConn;
            _pgDbName = pgDbName;
        }

        public IFrontierStore FrontierStore => _backend == FaultStoreBackend.Sqlite ? _sqliteStore! : _postgresStore!;
        public IRunStore RunStore => _backend == FaultStoreBackend.Sqlite ? _sqliteStore! : _postgresStore!;

        public static async ValueTask<FaultFixture> CreateAsync(FaultStoreBackend backend, CancellationToken ct)
        {
            if (backend == FaultStoreBackend.Sqlite)
            {
                string dir = Path.Combine(Path.GetTempPath(), $"maguire_fault_sq_{Guid.NewGuid():N}"[..29]);
                Directory.CreateDirectory(dir);
                string connStr = $"Data Source={Path.Combine(dir, "frontier.db")};Mode=ReadWriteCreate;Cache=Shared";
                FaultFixture fixture = new(backend, connStr, dir, null, null);
                await fixture.OpenAsync(ct).ConfigureAwait(false);
                return fixture;
            }
            else
            {
                string adminConn = await TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
                string dbName = $"maguire_fault_{Guid.NewGuid():N}"[..26];

                await using (NpgsqlConnection admin = new(adminConn))
                {
                    await admin.OpenAsync(ct).ConfigureAwait(false);
                    await using NpgsqlCommand cmd = new($"""CREATE DATABASE "{dbName}";""", admin);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                NpgsqlConnectionStringBuilder csb = new(adminConn) { Database = dbName };
                FaultFixture fixture = new(backend, csb.ConnectionString, null, adminConn, dbName);
                await fixture.OpenAsync(ct).ConfigureAwait(false);
                return fixture;
            }
        }

        public async ValueTask ReopenAsync(CancellationToken ct)
        {
            if (_sqliteStore is not null)
            {
                await _sqliteStore.DisposeAsync().ConfigureAwait(false);
                _sqliteStore = null;
            }

            if (_postgresStore is not null)
            {
                await _postgresStore.DisposeAsync().ConfigureAwait(false);
                _postgresStore = null;
            }

            await OpenAsync(ct).ConfigureAwait(false);
        }

        public void SetBeforeCommitHook(Func<string, ValueTask>? hook)
        {
            if (_backend == FaultStoreBackend.Sqlite && _sqliteOptions is not null)
            {
                _sqliteOptions.BeforeCommitHook = hook;
            }
            else if (_backend == FaultStoreBackend.PostgreSql && _postgresOptions is not null)
            {
                _postgresOptions.BeforeCommitHook = hook;
            }
        }

        public async ValueTask<(long Results, long Tasks, long Checkpoints, long Outbox)> ReadRawCountsAsync(
            RunId runId,
            CancellationToken ct)
        {
            if (_backend == FaultStoreBackend.Sqlite)
            {
                await using SqliteConnection conn = new(_connectionString);
                await conn.OpenAsync(ct).ConfigureAwait(false);
                return (
                    await ScalarCountSqliteAsync(conn, "SELECT COUNT(*) FROM runtime_result WHERE run_id = @r", runId.Value, ct),
                    await ScalarCountSqliteAsync(conn, "SELECT COUNT(*) FROM runtime_task WHERE run_id = @r", runId.Value, ct),
                    await ScalarCountSqliteAsync(conn, "SELECT COUNT(*) FROM runtime_checkpoint WHERE run_id = @r", runId.Value, ct),
                    await ScalarCountSqliteAsync(conn, "SELECT COUNT(*) FROM events_outbox WHERE run_id = @r", runId.Value, ct));
            }
            else
            {
                await using NpgsqlConnection conn = new(_connectionString);
                await conn.OpenAsync(ct).ConfigureAwait(false);
                return (
                    await ScalarCountPgAsync(conn, "SELECT COUNT(*) FROM runtime.result WHERE run_id = @r", runId.Value, ct),
                    await ScalarCountPgAsync(conn, "SELECT COUNT(*) FROM runtime.task WHERE run_id = @r", runId.Value, ct),
                    await ScalarCountPgAsync(conn, "SELECT COUNT(*) FROM runtime.checkpoint WHERE run_id = @r", runId.Value, ct),
                    await ScalarCountPgAsync(conn, "SELECT COUNT(*) FROM events.outbox WHERE run_id = @r", runId.Value, ct));
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_sqliteStore is not null)
            {
                await _sqliteStore.DisposeAsync().ConfigureAwait(false);
                _sqliteStore = null;
            }

            if (_postgresStore is not null)
            {
                await _postgresStore.DisposeAsync().ConfigureAwait(false);
                _postgresStore = null;
            }

            if (_sqliteTempDir is not null && Directory.Exists(_sqliteTempDir))
            {
                using (SqliteConnection poolConn = new(_connectionString))
                {
                    SqliteConnection.ClearPool(poolConn);
                }

                SqliteConnection.ClearAllPools();
                try
                {
                    Directory.Delete(_sqliteTempDir, recursive: true);
                }
                catch
                {
                }
            }

            if (_pgAdminConn is not null && _pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await using NpgsqlConnection admin = new(_pgAdminConn);
                await admin.OpenAsync().ConfigureAwait(false);
                await using NpgsqlCommand drop = new($"""DROP DATABASE IF EXISTS "{_pgDbName}" WITH (FORCE);""", admin);
                await drop.ExecuteNonQueryAsync().ConfigureAwait(false);
            }
        }

        private async ValueTask OpenAsync(CancellationToken ct)
        {
            if (_backend == FaultStoreBackend.Sqlite)
            {
                _sqliteOptions = new SqliteFrontierStoreOptions();
                _sqliteStore = new SqliteFrontierStore(_connectionString, _sqliteOptions);
                await _sqliteStore.InitializeAsync(ct).ConfigureAwait(false);
            }
            else
            {
                _postgresOptions = new PostgresFrontierStoreOptions();
                _postgresStore = new PostgresFrontierStore(_connectionString, _postgresOptions);
                await _postgresStore.InitializeAsync(ct).ConfigureAwait(false);
            }
        }

        private static async ValueTask<long> ScalarCountSqliteAsync(SqliteConnection conn, string sql, long runId, CancellationToken ct)
        {
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.AddWithValue("@r", runId);
            return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false));
        }

        private static async ValueTask<long> ScalarCountPgAsync(NpgsqlConnection conn, string sql, long runId, CancellationToken ct)
        {
            await using NpgsqlCommand cmd = new(sql, conn);
            cmd.Parameters.AddWithValue("@r", runId);
            return (long)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
        }
    }
}
