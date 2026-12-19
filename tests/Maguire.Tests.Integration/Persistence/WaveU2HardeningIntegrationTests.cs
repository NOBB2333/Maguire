using System.Collections.Concurrent;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Scheduling;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Persistence;

public sealed class WaveU2HardeningIntegrationTests
{
    private static readonly SpiderVersionId TestVersion = new("pkg.u2", "1.0.0", "sha256:waveu2");

    public static TheoryData<StoreBackend> Backends => new()
    {
        StoreBackend.Sqlite,
        StoreBackend.PostgreSql,
    };

    private static TaskSpec CreateOpSpec(
        string businessKey,
        TenantId tenant,
        SolutionId solution,
        SpiderId spider,
        GlobalTaskId? parentTaskId = null,
        DedupPolicy? dedupPolicy = null) =>
        new(
            kind: TaskKind.Operation,
            spiderId: spider,
            spiderVersion: TestVersion,
            targetName: "op.fetch",
            schemaId: "schema.op",
            inputUtf8Json: Encoding.UTF8.GetBytes($"{{\"bk\":\"{businessKey}\"}}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: businessKey,
            tenantId: tenant,
            solutionId: solution,
            sourceId: "src-u2",
            authorizationScope: "auth-u2",
            dedupPolicy: dedupPolicy ?? DedupPolicy.Default,
            retryPolicy: RetryPolicy.Default,
            parentTaskId: parentTaskId);

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task DedupParity_SubmitAsync_And_ChildFanOut_CommitBatchAsync_Produce_ZeroDuplicates_And_PreserveCollisionChain(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        TenantId tenant = new("t-dedup-parity");
        SolutionId sol = new("sol-dedup-parity");
        SpiderId spider = new("sp-dedup-parity");
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);

        // 1. Submit parent and pre-existing target task via SubmitAsync using DedupKeyFactory.CreateForTask.
        TaskSpec parentSpec = CreateOpSpec("parent-1", tenant, sol, spider);
        TaskSpec targetSpec = CreateOpSpec("shared-target-1", tenant, sol, spider);

        IReadOnlyList<TaskSubmissionReceipt> initialReceipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [
                new TaskSubmissionItem(parentSpec, DedupKeyFactory.CreateForTask(run.RunId, parentSpec)),
                new TaskSubmissionItem(targetSpec, DedupKeyFactory.CreateForTask(run.RunId, targetSpec)),
            ],
            ct);
        Assert.Equal(2, initialReceipts.Count);
        Assert.All(initialReceipts, static r => Assert.True(r.AcceptedAsNew));

        // 2. Claim parent-1 and spawn:
        //    (a) IDENTICAL targetSpec with ExplicitDedupKey: null and DISTINCT ParentTaskId -> MUST hit exact dedup!
        //    (b) Brand-new childOnlySpec with ExplicitDedupKey: null -> MUST be admitted!
        WorkerIdentity worker = new(new WorkerId("w-dedup"), 1);
        IReadOnlyList<LeasedTask> claimed = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 1),
            TimeSpan.FromSeconds(30),
            ct);
        LeasedTask leased = Assert.Single(claimed);

        TaskSpec duplicateChildSpec = CreateOpSpec("shared-target-1", tenant, sol, spider, parentTaskId: leased.TaskId);
        TaskSpec childOnlySpec = CreateOpSpec("child-only-1", tenant, sol, spider, parentTaskId: leased.TaskId);

        AttemptOutcome outcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                results: [],
                childTasks:
                [
                    new ChildTaskEffect(duplicateChildSpec, ExplicitDedupKey: null),
                    new ChildTaskEffect(childOnlySpec, ExplicitDedupKey: null),
                ],
                remoteAssets: [],
                inlineAssets: [],
                domainEvents: [],
                checkpoints: []));

        IReadOnlyList<CommitItemResult> commitResults = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(leased.TaskId, leased.AttemptEpoch, run.Generation, outcome)],
            ct);
        CommitItemResult commit = Assert.Single(commitResults);
        Assert.True(commit.Committed);

        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(3, progress.Admitted);
        Assert.Equal(1, progress.Duplicate);

        // 3. Reverse direction: submit IDENTICAL childOnlySpec (without ParentTaskId) via SubmitAsync using DedupKeyFactory -> MUST dedup!
        TaskSpec reverseSubmitSpec = CreateOpSpec("child-only-1", tenant, sol, spider, parentTaskId: null);
        IReadOnlyList<TaskSubmissionReceipt> reverseReceipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(reverseSubmitSpec, DedupKeyFactory.CreateForTask(run.RunId, reverseSubmitSpec))],
            ct);
        TaskSubmissionReceipt reverseReceipt = Assert.Single(reverseReceipts);
        Assert.False(reverseReceipt.AcceptedAsNew);
        Assert.NotNull(reverseReceipt.ExistingTaskId);

        // 4. Preserve 128-bit collision-chain exact dedup (two distinct canonical keys with identical 128-bit fingerprint).
        UInt128 collidingFp = new(0x1122334455667788UL, 0x99AABBCCDDEEFF00UL);
        DedupScope runScope = new(tenant, DedupScopeKind.Run, run.RunId.Value.ToString(), "src-u2", "auth-u2", "op.fetch");
        DedupKey colA = new(runScope, Encoding.UTF8.GetBytes("collision-canonical-A"), collidingFp);
        DedupKey colB = new(runScope, Encoding.UTF8.GetBytes("collision-canonical-B"), collidingFp);

        TaskSpec colSpecA = CreateOpSpec("col-A", tenant, sol, spider);
        TaskSpec colSpecB = CreateOpSpec("col-B", tenant, sol, spider);
        IReadOnlyList<TaskSubmissionReceipt> colReceipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [
                new TaskSubmissionItem(colSpecA, colA),
                new TaskSubmissionItem(colSpecB, colB),
                new TaskSubmissionItem(colSpecA, colA),
                new TaskSubmissionItem(colSpecB, colB),
            ],
            ct);
        Assert.True(colReceipts[0].AcceptedAsNew);
        Assert.True(colReceipts[1].AcceptedAsNew);
        Assert.False(colReceipts[2].AcceptedAsNew);
        Assert.Equal(colReceipts[0].TaskId, colReceipts[2].ExistingTaskId);
        Assert.False(colReceipts[3].AcceptedAsNew);
        Assert.Equal(colReceipts[1].TaskId, colReceipts[3].ExistingTaskId);
    }

    [Fact]
    public async Task Postgres_MultiScope_AdvisoryLock_ConcurrentStorm_ZeroDeadlocks_And_ExactDedup()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);

        TenantId tenant = new("t-storm");
        SolutionId sol = new("sol-storm");
        SpiderId spider = new("sp-storm");
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);

        // Build 24 overlapping keys spanning multiple scopes (Run, Spider, CrossRun).
        List<TaskSubmissionItem> canonicalItems = [];
        for (int i = 0; i < 24; i++)
        {
            DedupPolicy policy = (i % 3) switch
            {
                0 => new DedupPolicy(DedupScopeKind.Run, Enabled: true),
                1 => new DedupPolicy(DedupScopeKind.Spider, Enabled: true),
                _ => new DedupPolicy(DedupScopeKind.CrossRun, Enabled: true, CustomScopeId: "shared-cross-run"),
            };
            TaskSpec spec = CreateOpSpec($"storm-key-{i}", tenant, sol, spider, dedupPolicy: policy);
            canonicalItems.Add(new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec)));
        }

        // Launch 16 concurrent writers submitting overlapping batches in reversed/rotated orders!
        Task<IReadOnlyList<TaskSubmissionReceipt>>[] writers = Enumerable.Range(0, 16).Select(w => Task.Run(async () =>
        {
            List<TaskSubmissionItem> ordered = (w & 1) == 0
                ? [.. canonicalItems.Skip(w % 24), .. canonicalItems.Take(w % 24)]
                : [.. canonicalItems.AsEnumerable().Reverse()];
            return await fixture.FrontierStore.SubmitAsync(run.RunId, ordered, ct);
        }, ct)).ToArray();

        IReadOnlyList<TaskSubmissionReceipt>[] allResults = await Task.WhenAll(writers);
        int acceptedNew = allResults.SelectMany(static r => r).Count(static r => r.AcceptedAsNew);
        int duplicates = allResults.SelectMany(static r => r).Count(static r => !r.AcceptedAsNew);

        Assert.Equal(24, acceptedNew);
        Assert.Equal(16 * 24 - 24, duplicates);

        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(24, progress.Admitted);
        Assert.Equal(16 * 24 - 24, progress.Duplicate);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task CommitIdempotencyKey_Replay_ReturnsIdempotentSuccess_WithoutDuplicateEffects(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        TenantId tenant = new("t-idem");
        SolutionId sol = new("sol-idem");
        SpiderId spider = new("sp-idem");
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);

        TaskSpec rootSpec = CreateOpSpec("idem-root", tenant, sol, spider);
        await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
            ct);

        WorkerIdentity worker = new(new WorkerId("w-idem"), 1);
        LeasedTask leased = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 1),
            TimeSpan.FromSeconds(30),
            ct));

        TaskSpec childSpec = CreateOpSpec("idem-child", tenant, sol, spider, parentTaskId: leased.TaskId);
        AttemptOutcome outcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                results: [new ResultEffect("schema.item", Encoding.UTF8.GetBytes("{\"v\":1}"), "idem-root", "rk-1")],
                childTasks: [new ChildTaskEffect(childSpec, ExplicitDedupKey: null)],
                remoteAssets: [],
                inlineAssets: [],
                domainEvents: [],
                checkpoints: [new CheckpointEffect("cp-1", Encoding.UTF8.GetBytes("{\"page\":1}"), 1)]));

        // 1. Initial commit with IdempotencyKey = "idem-commit-key-1" succeeds.
        CommitBatchItem commitItem = new(leased.TaskId, leased.AttemptEpoch, run.Generation, outcome, IdempotencyKey: "idem-commit-key-1");
        CommitItemResult first = Assert.Single(await fixture.FrontierStore.CommitBatchAsync([commitItem], ct));
        Assert.True(first.Committed);

        // 2. Network-drop retry with SAME IdempotencyKey returns idempotent success with ZERO duplicate results/children!
        CommitItemResult replay = Assert.Single(await fixture.FrontierStore.CommitBatchAsync([commitItem], ct));
        Assert.True(replay.Committed);

        // 3. Retry with DIFFERENT IdempotencyKey or null is rejected!
        CommitItemResult wrongKey = Assert.Single(await fixture.FrontierStore.CommitBatchAsync(
            [commitItem with { IdempotencyKey = "idem-commit-key-DIFFERENT" }],
            ct));
        Assert.False(wrongKey.Committed);

        CommitItemResult nullKey = Assert.Single(await fixture.FrontierStore.CommitBatchAsync(
            [commitItem with { IdempotencyKey = null }],
            ct));
        Assert.False(nullKey.Committed);

        Assert.Single(await fixture.RunStore.QueryResultsAsync(run.RunId, null, ct));
        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(2, progress.Admitted);
        Assert.Equal(1, progress.Succeeded);
        Assert.Equal(1, progress.Ready);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task CancelRunAsync_IsOActive_With_RepeatableReadProgress_And_BoundedLazySweep(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        TenantId tenant = new("t-cancel");
        SolutionId sol = new("sol-cancel");
        SpiderId spider = new("sp-cancel");
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);

        // Submit 200 tasks (also exercises PG Binary COPY for BOTH frontier.key_index and runtime.task since 200 >= 64!).
        List<TaskSubmissionItem> items = Enumerable.Range(0, 200).Select(i =>
        {
            TaskSpec spec = CreateOpSpec($"cancel-task-{i}", tenant, sol, spider);
            return new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec));
        }).ToList();

        IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(run.RunId, items, ct);
        Assert.Equal(200, receipts.Count);
        Assert.All(receipts, static r => Assert.True(r.AcceptedAsNew));

        // Claim 2 active tasks.
        WorkerIdentity worker = new(new WorkerId("w-cancel"), 1);
        IReadOnlyList<LeasedTask> active = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 2),
            TimeSpan.FromSeconds(30),
            ct);
        Assert.Equal(2, active.Count);

        // CancelRunAsync must cancel active tasks immediately and lazily fence the remaining 198 queued rows.
        RunRecord cancelled = await fixture.RunStore.CancelRunAsync(run.RunId, ct: ct);
        Assert.Equal(RunState.Cancelled, cancelled.State);

        // RepeatableRead progress reflects all 200 tasks as Cancelled immediately (0 Ready, 0 Leased).
        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(RunState.Cancelled, progress.State);
        Assert.Equal(200, progress.Admitted);
        Assert.Equal(200, progress.Cancelled);
        Assert.Equal(0, progress.Ready);
        Assert.Equal(0, progress.Leased);

        // ClaimAsync returns empty immediately after O(active) cancel.
        Assert.Empty(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 10),
            TimeSpan.FromSeconds(30),
            ct));

        // QueryTaskAsync on an unswept queued task reports TaskState.Cancelled.
        GlobalTaskId unsweptId = receipts.First(r => active.All(a => a.TaskId != r.TaskId)).TaskId;
        TaskQueryRecord? queried = await fixture.FrontierStore.QueryTaskAsync(unsweptId, ct);
        Assert.NotNull(queried);
        Assert.Equal(TaskState.Cancelled, queried.State);

        // Bounded SweepCancelledTasksAsync sweeps the remaining 198 queued rows in chunks of 60!
        int totalSwept = 0;
        int chunks = 0;
        while (true)
        {
            int swept = backend == StoreBackend.PostgreSql
                ? await ((PostgresFrontierStore)fixture.FrontierStore).SweepCancelledTasksAsync(run.RunId, maxBatch: 60, ct)
                : await ((SqliteFrontierStore)fixture.FrontierStore).SweepCancelledTasksAsync(run.RunId, maxBatch: 60, ct);
            if (swept == 0)
            {
                break;
            }

            Assert.True(swept <= 60);
            totalSwept += swept;
            chunks++;
        }

        Assert.Equal(198, totalSwept);
        Assert.True(chunks >= 4, $"Expected at least 4 bounded chunks of <= 60 for 198 queued rows, got {chunks}.");
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task QuotaGrantAuthority_WildcardInheritance_RollbackOnDenial_Propagation_Pruning_And_FencedWorker(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        if (backend == StoreBackend.PostgreSql)
        {
            await using PostgresQuotaGrantAuthority pgAuthority = new(fixture.ConnectionString);
            await VerifyQuotaAuthorityHardeningAsync(pgAuthority, ct);
        }
        else
        {
            await using SqliteQuotaGrantAuthority sqliteAuthority = new(fixture.ConnectionString);
            await sqliteAuthority.InitializeAsync(ct);
            await VerifyQuotaAuthorityHardeningAsync(sqliteAuthority, ct);
        }
    }

    private static async Task VerifyQuotaAuthorityHardeningAsync(
        IQuotaGrantAuthority authority,
        CancellationToken ct)
    {
        ResourceScopeKey wildcardSource = new(ResourceScopeKind.Source, "*");
        ResourceScopeKey sourceA = new(ResourceScopeKind.Source, "dyn-src-a");
        ResourceScopeKey sourceB = new(ResourceScopeKind.Source, "dyn-src-b");
        ResourceScopeKey sourceDenied = new(ResourceScopeKind.Source, "dyn-src-denied");
        ResourceScopeKey blockedTenant = new(ResourceScopeKind.Tenant, "tenant-zero");

        // 1. Register wildcard "*" default policy: MaxConcurrency = 2, MaxRequestsPerSecond = 20.
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            wildcardSource,
            new PolicyRevision(1),
            MaxConcurrency: 2,
            MaxRequestsPerSecond: 20.0,
            MaxBufferedBytes: null), ct);

        // Register a 0-concurrency tenant to test rollback-on-denial speculative materialization.
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            blockedTenant,
            new PolicyRevision(1),
            MaxConcurrency: 0,
            MaxRequestsPerSecond: null,
            MaxBufferedBytes: null), ct);

        WorkerIdentity w1 = new(new WorkerId("w-quota-1"), 1);

        // 2. Denied request MUST roll back speculative wildcard materialization (zero orphan row for sourceDenied!).
        QuotaGrantReceipt denied = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(w1, [blockedTenant, sourceDenied], RequestedCount: 1, ConsumeRateTokens: true),
            ct);
        Assert.Equal(0, denied.GrantedCount);
        Assert.Null(await authority.GetPolicySnapshotAsync(sourceDenied, ct));

        // 3. Independent per-source inheritance: sourceA and sourceB each inherit MaxConcurrency = 2 independently.
        QuotaGrantReceipt gA = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(w1, [sourceA], RequestedCount: 2, ConsumeRateTokens: false),
            ct);
        QuotaGrantReceipt gB = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(w1, [sourceB], RequestedCount: 2, ConsumeRateTokens: false),
            ct);
        Assert.Equal(2, gA.GrantedCount);
        Assert.Equal(2, gB.GrantedCount);

        // Source A is now at its inherited limit (2/2) -> 3rd slot denied!
        QuotaGrantReceipt gAExtra = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(w1, [sourceA], RequestedCount: 1, ConsumeRateTokens: false),
            ct);
        Assert.Equal(0, gAExtra.GrantedCount);
        Assert.Equal(ResourceWaitReason.SourceLimit, gAExtra.WaitReason);

        // Release sourceB completely so sourceB becomes an idle inherited row while sourceA stays active.
        await authority.ReturnCreditsAsync(gB.GrantId, w1, completedCount: 2, unusedReturnedCount: 0, ct);

        // 4. Updating wildcard "*" propagates MaxConcurrency=1 to active sourceA (entering Draining) AND prunes idle sourceB!
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            wildcardSource,
            new PolicyRevision(2),
            MaxConcurrency: 1,
            MaxRequestsPerSecond: 20.0,
            MaxBufferedBytes: null), ct);

        QuotaScopeOccupancy? occA = await authority.GetScopeOccupancyAsync(sourceA, ct);
        Assert.NotNull(occA);
        Assert.Equal(1, occA.MaxConcurrency);
        Assert.Equal(2, occA.ActiveConcurrency);
        Assert.Equal(PolicyEnforcementState.Draining, occA.EnforcementState);

        // Idle inherited row sourceB MUST have been pruned!
        Assert.Null(await authority.GetPolicySnapshotAsync(sourceB, ct));

        // 5. Authoritative PG clock_timestamp() expiry & persistent fenced_worker enforcement.
        ResourceScopeKey clockSrc = new(ResourceScopeKind.Source, "clock-src");
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            clockSrc,
            new PolicyRevision(1),
            MaxConcurrency: 1,
            MaxRequestsPerSecond: 10.0,
            MaxBufferedBytes: null), ct);

        WorkerIdentity doomedWorker = new(new WorkerId("w-doomed"), 1);
        QuotaGrantReceipt shortGrant = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(doomedWorker, [clockSrc], RequestedCount: 1, ConsumeRateTokens: true, GrantTtl: TimeSpan.FromMilliseconds(120)),
            ct);
        Assert.Equal(1, shortGrant.GrantedCount);

        await Task.Delay(250, ct);
        int frozen = await authority.SweepExpiredGrantsAsync(DateTimeOffset.UtcNow, ct);
        Assert.True(frozen >= 1);

        int reclaimed = await authority.ConfirmWorkerStoppedAsync(doomedWorker, ct);
        Assert.True(reclaimed >= 1);

        // Fenced worker incarnation is persistently rejected on BOTH new acquire AND late credit return!
        QuotaGrantReceipt fencedAcquire = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(doomedWorker, [clockSrc], RequestedCount: 1, ConsumeRateTokens: false),
            ct);
        Assert.Equal(0, fencedAcquire.GrantedCount);
        Assert.Equal(ResourceWaitReason.GrantUnavailable, fencedAcquire.WaitReason);

        // Late ReturnCreditsAsync from fenced worker must NOT corrupt active occupancy of a healthy worker!
        WorkerIdentity healthyWorker = new(new WorkerId("w-healthy"), 1);
        QuotaGrantReceipt healthyGrant = await authority.TryAcquireGrantAsync(
            new QuotaGrantRequest(healthyWorker, [clockSrc], RequestedCount: 1, ConsumeRateTokens: false),
            ct);
        Assert.Equal(1, healthyGrant.GrantedCount);

        await authority.ReturnCreditsAsync(shortGrant.GrantId, doomedWorker, completedCount: 1, unusedReturnedCount: 0, ct);
        QuotaScopeOccupancy? clockOcc = await authority.GetScopeOccupancyAsync(clockSrc, ct);
        Assert.Equal(1, clockOcc!.ActiveConcurrency);

        await authority.ReturnCreditsAsync(healthyGrant.GrantId, healthyWorker, completedCount: 1, unusedReturnedCount: 0, ct);
        await authority.ReturnCreditsAsync(gA.GrantId, w1, completedCount: 2, unusedReturnedCount: 0, ct);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task TriggerStores_OActive_ReplaceCancelActive_And_LongDowntime_FireOnceCoalesced(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        ITriggerStore triggerStore = backend == StoreBackend.PostgreSql
            ? new PostgresTriggerStore(fixture.ConnectionString)
            : new SqliteTriggerStore(fixture.ConnectionString);
        try
        {
            DateTimeOffset t0 = new(2026, 6, 1, 0, 0, 0, TimeSpan.Zero);
            CronTriggerEngine engine = new(triggerStore, new CronTriggerEngineOptions
            {
                MisfireGraceThreshold = TimeSpan.FromSeconds(5),
            });

            TenantId tenant = new("t-trig-u2");
            SolutionId sol = new("sol-trig-u2");
            SpiderId spider = new("sp-trig-u2");

            IAsyncDisposable regDisp = backend == StoreBackend.PostgreSql
                ? new PostgresPluginRegistryStore(fixture.ConnectionString)
                : new SqlitePluginRegistryStore(fixture.ConnectionString);
            try
            {
                if (regDisp is IPluginRegistryStore regStore)
                {
                    await regStore.RegisterVersionAsync(new PluginVersionRegistration(
                        TestVersion,
                        "1.0.0",
                        "WaveU2.dll",
                        "WaveU2.Entry",
                        "{}",
                        "/tmp/u2",
                        [spider],
                        InitialState: PluginLifecycleState.Validated,
                        OperationsMetadataJson: """[{"spiderId":"sp-trig-u2","operationId":"op.seed","isOpenApi":true,"isRetryable":true}]"""), ct);
                    await regStore.TransitionStateAsync(TestVersion, PluginLifecycleState.Loaded, ct: ct);
                    await regStore.TransitionStateAsync(TestVersion, PluginLifecycleState.Active, ct: ct);
                }
            }
            finally
            {
                await regDisp.DisposeAsync();
            }

            TriggerPlanSpec replacePlan = new(
                "plan-replace-u2",
                tenant,
                spider,
                CronExpression: "* * * * *",
                Interval: null,
                TimeZoneId: "UTC",
                Enabled: true,
                SolutionId: sol,
                SpiderVersion: TestVersion,
                MisfirePolicy: MisfirePolicy.FireOnceCoalesced,
                OverlapPolicy: OverlapPolicy.ReplaceCancelActive,
                TargetOperation: "op.seed",
                InputUtf8Json: Encoding.UTF8.GetBytes("{\"seed\":true}"),
                SealInput: false);

            await triggerStore.UpsertPlanAsync(replacePlan, t0.AddMinutes(1), ct);

            // Fire #1 after 20 days of simulated downtime -> FireOnceCoalesced fires TRUE latest due occurrence (t0 + 20d)!
            DateTimeOffset day20 = t0.AddDays(20).AddSeconds(15);
            IReadOnlyList<TriggerFiredRunInfo> firstFire = await engine.TriggerDuePlansDetailedAsync(day20, ct);
            TriggerFiredRunInfo run1Info = Assert.Single(firstFire);
            TriggerPlanStateRecord? stateAfter1 = await triggerStore.GetPlanAsync("plan-replace-u2", ct);
            Assert.Equal(t0.AddDays(20), stateAfter1!.LastFireAtUtc);

            // Enqueue 40 extra queued tasks into Run #1 so ReplaceCancelActive exercises O(active) cancel!
            List<TaskSubmissionItem> extraTasks = Enumerable.Range(0, 40).Select(i =>
            {
                TaskSpec s = CreateOpSpec($"trig-q-{i}", tenant, sol, spider);
                return new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(run1Info.RunId, s));
            }).ToList();
            await fixture.FrontierStore.SubmitAsync(run1Info.RunId, extraTasks, ct);

            // Fire #2 one minute later -> ReplaceCancelActive cancels Run #1 in O(active) and starts Run #2!
            IReadOnlyList<TriggerFiredRunInfo> secondFire = await engine.TriggerDuePlansDetailedAsync(t0.AddDays(20).AddMinutes(1).AddSeconds(2), ct);
            TriggerFiredRunInfo run2Info = Assert.Single(secondFire);
            Assert.NotEqual(run1Info.RunId, run2Info.RunId);

            RunProgressSnapshot run1Progress = (await fixture.FrontierStore.GetRunProgressAsync(run1Info.RunId, ct))!;
            Assert.Equal(RunState.Cancelled, run1Progress.State);
            Assert.Equal(0, run1Progress.Ready);
            Assert.Equal(41, run1Progress.Cancelled); // 1 seed task + 40 queued tasks

            RunProgressSnapshot run2Progress = (await fixture.FrontierStore.GetRunProgressAsync(run2Info.RunId, ct))!;
            Assert.Equal(RunState.Running, run2Progress.State);
            Assert.Equal(1, run2Progress.Ready);
        }
        finally
        {
            if (triggerStore is IAsyncDisposable asyncDisp)
            {
                await asyncDisp.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task Postgres_QuotaWildcard_ConcurrentAcquireAndPruneRace_NeverBypassesQuota_U2_01()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);
        await using PostgresQuotaGrantAuthority authority = new(fixture.ConnectionString);

        ResourceScopeKey wildcardSource = new(ResourceScopeKind.Source, "*");
        ResourceScopeKey raceSource = new(ResourceScopeKind.Source, "wildcard-race-src");
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            wildcardSource,
            new PolicyRevision(1),
            MaxConcurrency: 2,
            MaxRequestsPerSecond: null,
            MaxBufferedBytes: null), ct);

        int inFlight = 0;
        int maxObserved = 0;
        int totalGranted = 0;

        Task[] workers = Enumerable.Range(0, 12).Select(w => Task.Run(async () =>
        {
            WorkerIdentity worker = new(new WorkerId($"w-race-{w}"), 1);
            for (int round = 0; round < 20; round++)
            {
                QuotaGrantReceipt receipt = await authority.TryAcquireGrantAsync(
                    new QuotaGrantRequest(worker, [raceSource], RequestedCount: 1, ConsumeRateTokens: false),
                    ct);
                if (receipt.GrantedCount > 0)
                {
                    Assert.Equal(1, receipt.GrantedCount);
                    Interlocked.Increment(ref totalGranted);
                    int cur = Interlocked.Increment(ref inFlight);
                    int prevMax;
                    do
                    {
                        prevMax = Volatile.Read(ref maxObserved);
                        if (cur <= prevMax)
                        {
                            break;
                        }
                    }
                    while (Interlocked.CompareExchange(ref maxObserved, cur, prevMax) != prevMax);

                    await Task.Yield();
                    Interlocked.Decrement(ref inFlight);
                    await authority.ReturnCreditsAsync(receipt.GrantId, worker, completedCount: 1, unusedReturnedCount: 0, ct);
                }
            }
        }, ct)).ToArray();

        await Task.WhenAll(workers);
        Assert.True(totalGranted > 0);
        Assert.True(maxObserved <= 2, $"Wildcard concurrency ceiling (2) was breached during concurrent acquire/prune race: maxObserved={maxObserved}!");

        QuotaScopeOccupancy? finalOcc = await authority.GetScopeOccupancyAsync(raceSource, ct);
        Assert.True(finalOcc is null || finalOcc.ActiveConcurrency == 0);
    }

    [Fact]
    public async Task Postgres_CommitBatchFencedAsync_IdempotentReplay_EmitsStrictlyOneShardTransfer_U2_02()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);
        PostgresFrontierStore pgStore = (PostgresFrontierStore)fixture.FrontierStore;
        await using PostgresClusterCoordinator coord = new(fixture.ConnectionString);

        WorkerIdentity owner = new(new WorkerId("w-fenced-idem"), 1);
        PartitionId partition = new(0);
        await coord.RegisterWorkerAsync(owner, [TestVersion], ct);
        PartitionOwnership? ownership = await coord.AcquirePartitionAsync(partition, owner, TimeSpan.FromSeconds(30), ct);
        Assert.NotNull(ownership);

        TenantId tenant = new("t-fenced-idem");
        SolutionId sol = new("sol-fenced-idem");
        SpiderId spider = new("sp-fenced-idem");
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);

        TaskSpec rootSpec = CreateOpSpec("fenced-root", tenant, sol, spider);
        await pgStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))], ct);

        LeasedTask leased = Assert.Single(await pgStore.ClaimFencedAsync(
            new TaskClaimRequest(partition, owner, 1),
            owner.WorkerId,
            ownership.OwnerEpoch,
            TimeSpan.FromSeconds(30),
            ct));

        TaskSpec transferSpec = CreateOpSpec("xfer-child-1", tenant, sol, spider, parentTaskId: leased.TaskId);
        DedupKey transferKey = DedupKeyFactory.CreateForTask(run.RunId, transferSpec);
        ShardTransferRecord outgoing = new(
            TransferId: 0,
            RunId: run.RunId,
            SourceTaskId: leased.TaskId,
            SourceShardId: "shard-0",
            TargetShardId: "shard-1",
            TargetPartitionId: new PartitionId(1),
            Task: transferSpec,
            DedupKey: transferKey,
            Status: ShardTransferStatus.Pending,
            CreatedAtUtc: DateTimeOffset.UtcNow);

        CommitBatchItem commitItem = new(
            leased.TaskId,
            leased.AttemptEpoch,
            run.Generation,
            new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty),
            IdempotencyKey: "fenced-commit-idem-1");

        // 1. Initial CommitBatchFencedAsync commits task + emits 1 shard_transfer row.
        CommitItemResult first = Assert.Single(await pgStore.CommitBatchFencedAsync(
            partition, owner.WorkerId, ownership.OwnerEpoch, [commitItem], [outgoing], ct));
        Assert.True(first.Committed);

        // 2. Idempotent retry with SAME IdempotencyKey MUST return Committed=true AND insert ZERO duplicate shard_transfer rows!
        CommitItemResult replay = Assert.Single(await pgStore.CommitBatchFencedAsync(
            partition, owner.WorkerId, ownership.OwnerEpoch, [commitItem], [outgoing], ct));
        Assert.True(replay.Committed);

        await using NpgsqlConnection conn = new(fixture.ConnectionString);
        await conn.OpenAsync(ct);
        await using NpgsqlCommand cntCmd = new("SELECT COUNT(*) FROM frontier.shard_transfer WHERE source_task_id = @tid;", conn);
        cntCmd.Parameters.AddWithValue("@tid", leased.TaskId.Value);
        long transferCount = Convert.ToInt64(await cntCmd.ExecuteScalarAsync(ct));
        Assert.Equal(1L, transferCount);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task OpenControlStore_AtomicInvocation_SkipsKeyIndexWhenDedupDisabled_And_LazyCancelVisibleImmediately_U2_03_U2_04(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IOpenControlStore openControl = backend == StoreBackend.PostgreSql
            ? new PostgresOpenControlStore(fixture.ConnectionString)
            : new SqliteOpenControlStore(fixture.ConnectionString);
        try
        {
            TenantId tenant = new("t-oc-u2");
            SolutionId sol = new("sol-oc-u2");
            SpiderId spider = new("sp-oc-u2");

            // U2-03: GetOrCreateAtomicInvocationAsync uses DedupPolicy.Disabled -> skips inserting stale raw specBytes in key_index.
            AtomicInvocationResult inv = await openControl.GetOrCreateAtomicInvocationAsync(
                new AtomicInvocationRequest(
                    tenant, sol, spider, TestVersion,
                    OperationId: "op.invoke",
                    SourceId: "src-inv",
                    AuthorizationScope: "auth-inv",
                    BusinessKey: "inv-bk-1",
                    CanonicalInputUtf8Json: Encoding.UTF8.GetBytes("{\"id\":1}"),
                    IdempotencyKey: "idem-inv-u2",
                    RequestBodySha256: "sha256:abc",
                    MaxAttempts: 2,
                    PartitionCount: 4),
                ct);
            Assert.True(inv.CreatedNew);

            long keyRowsForInvoke = await CountKeyIndexRowsForTaskAsync(backend, fixture.ConnectionString, inv.Invocation.RootTaskId, ct);
            Assert.Equal(0L, keyRowsForInvoke);

            // U2-04: Cancel a run with 25 tasks (1 leased, 24 unswept Ready) WITHOUT calling SweepCancelledTasksAsync!
            RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);
            List<TaskSubmissionItem> batch = Enumerable.Range(0, 25).Select(i =>
            {
                TaskSpec s = CreateOpSpec($"oc-cancel-{i}", tenant, sol, spider);
                return new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(run.RunId, s));
            }).ToList();
            IReadOnlyList<TaskSubmissionReceipt> submitted = await fixture.FrontierStore.SubmitAsync(run.RunId, batch, ct);

            WorkerIdentity worker = new(new WorkerId("w-oc"), 1);
            IReadOnlyList<LeasedTask> claimed = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker, 1),
                TimeSpan.FromSeconds(30),
                ct);
            Assert.Single(claimed);

            await fixture.RunStore.CancelRunAsync(run.RunId, ct: ct);

            // QueryRunTasksPagedAsync MUST project all 25 tasks as Cancelled immediately (before sweep)!
            PagedQueryResult<TaskQueryRecord> allTasks = await openControl.QueryRunTasksPagedAsync(run.RunId, limit: 50, ct: ct);
            Assert.Equal(25, allTasks.Items.Count);
            Assert.All(allTasks.Items, static t => Assert.Equal(TaskState.Cancelled, t.State));

            PagedQueryResult<TaskQueryRecord> cancelledOnly = await openControl.QueryRunTasksPagedAsync(run.RunId, state: TaskState.Cancelled, limit: 50, ct: ct);
            Assert.Equal(25, cancelledOnly.Items.Count);

            PagedQueryResult<TaskQueryRecord> readyOnly = await openControl.QueryRunTasksPagedAsync(run.RunId, state: TaskState.Ready, limit: 50, ct: ct);
            Assert.Empty(readyOnly.Items);

            // QueryRunsCatalogAsync MUST report Active == 0 for the cancelled run even before sweep!
            RunsCatalogPage catalog = await openControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(AllowedTenantIds: [tenant.Value], TenantId: tenant),
                ct);
            RunCatalogEntry cancelledEntry = Assert.Single(catalog.Items, e => e.Run.RunId == run.RunId);
            Assert.Equal(0, cancelledEntry.TaskCounts.ActiveTaskCount);
            Assert.Equal(25, cancelledEntry.TaskCounts.TotalMaterializedTaskCount);

            // ReplayFailedTaskAsync on a lazily cancelled task in a Cancelled run MUST fail closed!
            GlobalTaskId unsweptTaskId = submitted.First(r => r.TaskId != claimed[0].TaskId).TaskId;
            await Assert.ThrowsAsync<InvalidStateTransitionException>(async () =>
                await openControl.ReplayFailedTaskAsync(unsweptTaskId, "ops-admin", "test", ct));
        }
        finally
        {
            if (openControl is IAsyncDisposable asyncDisp)
            {
                await asyncDisp.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task Postgres_MultiTenant_ConcurrentWorkers_Claim_ZeroStarvation_U2_07()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);

        TenantId tenantA = new("t-mt-a");
        TenantId tenantB = new("t-mt-b");
        SolutionId sol = new("sol-mt");
        SpiderId spider = new("sp-mt");

        RunRecord runA = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantA, sol, spider, TestVersion), ct);
        RunRecord runB = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantB, sol, spider, TestVersion), ct);

        await fixture.FrontierStore.SubmitAsync(runA.RunId, Enumerable.Range(0, 40).Select(i =>
        {
            TaskSpec s = CreateOpSpec($"mt-a-{i}", tenantA, sol, spider);
            return new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(runA.RunId, s));
        }).ToList(), ct);

        await fixture.FrontierStore.SubmitAsync(runB.RunId, Enumerable.Range(0, 40).Select(i =>
        {
            TaskSpec s = CreateOpSpec($"mt-b-{i}", tenantB, sol, spider);
            return new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(runB.RunId, s));
        }).ToList(), ct);

        ConcurrentDictionary<long, string> claimedByWorker = new();
        int worker1Count = 0;
        int worker2Count = 0;

        Task[] claimers =
        [
            Task.Run(async () =>
            {
                WorkerIdentity w1 = new(new WorkerId("mt-w1"), 1);
                while (true)
                {
                    IReadOnlyList<LeasedTask> batch = await fixture.FrontierStore.ClaimAsync(
                        new TaskClaimRequest(new PartitionId(0), w1, 2), TimeSpan.FromSeconds(30), ct);
                    if (batch.Count == 0)
                    {
                        break;
                    }

                    foreach (LeasedTask t in batch)
                    {
                        Assert.True(claimedByWorker.TryAdd(t.TaskId.Value, "w1"));
                        Interlocked.Increment(ref worker1Count);
                    }
                }
            }, ct),
            Task.Run(async () =>
            {
                WorkerIdentity w2 = new(new WorkerId("mt-w2"), 1);
                while (true)
                {
                    IReadOnlyList<LeasedTask> batch = await fixture.FrontierStore.ClaimAsync(
                        new TaskClaimRequest(new PartitionId(0), w2, 2), TimeSpan.FromSeconds(30), ct);
                    if (batch.Count == 0)
                    {
                        break;
                    }

                    foreach (LeasedTask t in batch)
                    {
                        Assert.True(claimedByWorker.TryAdd(t.TaskId.Value, "w2"));
                        Interlocked.Increment(ref worker2Count);
                    }
                }
            }, ct),
        ];

        await Task.WhenAll(claimers);
        Assert.Equal(80, claimedByWorker.Count);
        Assert.True(worker1Count > 0, "Worker 1 starved in concurrent multi-tenant claim!");
        Assert.True(worker2Count > 0, "Worker 2 starved in concurrent multi-tenant claim!");
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task L3Block_ExpandNextBatchAsync_AbortsCleanly_WhenRunIsCancelled_U2_12(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IL3BlockStore blockStore = (IL3BlockStore)fixture.FrontierStore;
        TenantId tenant = new("t-l3-cancel");
        SolutionId sol = new("sol-l3-cancel");
        SpiderId spider = new("sp-l3-cancel");
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spider, TestVersion), ct);

        SegmentId segId = new(8101);
        BlockId blockId = new(9101);
        await blockStore.RegisterSegmentAndBlockAsync(
            new RegisterBlockRequest(
                blockId,
                run.RunId,
                PartitionId: 0,
                segId,
                L3TaskLayoutKind.PackedSpecBlock,
                StartOrdinal: 0,
                EndOrdinalExclusive: 10,
                Priority: 0,
                DueAtUtc: null,
                BlockDigest: new AssetId(new string('a', 64)),
                StoreId: "local-test",
                ObjectKey: "segments/seg-8101.bin",
                FormatVersion: 1,
                SegmentByteLength: 1024,
                SealedAtUtc: DateTimeOffset.UtcNow),
            ct);

        // Cancel the Run BEFORE expanding the block!
        await fixture.RunStore.CancelRunAsync(run.RunId, ct: ct);

        List<L3MaterializedTask> stubItems = Enumerable.Range(0, 10).Select(i =>
        {
            TaskSpec spec = CreateOpSpec($"l3-item-{i}", tenant, sol, spider);
            return new L3MaterializedTask(i, spec, DedupKeyFactory.CreateForTask(run.RunId, spec));
        }).ToList();

        BlockExpansionBatchResult res = await blockStore.ExpandNextBatchAsync(
            run.RunId, blockId, batchSize: 10, new StubL3BlockTaskSource(stubItems), ct);

        Assert.Equal(0, res.MaterializedCount);
        Assert.Empty(res.MaterializedTaskIds);

        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(0, progress.Ready);
        Assert.Equal(0, progress.Admitted);
    }

    private sealed class StubL3BlockTaskSource(IReadOnlyList<L3MaterializedTask> items) : IL3BlockTaskSource
    {
        public ValueTask<IReadOnlyList<L3MaterializedTask>> ReadRangeAsync(
            RunId runId,
            SegmentManifestRecord manifest,
            long startOrdinal,
            int count,
            CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<L3MaterializedTask>>(
                items.Where(i => i.LocalOrdinal >= startOrdinal && i.LocalOrdinal < startOrdinal + count).ToList());
    }

    private static async ValueTask<long> CountKeyIndexRowsForTaskAsync(
        StoreBackend backend,
        string connectionString,
        GlobalTaskId taskId,
        CancellationToken ct)
    {
        if (backend == StoreBackend.PostgreSql)
        {
            await using NpgsqlConnection conn = new(connectionString);
            await conn.OpenAsync(ct);
            await using NpgsqlCommand cmd = new("SELECT COUNT(*) FROM frontier.key_index WHERE task_id = @tid;", conn);
            cmd.Parameters.AddWithValue("@tid", taskId.Value);
            return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
        }

        await using SqliteConnection sconn = new(connectionString);
        await sconn.OpenAsync(ct);
        await using SqliteCommand scmd = sconn.CreateCommand();
        scmd.CommandText = "SELECT COUNT(*) FROM frontier_key_index WHERE task_id = @tid;";
        scmd.Parameters.AddWithValue("@tid", taskId.Value);
        return Convert.ToInt64(await scmd.ExecuteScalarAsync(ct));
    }
}
