using System.Collections.Concurrent;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Scheduling;
using Maguire.Tests.Integration.Plugins;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Persistence;

public sealed class Batch2SchemaV10AndDeliveryTests
{
    public static TheoryData<StoreBackend> Backends() =>
    [
        StoreBackend.Sqlite,
        StoreBackend.PostgreSql,
    ];

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task InitialRunTasks_RecomputeRunScopedDedupFingerprint_And_DeduplicateSubsequentSubmitAsync_3(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IOpenControlStore openControlStore = backend == StoreBackend.Sqlite
            ? new SqliteOpenControlStore(fixture.ConnectionString)
            : new PostgresOpenControlStore(fixture.ConnectionString);

        TenantId tenant = new("tenant-dedup");
        SolutionId solution = new("sol-dedup");
        SpiderId spider = new("spider-dedup");
        SpiderVersionId version = new("pkg.dedup", "1.0.0", "sha256:dedup");

        await using IAsyncDisposable? regDisp = backend == StoreBackend.Sqlite
            ? new SqlitePluginRegistryStore(fixture.ConnectionString)
            : new PostgresPluginRegistryStore(fixture.ConnectionString);

        TaskSpec seedA = new(
            TaskKind.Operation,
            spider,
            version,
            "op.fetch",
            "v1",
            Encoding.UTF8.GetBytes("{\"sku\":\"SKU-A\"}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: "SKU-A",
            tenantId: tenant,
            solutionId: solution,
            sourceId: "src-1",
            authorizationScope: "tenant:tenant-dedup",
            dedupPolicy: new DedupPolicy(DedupScopeKind.Run, Enabled: true));

        TaskSpec seedB = new(
            TaskKind.Operation,
            spider,
            version,
            "op.fetch",
            "v1",
            Encoding.UTF8.GetBytes("{\"sku\":\"SKU-B\"}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: "SKU-B",
            tenantId: tenant,
            solutionId: solution,
            sourceId: "src-1",
            authorizationScope: "tenant:tenant-dedup",
            dedupPolicy: new DedupPolicy(DedupScopeKind.Run, Enabled: true));

        // Intentionally use placeholder RunId(999999) at Run creation time, plus an intra-batch duplicate of seedA!
        RunId placeholderRunId = new(999999);
        TaskSubmissionItem[] initialItems =
        [
            new(seedA, DedupKeyFactory.CreateForTask(placeholderRunId, seedA)),
            new(seedA, DedupKeyFactory.CreateForTask(placeholderRunId, seedA)),
            new(seedB, DedupKeyFactory.CreateForTask(placeholderRunId, seedB)),
        ];

        AtomicRunResult created = await openControlStore.GetOrCreateAtomicRunAsync(
            new AtomicRunRequest(
                tenant,
                solution,
                spider,
                version,
                RunState.Running,
                SealInput: false,
                IdempotencyKey: "idem-run-dedup",
                RequestBodySha256: "hash-dedup",
                InitialTasks: initialItems,
                PartitionCount: 4),
            ct);

        Assert.True(created.CreatedNew);
        Assert.NotEqual(placeholderRunId, created.Run.RunId);
        // Intra-batch duplicate among initial tasks was deduplicated (3 submitted -> 1 duplicate).
        Assert.Equal(3, created.Run.DiscoveredCount);
        Assert.Equal(1, created.Run.DuplicateCount);

        // Subsequent SubmitAsync with real allocated RunId MUST deduplicate 100% against initial seed tasks!
        IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(
            created.Run.RunId,
            [
                new TaskSubmissionItem(seedA, DedupKeyFactory.CreateForTask(created.Run.RunId, seedA)),
                new TaskSubmissionItem(seedB, DedupKeyFactory.CreateForTask(created.Run.RunId, seedB)),
            ],
            ct);

        Assert.Equal(2, receipts.Count);
        Assert.All(receipts, static r => Assert.False(r.AcceptedAsNew));
        Assert.All(receipts, static r => Assert.NotNull(r.ExistingTaskId));
        Assert.NotEqual(receipts[0].TaskId, receipts[1].TaskId);

        if (regDisp is SqlitePluginRegistryStore)
        {
            SqliteConnection.ClearAllPools();
        }
    }

    [Fact]
    public async Task Concurrent_ClaimPendingTransfers_And_AcceptIncomingTransfer_AreStrictlyIdempotent_4()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        (string adminConn, string dbName, string pgConn) = await DynamicPluginBuildHelper.CreateEphemeralPgDatabaseAsync("maguire_b2_xfer", ct);

        try
        {
            await using PostgresFrontierStore sourceStore = new(pgConn, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await using PostgresFrontierStore targetStore = new(pgConn, new PostgresFrontierStoreOptions { PartitionCount = 2 });
            await sourceStore.InitializeAsync(ct);

            TenantId tenant = new("tenant-xfer");
            SolutionId solution = new("sol-xfer");
            SpiderId spider = new("spider-xfer");
            SpiderVersionId version = new("pkg.xfer", "1.0.0", "sha256:xfer");

            RunRecord run = await sourceStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, version, IsInputSealed: false, InitialState: RunState.Running),
                ct);

            // Stage 4 pending transfers on sourceStore.
            List<ShardTransferRecord> staged = [];
            for (int i = 0; i < 4; i++)
            {
                TaskSpec spec = new(
                    TaskKind.Operation,
                    spider,
                    version,
                    "op.child",
                    "v1",
                    Encoding.UTF8.GetBytes($"{{\"i\":{i}}}"),
                    largeInputRef: null,
                    declarativeRequest: null,
                    businessKey: $"BK-{i}",
                    tenantId: tenant,
                    solutionId: solution,
                    sourceId: "src-xfer",
                    authorizationScope: "tenant:tenant-xfer");
                staged.Add(new ShardTransferRecord(
                    TransferId: 0,
                    run.RunId,
                    new GlobalTaskId(100 + i),
                    "shard-0",
                    "shard-1",
                    new PartitionId(1),
                    spec,
                    DedupKeyFactory.CreateForTask(run.RunId, spec),
                    ShardTransferStatus.Pending,
                    DateTimeOffset.UtcNow));
            }

            await sourceStore.EnqueueOutboxTransfersAsync(staged, ct);

            // Concurrent ClaimPendingTransfersAsync from two coordinators MUST return disjoint batches via FOR UPDATE SKIP LOCKED + lease.
            Task<IReadOnlyList<ShardTransferRecord>> claim1Task = sourceStore.ClaimPendingTransfersAsync(2, ct).AsTask();
            Task<IReadOnlyList<ShardTransferRecord>> claim2Task = sourceStore.ClaimPendingTransfersAsync(2, ct).AsTask();
            IReadOnlyList<ShardTransferRecord>[] claimedBatches = await Task.WhenAll(claim1Task, claim2Task);

            long[] allClaimedIds = claimedBatches.SelectMany(static b => b.Select(static x => x.TransferId)).ToArray();
            Assert.Equal(4, allClaimedIds.Length);
            Assert.Equal(4, allClaimedIds.Distinct().Count());

            // Third concurrent claim while in-flight lease is active MUST return empty!
            IReadOnlyList<ShardTransferRecord> emptyClaim = await sourceStore.ClaimPendingTransfersAsync(4, ct);
            Assert.Empty(emptyClaim);

            // Concurrent AcceptIncomingTransferAsync for the SAME transfer across 4 concurrent callers -> exact 1 task & exact +1 counter!
            ShardTransferRecord firstTransfer = claimedBatches[0][0];
            Task<TaskSubmissionReceipt>[] acceptTasks = Enumerable.Range(0, 4)
                .Select(_ => targetStore.AcceptIncomingTransferAsync(firstTransfer, ct).AsTask())
                .ToArray();
            TaskSubmissionReceipt[] acceptReceipts = await Task.WhenAll(acceptTasks);

            Assert.Equal(1, acceptReceipts.Count(static r => r.AcceptedAsNew));
            Assert.Equal(3, acceptReceipts.Count(static r => !r.AcceptedAsNew));
            Assert.Single(acceptReceipts.Select(static r => r.TaskId.Value).Distinct());

            RunRecord updatedRun = (await targetStore.GetRunAsync(run.RunId, ct))!;
            Assert.Equal(1L, updatedRun.DiscoveredCount);

            await using NpgsqlConnection auditConn = new(pgConn);
            await auditConn.OpenAsync(ct);
            await using NpgsqlCommand countCmd = new("SELECT COUNT(*) FROM runtime.task WHERE run_id = @r;", auditConn);
            countCmd.Parameters.AddWithValue("@r", run.RunId.Value);
            Assert.Equal(1L, (long)(await countCmd.ExecuteScalarAsync(ct))!);
        }
        finally
        {
            NpgsqlConnection.ClearAllPools();
            await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(adminConn, dbName);
        }
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task DeliveryStore_RowLockedClaimDue_PerSubscriptionTracking_And_CrossTenantSubRejection_2_14(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        IOutboxStore outboxStore;
        ISubscriptionStore subStore;
        IAsyncDisposable disp;
        if (backend == StoreBackend.Sqlite)
        {
            SqliteDeliveryStore s = new(fixture.ConnectionString);
            outboxStore = s;
            subStore = s;
            disp = s;
        }
        else
        {
            PostgresDeliveryStore p = new(fixture.ConnectionString);
            outboxStore = p;
            subStore = p;
            disp = p;
        }

        await using (disp)
        {
            Assert.True(outboxStore.SupportsPerSubscriptionTracking);

            TenantId tenantA = new("tenant-a");
            TenantId tenantB = new("tenant-b");

            await subStore.UpsertSubscriptionAsync(new DeliverySubscription(
                "sub-a1", tenantA, SubscriptionKind.Webhook, "https://example.invalid/a1", null, "entity.", true, DateTimeOffset.UtcNow), ct);
            await subStore.UpsertSubscriptionAsync(new DeliverySubscription(
                "sub-a2", tenantA, SubscriptionKind.Webhook, "https://example.invalid/a2", null, "entity.", true, DateTimeOffset.UtcNow), ct);

            // Cross-tenant UpsertSubscriptionAsync overwrite MUST be rejected!
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                subStore.UpsertSubscriptionAsync(new DeliverySubscription(
                    "sub-a1", tenantB, SubscriptionKind.Webhook, "https://evil.invalid/hijack", null, "entity.", true, DateTimeOffset.UtcNow), ct).AsTask());

            // Create a Run in runtime.run so COALESCE(o.tenant_id, r.tenant_id) can also resolve if tenantId is omitted.
            RunRecord run = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenantA, new SolutionId("sol"), new SpiderId("sp"), new SpiderVersionId("pkg", "1.0.0", "sha256:x"), InitialState: RunState.Running),
                ct);

            // Enqueue 4 events
            for (long id = 501; id <= 504; id++)
            {
                await outboxStore.EnqueueAsync(
                    new EventId(id),
                    run.RunId,
                    new GlobalTaskId(id),
                    "entity.changed",
                    Encoding.UTF8.GetBytes($"{{\"id\":{id}}}"),
                    tenantA,
                    ct);
            }

            // Concurrent ClaimDueAsync MUST return disjoint batches!
            DateTimeOffset claimTime = DateTimeOffset.UtcNow.AddSeconds(1);
            TimeSpan leaseTtl = backend == StoreBackend.PostgreSql
                ? TimeSpan.FromMilliseconds(200)
                : TimeSpan.FromSeconds(30);
            IReadOnlyList<OutboxEventRecord>[] claims = await Task.WhenAll(
                outboxStore.ClaimDueAsync(2, claimTime, leaseTtl, ct).AsTask(),
                outboxStore.ClaimDueAsync(2, claimTime, leaseTtl, ct).AsTask());
            long[] claimedIds = claims.SelectMany(static b => b.Select(static e => e.EventId.Value)).ToArray();
            Assert.Equal(4, claimedIds.Length);
            Assert.Equal(4, claimedIds.Distinct().Count());
            Assert.All(claims.SelectMany(static b => b), ev =>
            {
                Assert.Equal(OutboxDeliveryState.InFlight, ev.DeliveryState);
                Assert.Equal(tenantA, ev.TenantId);
            });

            // Third claim while leased MUST return 0 rows.
            Assert.Empty(await outboxStore.ClaimDueAsync(4, claimTime, leaseTtl, ct));

            // Expired InFlight lease MUST be reclaimable (real PG clock_timestamp() on PG16; simulated clock on SQLite)!
            if (backend == StoreBackend.PostgreSql)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
            }

            IReadOnlyList<OutboxEventRecord> reclaimed = await outboxStore.ClaimDueAsync(4, claimTime.AddSeconds(31), leaseTtl, ct);
            Assert.Equal(4, reclaimed.Count);

            // Per-subscription partial failure & independent retry via OutboxDispatcher:
            // On event 501: sub-a1 succeeds on attempt 1, sub-a2 fails once then succeeds on attempt 2!
            // Verify sub-a1 is NOT delivered twice!
            int a1Deliveries = 0;
            int a2Deliveries = 0;
            var transport = new DelegateWebhookTransport((sub, _) =>
            {
                if (sub.SubscriptionId == "sub-a1")
                {
                    Interlocked.Increment(ref a1Deliveries);
                    return new DeliveryResult(true, false);
                }

                int n = Interlocked.Increment(ref a2Deliveries);
                return n == 1
                    ? new DeliveryResult(false, false, "transient 503")
                    : new DeliveryResult(true, false);
            });

            // Enqueue event 601 cleanly for OutboxDispatcher fan-out test
            EventId fanoutId = new(601);
            await outboxStore.EnqueueAsync(
                fanoutId,
                run.RunId,
                new GlobalTaskId(601),
                "entity.changed",
                Encoding.UTF8.GetBytes("{\"id\":601}"),
                tenantA,
                ct);

            // Move 501-504 out of due window by marking succeeded so OutboxDispatcher focuses on 601
            for (long id = 501; id <= 504; id++)
            {
                await outboxStore.MarkSucceededAsync(new EventId(id), "sub-a1", 1, claimTime, ct);
            }

            ManualTimeProvider clock = new(claimTime.AddSeconds(40));
            OutboxDispatcher dispatcher = new(outboxStore, subStore, [transport], new OutboxDispatcherOptions
            {
                MaxAttempts = 3,
                BaseRetryDelay = TimeSpan.FromMilliseconds(50),
                MaxJitter = TimeSpan.Zero,
                TimeProvider = clock,
            });

            OutboxDispatchSummary pass1 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, pass1.Claimed);
            Assert.Equal(0, pass1.Succeeded);
            Assert.Equal(1, pass1.Retrying);
            Assert.Equal(1, a1Deliveries);
            Assert.Equal(1, a2Deliveries);

            IReadOnlyDictionary<string, OutboxSubscriptionTargetState> statesAfterPass1 =
                await outboxStore.GetSubscriptionStatesAsync(fanoutId, ct);
            Assert.Equal(OutboxDeliveryState.Succeeded, statesAfterPass1["sub-a1"].State);
            Assert.Equal(OutboxDeliveryState.RetryWait, statesAfterPass1["sub-a2"].State);

            clock.Advance(TimeSpan.FromSeconds(1));
            if (backend == StoreBackend.PostgreSql)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(80), ct);
            }

            OutboxDispatchSummary pass2 = await dispatcher.DispatchDueOnceAsync(ct);
            Assert.Equal(1, pass2.Claimed);
            Assert.Equal(1, pass2.Succeeded);
            Assert.Equal(1, a1Deliveries); // sub-a1 NOT re-delivered!
            Assert.Equal(2, a2Deliveries);

            OutboxEventRecord? completed = await outboxStore.GetEventAsync(fanoutId, ct);
            Assert.Equal(OutboxDeliveryState.Succeeded, completed!.DeliveryState);
            Assert.Equal(tenantA, completed.TenantId);
        }
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task TriggerStore_ReplaceCancelActive_CancelsActiveRunTasksAndClearsLeases_15(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        ITriggerStore triggerStore = backend == StoreBackend.Sqlite
            ? new SqliteTriggerStore(fixture.ConnectionString, partitionCount: 1)
            : new PostgresTriggerStore(fixture.ConnectionString, partitionCount: 1);

        TenantId tenant = new("tenant-trig");
        SolutionId solution = new("sol-trig");
        SpiderId spider = new("spider-trig");
        SpiderVersionId version = new("pkg.trig", "1.0.0", "sha256:trig");

        await using IAsyncDisposable? regDisp = backend == StoreBackend.Sqlite
            ? new SqlitePluginRegistryStore(fixture.ConnectionString)
            : new PostgresPluginRegistryStore(fixture.ConnectionString);

        if (regDisp is IPluginRegistryStore regStore)
        {
            await regStore.RegisterVersionAsync(new PluginVersionRegistration(
                version,
                "1.0.0",
                "Trig.dll",
                "Trig.Entry",
                "{}",
                "/tmp/trig",
                [spider],
                InitialState: PluginLifecycleState.Validated,
                OperationsMetadataJson: """[{"spiderId":"spider-trig","operationId":"op.seed","isOpenApi":true,"isRetryable":true}]"""), ct);
            await regStore.TransitionStateAsync(version, PluginLifecycleState.Loaded, ct: ct);
            await regStore.TransitionStateAsync(version, PluginLifecycleState.Active, ct: ct);
        }

        DateTimeOffset t0 = DateTimeOffset.UtcNow;
        TriggerPlanSpec plan = new(
            "plan-replace-15",
            tenant,
            spider,
            "*/5 * * * *",
            null,
            "UTC",
            Enabled: true,
            solution,
            version,
            OneShotAtUtc: null,
            MisfirePolicy.FireOnceCoalesced,
            OverlapPolicy.ReplaceCancelActive,
            MaxCatchUpCount: 1,
            ExcludedDates: [],
            ScheduleRevision: 1,
            IdempotencyPrefix: "rep15",
            TargetOperation: "op.seed",
            InputUtf8Json: Encoding.UTF8.GetBytes("{\"x\":1}"),
            SourceId: "src-trig",
            AuthorizationScope: "tenant:tenant-trig",
            SealInput: true,
            RootMaxAttempts: 3);
        await triggerStore.UpsertPlanAsync(plan, t0, ct);

        // Fire #1 -> creates Run 1 + 1 root task, then lease that task with a worker!
        TriggeredOccurrenceRecord? fire1 = await triggerStore.TryFireOccurrenceAsync(
            new TriggerFireRequest(
                plan.PlanId,
                plan.ScheduleRevision,
                t0,
                t0.AddMinutes(5),
                t0,
                new CreateRunRequest(tenant, solution, spider, version, IsInputSealed: true, InitialState: RunState.Running),
                OverlapPolicy.ReplaceCancelActive),
            ct);
        Assert.NotNull(fire1?.CreatedRunId);
        RunId run1Id = fire1!.CreatedRunId!.Value;

        WorkerIdentity worker = new(new WorkerId("worker-15"), 1);
        IReadOnlyList<LeasedTask> leased = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 10, RunId: run1Id),
            TimeSpan.FromMinutes(1),
            ct);
        Assert.Single(leased);

        // Fire #2 with ReplaceCancelActive -> MUST cancel Run 1 AND cancel Run 1's leased task + clear its lease!
        TriggeredOccurrenceRecord? fire2 = await triggerStore.TryFireOccurrenceAsync(
            new TriggerFireRequest(
                plan.PlanId,
                plan.ScheduleRevision,
                t0.AddMinutes(5),
                t0.AddMinutes(10),
                t0.AddMinutes(5),
                new CreateRunRequest(tenant, solution, spider, version, IsInputSealed: true, InitialState: RunState.Running),
                OverlapPolicy.ReplaceCancelActive),
            ct);
        Assert.Equal(run1Id, fire2?.ReplacedRunId);
        Assert.NotNull(fire2?.CreatedRunId);
        Assert.NotEqual(run1Id, fire2!.CreatedRunId!.Value);

        RunRecord? run1After = await fixture.RunStore.GetRunAsync(run1Id, ct);
        Assert.Equal(RunState.Cancelled, run1After!.State);

        TaskQueryRecord? taskAfter = await fixture.FrontierStore.QueryTaskAsync(leased[0].TaskId, ct);
        Assert.Equal(TaskState.Cancelled, taskAfter!.State);
        Assert.True(taskAfter.AttemptEpoch.Value > leased[0].AttemptEpoch.Value);

        if (backend == StoreBackend.Sqlite)
        {
            await using SqliteConnection checkConn = new(fixture.ConnectionString);
            await checkConn.OpenAsync(ct);
            await using SqliteCommand cmd = checkConn.CreateCommand();
            cmd.CommandText = "SELECT lease_owner, lease_until_unix_ms FROM runtime_task WHERE task_id = @tid;";
            cmd.Parameters.AddWithValue("@tid", leased[0].TaskId.Value);
            await using SqliteDataReader r = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await r.ReadAsync(ct));
            Assert.True(r.IsDBNull(0));
            Assert.True(r.IsDBNull(1));
        }
        else
        {
            await using NpgsqlConnection checkConn = new(fixture.ConnectionString);
            await checkConn.OpenAsync(ct);
            await using NpgsqlCommand cmd = new("SELECT lease_owner, lease_until, lease_partition_epoch FROM runtime.task WHERE task_id = @tid;", checkConn);
            cmd.Parameters.AddWithValue("@tid", leased[0].TaskId.Value);
            await using NpgsqlDataReader r = await cmd.ExecuteReaderAsync(ct);
            Assert.True(await r.ReadAsync(ct));
            Assert.True(r.IsDBNull(0));
            Assert.True(r.IsDBNull(1));
            Assert.Equal(0L, r.GetInt64(2));
        }

        // Stale worker renewal MUST be rejected immediately!
        IReadOnlyList<LeaseRenewResult> renewResults = await fixture.FrontierStore.RenewLeasesAsync(
            worker,
            [new LeaseRenewItem(leased[0].TaskId, leased[0].AttemptEpoch)],
            TimeSpan.FromMinutes(1),
            ct);
        Assert.Single(renewResults);
        Assert.False(renewResults[0].Renewed);

        if (triggerStore is IAsyncDisposable td)
        {
            await td.DisposeAsync();
        }
    }

    private sealed class DelegateWebhookTransport(Func<DeliverySubscription, DeliveryMessage, DeliveryResult> handler) : IDeliveryTransport
    {
        public SubscriptionKind Kind => SubscriptionKind.Webhook;

        public ValueTask<DeliveryResult> DeliverAsync(
            DeliverySubscription subscription,
            DeliveryMessage message,
            CancellationToken ct = default) =>
            ValueTask.FromResult(handler(subscription, message));
    }

    private sealed class ManualTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private DateTimeOffset _utcNow = initialUtc.ToUniversalTime();

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public void Advance(TimeSpan delta) => _utcNow = _utcNow.Add(delta);
    }
}
