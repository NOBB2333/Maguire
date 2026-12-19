using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Scheduling;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Persistence;

public sealed class Wave1AIncrementalTransformationTests
{
    public static TheoryData<StoreBackend> Backends() =>
    [
        StoreBackend.Sqlite,
        StoreBackend.PostgreSql,
    ];

    private sealed class MutableTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _now = startUtc.ToUniversalTime();

        public void SetUtcNow(DateTimeOffset value) => _now = value.ToUniversalTime();
        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
        public override DateTimeOffset GetUtcNow() => _now;
    }

    private sealed class StoreBundle : IAsyncDisposable
    {
        private readonly List<IAsyncDisposable> _disposables = [];

        public required FrontierStoreFixture Fixture { get; init; }
        public required IOpenControlStore OpenControl { get; init; }
        public required ITriggerStore TriggerStore { get; init; }
        public required IAssetCatalogStore AssetCatalog { get; init; }
        public required IOutboxStore Outbox { get; init; }
        public required IInboxStore Inbox { get; init; }
        public required ISubscriptionStore Subscriptions { get; init; }

        public static async ValueTask<StoreBundle> CreateAsync(StoreBackend backend, TimeProvider clock, CancellationToken ct)
        {
            FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);
            StoreBundle bundle;
            if (backend == StoreBackend.Sqlite)
            {
                SqliteOpenControlStore open = new(fixture.ConnectionString);
                SqliteTriggerStore trig = new(fixture.ConnectionString, clock);
                SqliteAssetCatalogStore assets = new(fixture.ConnectionString, clock);
                SqliteDeliveryStore delivery = new(fixture.ConnectionString);
                bundle = new StoreBundle
                {
                    Fixture = fixture,
                    OpenControl = open,
                    TriggerStore = trig,
                    AssetCatalog = assets,
                    Outbox = delivery,
                    Inbox = delivery,
                    Subscriptions = delivery,
                };
                bundle._disposables.AddRange([open, trig, assets, delivery]);
            }
            else
            {
                NpgsqlDataSource sharedDs = NpgsqlDataSource.Create(fixture.ConnectionString);
                PostgresOpenControlStore open = new(sharedDs);
                PostgresTriggerStore trig = new(sharedDs, clock);
                PostgresAssetCatalogStore assets = new(sharedDs);
                PostgresDeliveryStore delivery = new(sharedDs);
                bundle = new StoreBundle
                {
                    Fixture = fixture,
                    OpenControl = open,
                    TriggerStore = trig,
                    AssetCatalog = assets,
                    Outbox = delivery,
                    Inbox = delivery,
                    Subscriptions = delivery,
                };
                bundle._disposables.AddRange([open, trig, assets, delivery, sharedDs]);
            }

            return bundle;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (IAsyncDisposable d in _disposables)
            {
                await d.DisposeAsync().ConfigureAwait(false);
            }

            await Fixture.DisposeAsync().ConfigureAwait(false);
        }
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task SchemaV11_Migration_IsIdempotent_And_PreservesLegacyNulls(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        MutableTimeProvider clock = new(DateTimeOffset.UtcNow);
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);

        TenantId tenant = new("tenant-v11");
        RunRecord legacy = await bundle.Fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(
                tenant,
                new SolutionId("sol-v11"),
                new SpiderId("sp-v11"),
                new SpiderVersionId("pkg.v11", "1.0.0", "sha256:v11"),
                IsInputSealed: false,
                InitialState: RunState.Created),
            ct);

        // Simulate pre-V11 legacy row (null started_at/terminal_at/source_kind/plan_id) and re-run migrator.
        if (backend == StoreBackend.Sqlite)
        {
            await using (SqliteConnection conn = new(bundle.Fixture.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd = conn.CreateCommand();
                cmd.CommandText = "UPDATE runtime_run SET started_at = NULL, terminal_at = NULL, source_kind = NULL, plan_id = NULL WHERE run_id = @id;";
                cmd.Parameters.AddWithValue("@id", legacy.RunId.Value);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await SqliteDatabaseMigrator.MigrateAsync(bundle.Fixture.ConnectionString, ct);
            Assert.Equal(11, SqliteDatabaseMigrator.CurrentSchemaVersion);

            await using (SqliteConnection conn = new(bundle.Fixture.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using SqliteCommand check = conn.CreateCommand();
                check.CommandText = "SELECT COUNT(*) FROM runtime_schema_migrations WHERE version = 11 AND applied_at_utc IS NOT NULL;";
                Assert.Equal(1L, Convert.ToInt64(await check.ExecuteScalarAsync(ct)));

                await using SqliteCommand wCol = conn.CreateCommand();
                wCol.CommandText = "SELECT activity_json, telemetry_updated_at FROM cluster_worker LIMIT 0;";
                await using SqliteDataReader r = await wCol.ExecuteReaderAsync(ct);
                Assert.Equal(2, r.FieldCount);
            }
        }
        else
        {
            await using (NpgsqlConnection conn = new(bundle.Fixture.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using NpgsqlCommand cmd = new(
                    "UPDATE runtime.run SET started_at = NULL, terminal_at = NULL, source_kind = NULL, plan_id = NULL WHERE run_id = @id;",
                    conn);
                cmd.Parameters.AddWithValue("@id", legacy.RunId.Value);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await PostgresDatabaseMigrator.MigrateAsync(bundle.Fixture.ConnectionString, ct);
            Assert.Equal(11, PostgresDatabaseMigrator.CurrentSchemaVersion);

            await using (NpgsqlConnection conn = new(bundle.Fixture.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using NpgsqlCommand check = new(
                    "SELECT COUNT(*) FROM runtime.schema_migrations WHERE version = 11 AND applied_at IS NOT NULL;",
                    conn);
                Assert.Equal(1L, Convert.ToInt64(await check.ExecuteScalarAsync(ct)));

                await using NpgsqlCommand wCol = new(
                    "SELECT activity_json, telemetry_updated_at FROM cluster.worker LIMIT 0;",
                    conn);
                await using NpgsqlDataReader r = await wCol.ExecuteReaderAsync(ct);
                Assert.Equal(2, r.FieldCount);
            }
        }

        RunRecord? reloaded = await bundle.Fixture.RunStore.GetRunAsync(legacy.RunId, ct);
        Assert.NotNull(reloaded);
        Assert.Null(reloaded.StartedAtUtc);
        Assert.Null(reloaded.TerminalAtUtc);
        Assert.Null(reloaded.SourceKind);
        Assert.Null(reloaded.PlanId);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task F01_QueryRunsCatalog_501Runs_PaginatesWithoutDuplicatesOrOmissions_EnforcesScope_And_BatchesCounts(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        MutableTimeProvider clock = new(new DateTimeOffset(2026, 12, 18, 0, 0, 0, TimeSpan.Zero));
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);

        SpiderVersionId version = new("pkg.f01", "1.0.0", "sha256:f01");
        string[] sourceKinds = ["Cli", "Platform", "Invoke", "Plan"];
        HashSet<long> expectedAll = [];
        HashSet<long> expectedTenantA = [];

        for (int i = 0; i < 501; i++)
        {
            TenantId tenant = new(i % 2 == 0 ? "tenant-a" : "tenant-b");
            SpiderId spider = new($"spider-{i % 3}");
            string sourceKind = sourceKinds[i % sourceKinds.Length];
            RunState initial = (i % 5 == 0) ? RunState.Created : RunState.Running;
            string? planId = sourceKind == "Plan" ? "plan-nightly" : null;

            RunRecord run = await bundle.Fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, new SolutionId("sol-f01"), spider, version, IsInputSealed: false, InitialState: initial, SourceKind: sourceKind, PlanId: planId),
                ct);
            expectedAll.Add(run.RunId.Value);
            if (tenant.Value == "tenant-a")
            {
                expectedTenantA.Add(run.RunId.Value);
            }

            if (i < 55)
            {
                TaskSpec spec = BuildTaskSpec(tenant, new SolutionId("sol-f01"), spider, version, $"bk-{i}");
                await bundle.Fixture.FrontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))], ct);
            }
        }

        // Paginate all 501 runs end-to-end with limit = 50 -> 11 pages, 0 duplicates, 0 omissions.
        List<long> seenIds = [];
        string? cursor = null;
        int pageCount = 0;
        do
        {
            RunsCatalogPage page = await bundle.OpenControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(AllowedTenantIds: null, Cursor: cursor, Limit: 50),
                ct);
            pageCount++;
            Assert.Equal("complete", page.Coverage);
            Assert.True(page.Items.Count <= 50);
            foreach (RunCatalogEntry entry in page.Items)
            {
                seenIds.Add(entry.Run.RunId.Value);
            }

            cursor = page.HasMore ? page.NextCursor : null;
        }
        while (cursor is not null);

        Assert.Equal(11, pageCount);
        Assert.Equal(501, seenIds.Count);
        Assert.Equal(expectedAll.Count, seenIds.Distinct().Count());
        Assert.True(expectedAll.SetEquals(seenIds));

        // Verify batched counts are non-zero on seeded runs and PostgreSQL does NOT N+1 scan runtime.task.
        if (backend == StoreBackend.PostgreSql)
        {
            await using NpgsqlConnection conn = new(bundle.Fixture.ConnectionString);
            await conn.OpenAsync(ct);
            await using (NpgsqlCommand flush = new("SELECT pg_stat_force_next_flush();", conn))
            {
                await flush.ExecuteNonQueryAsync(ct);
            }

            long scansBefore = await ReadTaskTableScansAsync(conn, ct);
            RunsCatalogPage page50 = await bundle.OpenControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(Limit: 50, SourceKind: "Cli"),
                ct);
            Assert.Equal(50, page50.Items.Count);
            await using (NpgsqlCommand flush2 = new("SELECT pg_stat_force_next_flush();", conn))
            {
                await flush2.ExecuteNonQueryAsync(ct);
            }

            long scansAfter = await ReadTaskTableScansAsync(conn, ct);
            // Must execute at most one batched GROUP BY query against runtime.task (never 50 per-row queries).
            Assert.InRange(scansAfter - scansBefore, 0, 4);
        }

        // Tenant-scoped authorization & cursor binding checks.
        RunsCatalogPage tenantAPage1 = await bundle.OpenControl.QueryRunsCatalogAsync(
            new RunsCatalogQuery(AllowedTenantIds: ["tenant-a"], Limit: 20),
            ct);
        Assert.True(tenantAPage1.HasMore);
        Assert.All(tenantAPage1.Items, static e => Assert.Equal("tenant-a", e.Run.TenantId.Value));

        // Explicit out-of-scope tenant fails closed.
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            await bundle.OpenControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(AllowedTenantIds: ["tenant-a"], TenantId: new TenantId("tenant-b")),
                ct));

        // Cursor reused with altered filter or tenant scope fails with ArgumentException.
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await bundle.OpenControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(AllowedTenantIds: ["tenant-a"], SourceKind: "Cli", Cursor: tenantAPage1.NextCursor),
                ct));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await bundle.OpenControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(AllowedTenantIds: ["tenant-a", "tenant-b"], Cursor: tenantAPage1.NextCursor),
                ct));

        // Empty AllowedTenantIds returns empty immediately.
        RunsCatalogPage emptyPage = await bundle.OpenControl.QueryRunsCatalogAsync(
            new RunsCatalogQuery(AllowedTenantIds: []),
            ct);
        Assert.Empty(emptyPage.Items);
        Assert.False(emptyPage.HasMore);

        // Drain all tenant-a pages and confirm exact set equality.
        List<long> tenantASeen = [];
        string? taCursor = null;
        do
        {
            RunsCatalogPage p = await bundle.OpenControl.QueryRunsCatalogAsync(
                new RunsCatalogQuery(AllowedTenantIds: ["tenant-a"], Cursor: taCursor, Limit: 100),
                ct);
            tenantASeen.AddRange(p.Items.Select(static e => e.Run.RunId.Value));
            taCursor = p.HasMore ? p.NextCursor : null;
        }
        while (taCursor is not null);
        Assert.True(expectedTenantA.SetEquals(tenantASeen));
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task F01_QueryRunsSummary_ComputesActiveAndPausedOnlySpiders_And_SpiderRollups(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        MutableTimeProvider clock = new(new DateTimeOffset(2026, 12, 19, 1, 0, 0, TimeSpan.Zero));
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);

        TenantId tenant = new("tenant-sum");
        SolutionId sol = new("sol-sum");
        SpiderVersionId ver = new("pkg.sum", "1.0.0", "sha256:sum");

        // Spider A: 3 Running runs + 1 Succeeded run.
        SpiderId spiderA = new("sp-a");
        for (int i = 0; i < 3; i++)
        {
            await bundle.Fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spiderA, ver, InitialState: RunState.Running, SourceKind: "Platform"), ct);
            clock.Advance(TimeSpan.FromSeconds(1));
        }

        RunRecord succRun = await bundle.Fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spiderA, ver, IsInputSealed: true, InitialState: RunState.Running, SourceKind: "Platform"), ct);
        clock.Advance(TimeSpan.FromSeconds(5));
        RunRecord? finalized = await bundle.Fixture.RunStore.TryFinalizeRunAsync(succRun.RunId, ct);
        Assert.NotNull(finalized);
        Assert.Equal(RunState.Succeeded, finalized.State);
        Assert.NotNull(finalized.TerminalAtUtc);

        // Spider B: 1 Paused run only.
        SpiderId spiderB = new("sp-b");
        RunRecord pausedRun = await bundle.Fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenant, sol, spiderB, ver, InitialState: RunState.Running, SourceKind: "Cli"), ct);
        await bundle.Fixture.RunStore.RequestPauseAsync(pausedRun.RunId, PauseMode.Drain, ct: ct);
        await bundle.Fixture.RunStore.CompletePauseIfDrainedAsync(pausedRun.RunId, ct);

        RunsSummaryResult summary = await bundle.OpenControl.QueryRunsSummaryAsync(
            new RunsSummaryQuery(AllowedTenantIds: ["tenant-sum"], SpiderIds: ["sp-a", "sp-b"]),
            ct);

        Assert.Equal(5, summary.TotalRunCount);
        Assert.Equal(3, summary.ActiveRunCount);
        Assert.Equal(1, summary.ActiveSpiderCount);
        Assert.Equal(1, summary.PausedOnlySpiderCount);
        Assert.Equal(2, summary.Spiders.Count);

        SpiderRunSummaryEntry entryA = summary.Spiders.Single(static s => s.SpiderId == "sp-a");
        Assert.Equal(3, entryA.ActiveRunCount);
        Assert.Equal(4, entryA.TotalRunCount);
        Assert.NotNull(entryA.LastStartedAtUtc);
        Assert.NotNull(entryA.LastSucceededTerminalAtUtc);
        Assert.Equal(RunState.Succeeded, entryA.LatestState);

        SpiderRunSummaryEntry entryB = summary.Spiders.Single(static s => s.SpiderId == "sp-b");
        Assert.Equal(0, entryB.ActiveRunCount);
        Assert.Equal(1, entryB.PausedRunCount);
        Assert.Equal(RunState.Paused, entryB.LatestState);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task F01_Failures_CurrentVsHistory_RetainsYesterdayDeadAfterReplaySuccess(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset yesterday = new(2026, 12, 18, 10, 0, 0, TimeSpan.Zero);
        MutableTimeProvider clock = new(yesterday);
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);

        TenantId tenant = new("tenant-fail");
        SolutionId sol = new("sol-fail");
        SpiderId spider = new("sp-fail");
        SpiderVersionId ver = new("pkg.fail", "1.0.0", "sha256:fail");
        WorkerIdentity worker = new(new WorkerId("w-fail-1"), 1);

        RunRecord run = await bundle.Fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, ver, IsInputSealed: false, InitialState: RunState.Running, SourceKind: "Platform"),
            ct);

        TaskSpec spec = BuildTaskSpec(tenant, sol, spider, ver, "BK-FAIL-1", maxAttempts: 2);
        await bundle.Fixture.FrontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))], ct);
        await bundle.Fixture.RunStore.SealInputAsync(run.RunId, ct);

        // Attempt 1: RetryableFailure.
        LeasedTask l1 = (await bundle.Fixture.FrontierStore.ClaimAsync(new TaskClaimRequest(new PartitionId(0), worker, 1, RunId: run.RunId), TimeSpan.FromSeconds(30), ct)).Single();
        await bundle.Fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(l1.TaskId, l1.AttemptEpoch, l1.RunGeneration ?? RunGeneration.Initial, new AttemptOutcome(AttemptOutcomeKind.RetryableFailure, TaskEffects.Empty, "Transient", "503 unavailable", RetryAfter: TimeSpan.Zero))],
            ct);

        // Advance past retry delay & recover RetryWait -> Ready (frontier stores use TimeProvider.System).
        await Task.Delay(120, ct);
        await bundle.Fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow.AddMinutes(5), 10, ct);

        // Attempt 2: PermanentFailure -> enters Dead.
        LeasedTask l2 = (await bundle.Fixture.FrontierStore.ClaimAsync(new TaskClaimRequest(new PartitionId(0), worker, 1, RunId: run.RunId), TimeSpan.FromSeconds(30), ct)).Single();
        await bundle.Fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(l2.TaskId, l2.AttemptEpoch, l2.RunGeneration ?? RunGeneration.Initial, new AttemptOutcome(AttemptOutcomeKind.PermanentFailure, TaskEffects.Empty, "Http404", "Not found"))],
            ct);

        // Backdate failure events to yesterday to prove historical query filters on occurred_at.
        if (backend == StoreBackend.Sqlite)
        {
            await using SqliteConnection conn = new(bundle.Fixture.ConnectionString);
            await conn.OpenAsync(ct);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = "UPDATE runtime_task_failure_event SET occurred_at = @ts;";
            cmd.Parameters.AddWithValue("@ts", yesterday.ToUniversalTime().ToString("O"));
            await cmd.ExecuteNonQueryAsync(ct);
        }
        else
        {
            await using NpgsqlConnection conn = new(bundle.Fixture.ConnectionString);
            await conn.OpenAsync(ct);
            await using NpgsqlCommand cmd = new("UPDATE runtime.task_failure_event SET occurred_at = @ts;", conn);
            cmd.Parameters.AddWithValue("@ts", yesterday);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        // Current shows 1 Dead task.
        FailuresCatalogPage curBefore = await bundle.OpenControl.QueryFailuresAsync(
            new FailuresCatalogQuery(FailureQueryMode.Current, AllowedTenantIds: ["tenant-fail"], BusinessKey: "BK-FAIL-1"),
            ct);
        Assert.Single(curBefore.Items);
        Assert.Equal("CurrentDead", curBefore.Items[0].EventKind);
        Assert.Equal(TaskState.Dead, curBefore.Items[0].CurrentTaskState);
        Assert.Equal(1, curBefore.Summary!.TotalCount);

        // History shows 2 AttemptFailed + 1 EnteredDead with non-null CoverageFromUtc.
        FailuresCatalogPage histBefore = await bundle.OpenControl.QueryFailuresAsync(
            new FailuresCatalogQuery(
                FailureQueryMode.History,
                AllowedTenantIds: ["tenant-fail"],
                BusinessKey: "BK-FAIL-1",
                FromUtc: yesterday.AddMinutes(-5),
                ToUtc: yesterday.AddMinutes(5)),
            ct);
        Assert.NotNull(histBefore.CoverageFromUtc);
        Assert.Equal(3, histBefore.Items.Count);
        Assert.Equal(2, histBefore.Summary!.AttemptFailedCount);
        Assert.Equal(1, histBefore.Summary.EnteredDeadCount);

        // Finalize Run -> CompletedWithErrors (TerminalAtUtc set, run.completed event persisted).
        RunRecord? completedWithErrors = await bundle.Fixture.RunStore.TryFinalizeRunAsync(run.RunId, ct);
        Assert.NotNull(completedWithErrors);
        Assert.Equal(RunState.CompletedWithErrors, completedWithErrors.State);
        Assert.NotNull(completedWithErrors.TerminalAtUtc);
        DateTimeOffset originalStartedAt = completedWithErrors.StartedAtUtc!.Value;

        // Replay task today -> reopens Run clearing TerminalAtUtc while preserving StartedAtUtc and run.completed event!
        clock.SetUtcNow(yesterday.AddDays(1));
        TaskReplayResult replay = await bundle.OpenControl.ReplayFailedTaskAsync(l2.TaskId, "ops-admin", "fixed upstream", ct);
        Assert.True(replay.RunReopened);

        RunRecord reopenedRun = (await bundle.Fixture.RunStore.GetRunAsync(run.RunId, ct))!;
        Assert.Equal(RunState.Running, reopenedRun.State);
        Assert.Null(reopenedRun.TerminalAtUtc);
        Assert.Equal(originalStartedAt, reopenedRun.StartedAtUtc);

        IReadOnlyList<RunEventRecord> events = await bundle.OpenControl.QueryRunEventsAsync(run.RunId, 0, 100, ct);
        Assert.Contains(events, static e => e.EventType == "run.completed");
        Assert.Contains(events, static e => e.EventType == "task.replayed");

        // Replayed task executes and succeeds today!
        LeasedTask l3 = (await bundle.Fixture.FrontierStore.ClaimAsync(new TaskClaimRequest(new PartitionId(0), worker, 1, RunId: run.RunId), TimeSpan.FromSeconds(30), ct)).Single();
        await bundle.Fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(l3.TaskId, l3.AttemptEpoch, l3.RunGeneration ?? RunGeneration.Initial, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
            ct);

        // Current Dead MUST no longer include it!
        FailuresCatalogPage curAfter = await bundle.OpenControl.QueryFailuresAsync(
            new FailuresCatalogQuery(FailureQueryMode.Current, AllowedTenantIds: ["tenant-fail"], BusinessKey: "BK-FAIL-1"),
            ct);
        Assert.Empty(curAfter.Items);
        Assert.Equal(0, curAfter.Summary!.TotalCount);

        // Yesterday's History MUST still retain the AttemptFailed + EnteredDead facts!
        FailuresCatalogPage histAfter = await bundle.OpenControl.QueryFailuresAsync(
            new FailuresCatalogQuery(
                FailureQueryMode.History,
                AllowedTenantIds: ["tenant-fail"],
                EventKind: "EnteredDead",
                FromUtc: yesterday.AddMinutes(-5),
                ToUtc: yesterday.AddMinutes(5)),
            ct);
        Assert.Single(histAfter.Items);
        Assert.Equal("EnteredDead", histAfter.Items[0].EventKind);
        Assert.Equal(TaskState.Succeeded, histAfter.Items[0].CurrentTaskState);

        // Verify ReleaseOrFailAsync and RecoverExpiredLeasesAsync also emit durable failure events.
        RunRecord auxRun = await bundle.Fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, ver, IsInputSealed: false, InitialState: RunState.Running, SourceKind: "Platform"),
            ct);
        TaskSpec spec2 = BuildTaskSpec(tenant, sol, spider, ver, "BK-REL-1", maxAttempts: 1);
        await bundle.Fixture.FrontierStore.SubmitAsync(auxRun.RunId, [new TaskSubmissionItem(spec2, DedupKeyFactory.CreateForTask(auxRun.RunId, spec2))], ct);
        LeasedTask lRel = (await bundle.Fixture.FrontierStore.ClaimAsync(new TaskClaimRequest(new PartitionId(0), worker, 1, RunId: auxRun.RunId), TimeSpan.FromSeconds(30), ct)).Single();
        Assert.True(await bundle.Fixture.FrontierStore.ReleaseOrFailAsync(lRel.TaskId, lRel.AttemptEpoch, new AttemptOutcome(AttemptOutcomeKind.PermanentFailure, TaskEffects.Empty, "AuthFailed", "401"), ct));

        FailuresCatalogPage relHist = await bundle.OpenControl.QueryFailuresAsync(
            new FailuresCatalogQuery(FailureQueryMode.History, AllowedTenantIds: ["tenant-fail"], BusinessKey: "BK-REL-1"),
            ct);
        Assert.Equal(1, relHist.Summary!.AttemptFailedCount);
        Assert.Equal(1, relHist.Summary.EnteredDeadCount);

        TaskSpec spec3 = BuildTaskSpec(tenant, sol, spider, ver, "BK-EXP-1", maxAttempts: 1);
        await bundle.Fixture.FrontierStore.SubmitAsync(auxRun.RunId, [new TaskSubmissionItem(spec3, DedupKeyFactory.CreateForTask(auxRun.RunId, spec3))], ct);
        _ = (await bundle.Fixture.FrontierStore.ClaimAsync(new TaskClaimRequest(new PartitionId(0), worker, 1, RunId: auxRun.RunId), TimeSpan.FromMilliseconds(1), ct)).Single();
        await Task.Delay(25, ct);
        int recovered = await bundle.Fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow.AddSeconds(5), 10, ct);
        Assert.Equal(1, recovered);

        FailuresCatalogPage expHist = await bundle.OpenControl.QueryFailuresAsync(
            new FailuresCatalogQuery(FailureQueryMode.History, AllowedTenantIds: ["tenant-fail"], BusinessKey: "BK-EXP-1"),
            ct);
        Assert.Equal(1, expHist.Summary!.AttemptFailedCount);
        Assert.Equal(1, expHist.Summary.EnteredDeadCount);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task F02_PlanExecutions_10DueInstants_8Execute_2SkipOverlap_And_PauseResumePreservesStartedAt(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset t0 = new(2026, 12, 19, 8, 0, 0, TimeSpan.Zero);
        MutableTimeProvider clock = new(t0);
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);

        CronTriggerEngine engine = new(bundle.TriggerStore, new CronTriggerEngineOptions
        {
            TimeProvider = clock,
            MisfireGraceThreshold = TimeSpan.FromSeconds(30),
        });

        TenantId tenant = new("tenant-f02");
        SolutionId sol = new("sol-f02");
        SpiderId spider = new("sp-f02");
        SpiderVersionId ver = new("pkg.f02", "1.0.0", "sha256:f02");

        await engine.RegisterPlanAsync(new TriggerPlanSpec(
            "plan-10-fires",
            tenant,
            spider,
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(1),
            TimeZoneId: "UTC",
            Enabled: true,
            SolutionId: sol,
            SpiderVersion: ver,
            MisfirePolicy: MisfirePolicy.Skip,
            OverlapPolicy: OverlapPolicy.Forbid), ct);

        List<RunId> createdRuns = [];
        for (int i = 1; i <= 10; i++)
        {
            clock.SetUtcNow(t0.AddMinutes(i));
            IReadOnlyList<TriggerFiredRunInfo> fired = await engine.TriggerDuePlansDetailedAsync(clock.GetUtcNow(), ct);

            // Slots 3 and 7 fire while the prior Run is still active -> skipped due to overlap!
            bool shouldBeSkipped = i is 3 or 7;
            if (shouldBeSkipped)
            {
                Assert.Empty(fired);
            }
            else
            {
                Assert.Single(fired);
                RunId runId = fired[0].RunId;
                createdRuns.Add(runId);

                RunRecord r = (await bundle.Fixture.RunStore.GetRunAsync(runId, ct))!;
                Assert.Equal("Plan", r.SourceKind);
                Assert.Equal("plan-10-fires", r.PlanId);
                Assert.Equal(r.CreatedAtUtc, r.StartedAtUtc);
                Assert.Null(r.TerminalAtUtc);

                // Leave run #2 active for slot #3, and run #6 active for slot #7.
                if (i is not (2 or 6))
                {
                    await bundle.Fixture.RunStore.SealInputAsync(runId, ct);
                    await bundle.Fixture.RunStore.TryFinalizeRunAsync(runId, ct);
                }
                else
                {
                    // Test pause + resume does NOT reset StartedAtUtc on run #2.
                    if (i == 2)
                    {
                        DateTimeOffset initialStart = r.StartedAtUtc!.Value;
                        clock.Advance(TimeSpan.FromSeconds(10));
                        await bundle.Fixture.RunStore.RequestPauseAsync(runId, PauseMode.Drain, ct: ct);
                        await bundle.Fixture.RunStore.CompletePauseIfDrainedAsync(runId, ct);
                        clock.Advance(TimeSpan.FromSeconds(10));
                        RunRecord resumed = await bundle.Fixture.RunStore.ResumeRunAsync(runId, ct: ct);
                        Assert.Equal(initialStart, resumed.StartedAtUtc);
                    }
                }
            }

            // Finish the held-over run after the skipped slot so the next slot fires!
            if (i is 3 or 7)
            {
                RunId prior = createdRuns[^1];
                await bundle.Fixture.RunStore.SealInputAsync(prior, ct);
                await bundle.Fixture.RunStore.TryFinalizeRunAsync(prior, ct);
            }
        }

        Assert.Equal(8, createdRuns.Count);

        // Verify QueryPlansCatalogAsync returns the plan with next fire, last fire, and latest occurrence.
        PagedQueryResult<PlanCatalogEntry> catalog = await bundle.TriggerStore.QueryPlansCatalogAsync(
            new PlansCatalogQuery(AllowedTenantIds: ["tenant-f02"], Enabled: true),
            ct);
        PlanCatalogEntry planEntry = Assert.Single(catalog.Items);
        Assert.Equal("plan-10-fires", planEntry.Plan.PlanId);
        Assert.Equal("Fired", planEntry.LastStatus);
        Assert.NotNull(planEntry.LastRunId);

        // Paginate all 10 execution decisions descending by ScheduledAtUtc (4 + 4 + 2).
        List<PlanExecutionRecord> allExecs = [];
        string? execCursor = null;
        do
        {
            PagedQueryResult<PlanExecutionRecord> p = await bundle.TriggerStore.QueryPlanExecutionsPagedAsync(
                "plan-10-fires",
                cursor: execCursor,
                limit: 4,
                ct: ct);
            allExecs.AddRange(p.Items);
            execCursor = p.HasMore ? p.NextCursor : null;
        }
        while (execCursor is not null);

        Assert.Equal(10, allExecs.Count);
        Assert.Equal(10, allExecs.Select(static e => e.FireId).Distinct(StringComparer.Ordinal).Count());
        Assert.Equal(8, allExecs.Count(static e => e.RunId.HasValue && e.Status == "Fired"));
        Assert.Equal(2, allExecs.Count(static e => !e.RunId.HasValue && e.Status == "Skipped" && e.Reason == "OverlapActiveRun"));

        // Verify concurrent coordinator race on the same (planId, scheduledFireUtc) produces strictly 1 occurrence and 1 Run.
        DateTimeOffset raceSlot = t0.AddMinutes(99);
        TriggeredOccurrenceRecord?[] raceResults = await Task.WhenAll(
            Task.Run(async () => await bundle.TriggerStore.TryFireOccurrenceAsync(new TriggerFireRequest(
                "plan-10-fires", 1, raceSlot, t0.AddMinutes(100), clock.GetUtcNow(),
                new CreateRunRequest(tenant, sol, spider, ver, SourceKind: "Plan", PlanId: "plan-10-fires"),
                OverlapPolicy.Allow), ct), ct),
            Task.Run(async () => await bundle.TriggerStore.TryFireOccurrenceAsync(new TriggerFireRequest(
                "plan-10-fires", 1, raceSlot, t0.AddMinutes(100), clock.GetUtcNow(),
                new CreateRunRequest(tenant, sol, spider, ver, SourceKind: "Plan", PlanId: "plan-10-fires"),
                OverlapPolicy.Allow), ct), ct));
        Assert.Single(raceResults, static r => r is not null);

        // Verify AtomicInvocation sets SourceKind="Invoke" and StartedAtUtc == CreatedAtUtc.
        AtomicInvocationResult inv = await bundle.OpenControl.GetOrCreateAtomicInvocationAsync(
            new AtomicInvocationRequest(
                tenant, sol, spider, ver, "op.echo", "src-api", "default", "bk-inv",
                "{}"u8.ToArray(), "idem-f02-inv", "sha256:body", MaxAttempts: 1),
            ct);
        RunRecord invRun = (await bundle.Fixture.RunStore.GetRunAsync(inv.Invocation.RunId, ct))!;
        Assert.Equal("Invoke", invRun.SourceKind);
        Assert.Equal(invRun.CreatedAtUtc, invRun.StartedAtUtc);
        Assert.Null(invRun.TerminalAtUtc);
        RunRecord cancelledInv = await bundle.Fixture.RunStore.CancelRunAsync(invRun.RunId, ct: ct);
        Assert.NotNull(cancelledInv.TerminalAtUtc);
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task F05_RunAssetsCatalog_DeduplicatesObjectCount_ZeroResultRun_And_NeverLeaksKeysOrSignatures(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        MutableTimeProvider clock = new(new DateTimeOffset(2026, 12, 19, 9, 0, 0, TimeSpan.Zero));
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);

        TenantId tenant = new("tenant-f05");
        TenantId otherTenant = new("tenant-other");
        SolutionId sol = new("sol-f05");
        SpiderId spider = new("sp-f05");
        SpiderVersionId ver = new("pkg.f05", "1.0.0", "sha256:f05");

        RunRecord run = await bundle.Fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, ver, IsInputSealed: false, InitialState: RunState.Running),
            ct);
        RunRecord otherRun = await bundle.Fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, ver, IsInputSealed: true, InitialState: RunState.Running),
            ct);

        TaskSpec seedSpec = BuildTaskSpec(tenant, sol, spider, ver, "bk-asset-child");
        IReadOnlyList<TaskSubmissionReceipt> receipts = await bundle.Fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(seedSpec, DedupKeyFactory.CreateForTask(run.RunId, seedSpec))],
            ct);
        await bundle.Fixture.RunStore.SealInputAsync(run.RunId, ct);
        GlobalTaskId childTaskId = receipts[0].TaskId;

        // Valid 0-result Run with 3 references pointing to the SAME CAS digest!
        AssetId digest = new("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        for (int i = 0; i < 3; i++)
        {
            await bundle.AssetCatalog.CommitObjectAndReferenceAsync(new AssetCommitRequest(
                tenant,
                digest,
                "local-store",
                "secret-internal-bucket",
                "/var/maguire/secret/path/ab/cd/blob.pdf",
                LengthBytes: 4096,
                ContentType: "application/pdf",
                SourceUri: $"https://cdn.example.com/files/report-{i}.pdf?token=supersecret&sig=hmac123",
                AuthorizationScope: "default",
                ETag: "\"etag-1\"",
                RunId: run.RunId,
                TaskId: childTaskId,
                BusinessKey: $"BK-DOC-{i}",
                FileName: i == 0 ? null : $"../../docs/custom-{i}.pdf"), ct);
        }

        // Confirm zero committed results for this run.
        Assert.Empty(await bundle.Fixture.RunStore.QueryResultsAsync(run.RunId, ct: ct));

        RunAssetsPage page1 = await bundle.AssetCatalog.QueryRunAssetsPagedAsync(tenant, run.RunId, limit: 2, ct: ct);
        Assert.Equal(3, page1.TotalReferenceCount);
        Assert.Equal(1, page1.DistinctObjectCount);
        Assert.True(page1.HasMore);
        Assert.Equal(2, page1.Items.Count);
        Assert.NotNull(page1.NextCursor);

        RunAssetsPage page2 = await bundle.AssetCatalog.QueryRunAssetsPagedAsync(tenant, run.RunId, page1.NextCursor, limit: 2, ct: ct);
        Assert.Equal(3, page2.TotalReferenceCount);
        Assert.Equal(1, page2.DistinctObjectCount);
        Assert.False(page2.HasMore);
        Assert.Single(page2.Items);

        RunAssetReferenceItem[] all = [.. page1.Items, .. page2.Items];
        Assert.Equal("report-0.pdf", all[0].SafeFileName);
        Assert.Equal("custom-1.pdf", all[1].SafeFileName);
        Assert.Equal("custom-2.pdf", all[2].SafeFileName);
        Assert.All(all, static item =>
        {
            Assert.Equal("Available", item.AvailabilityState);
            Assert.DoesNotContain("supersecret", item.SafeFileName, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("sig=", item.SafeFileName, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("token=", item.SafeFileName, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("/var/maguire", item.SafeFileName, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("..", item.SafeFileName, StringComparison.Ordinal);
        });

        // Re-authenticated descriptor resolves strictly for matching (tenantId, runId, referenceId).
        ResolvedRunAssetReadDescriptor? resolved = await bundle.AssetCatalog.ResolveRunAssetForReadAsync(tenant, run.RunId, all[0].ReferenceId, ct);
        Assert.NotNull(resolved);
        Assert.Equal("secret-internal-bucket", resolved.ObjectRef.Bucket);
        Assert.Equal("/var/maguire/secret/path/ab/cd/blob.pdf", resolved.ObjectRef.Key);

        Assert.Null(await bundle.AssetCatalog.ResolveRunAssetForReadAsync(otherTenant, run.RunId, all[0].ReferenceId, ct));
        Assert.Null(await bundle.AssetCatalog.ResolveRunAssetForReadAsync(tenant, otherRun.RunId, all[0].ReferenceId, ct));
    }

    [Theory]
    [MemberData(nameof(Backends))]
    public async Task R01_LostLeaseCommit_EmitsZeroOutboxDeliveries_And_LostReceiptRedeliversIdempotently(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        MutableTimeProvider clock = new(DateTimeOffset.UtcNow);
        await using StoreBundle bundle = await StoreBundle.CreateAsync(backend, clock, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);

        const string secret = "r01-webhook-secret";
        TenantId tenant = new("tenant-r01");
        SolutionId sol = new("sol-r01");
        SpiderId spider = new("sp-r01");
        SpiderVersionId ver = new("pkg.r01", "1.0.0", "sha256:r01");

        await bundle.Subscriptions.UpsertSubscriptionAsync(new DeliverySubscription(
            "r01-sub",
            tenant,
            SubscriptionKind.Webhook,
            $"{server.BaseUri}api/webhook-receiver",
            secret,
            "entity.",
            IsActive: true,
            clock.GetUtcNow()), ct);

        RunRecord run = await bundle.Fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, sol, spider, ver, IsInputSealed: false, InitialState: RunState.Running),
            ct);
        TaskSpec spec = BuildTaskSpec(tenant, sol, spider, ver, "BK-R01", maxAttempts: 2);
        await bundle.Fixture.FrontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))], ct);
        await bundle.Fixture.RunStore.SealInputAsync(run.RunId, ct);

        // Worker 1 claims with short lease, expires, Worker 2 takes over with newer epoch.
        LeasedTask staleLease = (await bundle.Fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-stale"), 1), 1, RunId: run.RunId), TimeSpan.FromMilliseconds(10), ct)).Single();
        await Task.Delay(30, ct);
        Assert.Equal(1, await bundle.Fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow.AddSeconds(5), 10, ct));

        LeasedTask activeLease = (await bundle.Fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-fresh"), 1), 1, RunId: run.RunId), TimeSpan.FromSeconds(30), ct)).Single();
        Assert.True(activeLease.AttemptEpoch.Value > staleLease.AttemptEpoch.Value);

        // Stale worker attempts to commit an outbox event -> MUST be fenced and emit ZERO outbox rows!
        TaskEffects staleEffects = new(
            [], [], [], [],
            [new DomainEventEffect(new EventId(77001), "entity.changed", "{\"tenantId\":\"tenant-r01\",\"src\":\"stale\"}"u8.ToArray(), clock.GetUtcNow())],
            []);
        IReadOnlyList<CommitItemResult> staleCommit = await bundle.Fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(staleLease.TaskId, staleLease.AttemptEpoch, staleLease.RunGeneration ?? RunGeneration.Initial, new AttemptOutcome(AttemptOutcomeKind.Succeeded, staleEffects))],
            ct);
        Assert.False(staleCommit[0].Committed);
        Assert.Null(await bundle.Outbox.GetEventAsync(new EventId(77001), ct));

        // Fresh worker commits valid outbox event -> MUST persist atomically.
        TaskEffects freshEffects = new(
            [], [], [], [],
            [new DomainEventEffect(new EventId(77002), "entity.changed", "{\"tenantId\":\"tenant-r01\",\"src\":\"fresh\"}"u8.ToArray(), clock.GetUtcNow())],
            []);
        IReadOnlyList<CommitItemResult> freshCommit = await bundle.Fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(activeLease.TaskId, activeLease.AttemptEpoch, activeLease.RunGeneration ?? RunGeneration.Initial, new AttemptOutcome(AttemptOutcomeKind.Succeeded, freshEffects))],
            ct);
        Assert.True(freshCommit[0].Committed);
        Assert.NotNull(await bundle.Outbox.GetEventAsync(new EventId(77002), ct));

        using WebhookDeliveryTransport transport = new(options: new WebhookTransportOptions
        {
            RequestTimeout = TimeSpan.FromSeconds(2),
            SecurityPolicy = new WebhookSecurityPolicy
            {
                AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
            },
        });
        OutboxDispatcher dispatcher = new(bundle.Outbox, bundle.Subscriptions, [transport], new OutboxDispatcherOptions
        {
            MaxAttempts = 3,
            BaseRetryDelay = TimeSpan.FromMilliseconds(10),
            MaxRetryDelay = TimeSpan.FromMilliseconds(20),
            MaxJitter = TimeSpan.FromMilliseconds(2),
            TimeProvider = clock,
        });
        InboxProcessor inbox = new(bundle.Inbox);

        // Simulate lost delivery receipt: receiver gets payload #1, returns 500 -> dispatcher retries -> receiver gets payload #2.
        OutboxEventRecord committedEv = (await bundle.Outbox.GetEventAsync(new EventId(77002), ct))!;
        clock.SetUtcNow(committedEv.AvailableAtUtc.AddSeconds(1));
        server.Stats.ConfigureWebhookReceiver(secret: secret, confirmLossNextCount: 1);
        OutboxDispatchSummary s1 = await dispatcher.DispatchDueOnceAsync(ct);
        Assert.Equal(1, s1.Retrying);

        OutboxEventRecord retryEv = (await bundle.Outbox.GetEventAsync(new EventId(77002), ct))!;
        clock.SetUtcNow(retryEv.AvailableAtUtc.AddSeconds(1));
        if (backend == StoreBackend.PostgreSql)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(40), ct);
        }

        OutboxDispatchSummary s2 = await dispatcher.DispatchDueOnceAsync(ct);
        Assert.Equal(1, s2.Succeeded);

        RecordedWebhookDelivery[] deliveries = server.Stats.WebhookDeliveries
            .Where(static d => d.EventId == "77002")
            .ToArray();
        Assert.Equal(2, deliveries.Length);
        Assert.DoesNotContain(server.Stats.WebhookDeliveries, static d => d.EventId == "77001");

        int sideEffects = 0;
        foreach (RecordedWebhookDelivery d in deliveries)
        {
            await inbox.ProcessAsync("r01-consumer", new EventId(long.Parse(d.EventId)), _ =>
            {
                sideEffects++;
                return ValueTask.CompletedTask;
            }, ct);
        }

        Assert.Equal(1, sideEffects);
    }

    private static TaskSpec BuildTaskSpec(
        TenantId tenant,
        SolutionId solution,
        SpiderId spider,
        SpiderVersionId version,
        string businessKey,
        int maxAttempts = 3) =>
        new(
            TaskKind.Operation,
            spider,
            version,
            "op.work",
            "v1",
            Encoding.UTF8.GetBytes($"{{\"bk\":\"{businessKey}\"}}"),
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: businessKey,
            tenantId: tenant,
            solutionId: solution,
            sourceId: "src-test",
            authorizationScope: "default",
            dedupPolicy: DedupPolicy.Default,
            retryPolicy: new RetryPolicy(maxAttempts, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(1), 1.0, false));

    private static async ValueTask<long> ReadTaskTableScansAsync(NpgsqlConnection conn, CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT COALESCE(seq_scan, 0) + COALESCE(idx_scan, 0)
            FROM pg_stat_user_tables
            WHERE schemaname = 'runtime' AND relname = 'task';
            """, conn);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return scalar is null or DBNull ? 0L : Convert.ToInt64(scalar);
    }
}
