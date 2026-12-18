using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Storage.Local;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Fault;

public sealed class L3BlockFaultAndConcurrencyTests
{
    private static readonly SpiderVersionId TestVersion = new("Fault.L3", "1.0.0", "sha256:l3");

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task R11_Unsealed_And_Uncommitted_Orphan_Segments_Are_Never_Acknowledged_And_Cleaned_By_GC(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset now = DateTimeOffset.UtcNow;
        TestClock clock = new(now);

        await using L3FaultFixture fixture = await L3FaultFixture.CreateAsync(backend, clock, ct);

        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId("t-r11"), new SolutionId("sol-1"), new SpiderId("sp-l3"), TestVersion),
            ct);

        // 1. Half-written unsealed .seg.tmp -> RecoverManifestAsync returns null, 0 phantom tasks (§15.7)
        SegmentId unsealedId = new(7001);
        await fixture.SegmentStore.AppendAsync(unsealedId, new byte[256], ct);
        Assert.Null(await fixture.SegmentStore.RecoverManifestAsync(unsealedId, ct));
        RunProgressSnapshot progressAfterHalf = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(0, progressAfterHalf.Unexpanded);

        // 2. Sealed L3 segment persisted before L2 RegisterSegmentAndBlockAsync crash -> 0 L2 rows, GC sweeps orphan after grace period
        SegmentId orphanSegId = new(7002);
        List<TaskSpec> tasks = BuildSkuBatch(100, startId: 1);
        using MemoryStream segMs = new();
        WrittenL3Segment written = await L3SegmentWriter.WritePackedSpecAsync(orphanSegId, 0, tasks, segMs, run.RunId, ct: ct);
        segMs.Position = 0;
        SegmentManifest sealedManifest = await L3SegmentWriter.WriteToSegmentStoreAsync(
            fixture.SegmentStore, orphanSegId, tasks.Count, segMs, publishManifest: true, ct);

        fixture.SetBeforeCommitHook(stage =>
            stage == "RegisterSegmentAndBlock"
                ? throw new IOException("Simulated crash before L2 manifest commit.")
                : ValueTask.CompletedTask);

        RegisterBlockRequest regReq = new(
            new BlockId(9002),
            run.RunId,
            PartitionId: 0,
            orphanSegId,
            L3TaskLayoutKind.PackedSpecBlock,
            0,
            tasks.Count,
            Priority: 5,
            DueAtUtc: null,
            sealedManifest.Checksum,
            "local-seg",
            LocalSegmentStore.GetSegmentObjectKey(orphanSegId),
            L3SegmentFormat.FormatVersion,
            sealedManifest.ByteLength,
            sealedManifest.SealedAtUtc);

        await Assert.ThrowsAsync<IOException>(() => fixture.BlockStore.RegisterSegmentAndBlockAsync(regReq, ct).AsTask());

        Assert.Null(await fixture.BlockStore.GetBlockAsync(new BlockId(9002), ct));
        Assert.Null(await fixture.BlockStore.GetSegmentManifestAsync(orphanSegId, ct));
        Assert.Equal(0, (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!.Unexpanded);

        // Advance clock past grace period -> orphan GC sweeps unsealed & uncommitted segments!
        clock.Advance(TimeSpan.FromMinutes(30));
        int swept = await fixture.SegmentStore.CleanupOrphanStagingAsync(
            TimeSpan.FromMinutes(5),
            committedSegments: new HashSet<SegmentId>(),
            ct);
        Assert.True(swept >= 2, $"Expected >= 2 orphan files cleaned, got {swept}.");

        // Retry after clearing fault hook succeeds idempotently (R11)
        fixture.SetBeforeCommitHook(null);
        segMs.Position = 0;
        await L3SegmentWriter.WriteToSegmentStoreAsync(fixture.SegmentStore, orphanSegId, tasks.Count, segMs, publishManifest: true, ct);
        await fixture.BlockStore.RegisterSegmentAndBlockAsync(regReq, ct);
        await fixture.BlockStore.RegisterSegmentAndBlockAsync(regReq, ct); // Idempotent retry

        RunProgressSnapshot afterRetry = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(100, afterRetry.Unexpanded);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task R11_Mid_Expansion_Crash_Rolls_Back_Cursor_And_Tasks_Together_Retry_Has_Zero_Duplicates_Or_Gaps(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using L3FaultFixture fixture = await L3FaultFixture.CreateAsync(backend, TimeProvider.System, ct);

        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId("t-r11-exp"), new SolutionId("sol-1"), new SpiderId("sp-exp"), TestVersion),
            ct);

        List<TaskSpec> tasks = BuildSkuBatch(50, startId: 1000);
        SegmentId segId = new(7100);
        BlockId blockId = new(9100);

        using MemoryStream segMs = new();
        await L3SegmentWriter.WriteExplicitAsync(segId, 0, tasks, segMs, run.RunId, ct: ct);
        segMs.Position = 0;
        SegmentManifest manifest = await L3SegmentWriter.WriteToSegmentStoreAsync(
            fixture.SegmentStore, segId, tasks.Count, segMs, publishManifest: true, ct);

        await fixture.BlockStore.RegisterSegmentAndBlockAsync(
            new RegisterBlockRequest(
                blockId, run.RunId, 0, segId, L3TaskLayoutKind.ExplicitTask, 0, tasks.Count,
                5, null, manifest.Checksum, "local-seg", LocalSegmentStore.GetSegmentObjectKey(segId),
                L3SegmentFormat.FormatVersion, manifest.ByteLength, manifest.SealedAtUtc),
            ct);

        IL3BlockTaskSource taskSource = fixture.CreateTaskSource();

        // Batch 1 (20 tasks) commits cleanly
        BlockExpansionBatchResult batch1 = await fixture.BlockStore.ExpandNextBatchAsync(run.RunId, blockId, 20, taskSource, ct);
        Assert.Equal(20, batch1.MaterializedCount);
        Assert.Equal(20, batch1.NewCursorOrdinal);

        // Batch 2 crashes right before commit -> cursor MUST stay at 20, materialized tasks MUST stay at 20!
        fixture.SetBeforeCommitHook(stage =>
            stage == "ExpandNextBatch"
                ? throw new IOException("Simulated crash during ExpandNextBatchAsync.")
                : ValueTask.CompletedTask);

        await Assert.ThrowsAsync<IOException>(() =>
            fixture.BlockStore.ExpandNextBatchAsync(run.RunId, blockId, 20, taskSource, ct).AsTask());

        FrontierBlockRecord midBlock = (await fixture.BlockStore.GetBlockAsync(blockId, ct))!;
        Assert.Equal(20, midBlock.CursorOrdinal);
        Assert.Equal(20, midBlock.ExpandedCount);
        Assert.Equal(20, (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!.Admitted);
        Assert.Equal(30, (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!.Unexpanded);

        // Clear hook and finish expansion -> total exactly 50 tasks, 0 duplicates, 0 gaps!
        fixture.SetBeforeCommitHook(null);
        BlockExpansionBatchResult batch2 = await fixture.BlockStore.ExpandNextBatchAsync(run.RunId, blockId, 20, taskSource, ct);
        BlockExpansionBatchResult batch3 = await fixture.BlockStore.ExpandNextBatchAsync(run.RunId, blockId, 20, taskSource, ct);

        Assert.Equal(20, batch2.MaterializedCount);
        Assert.Equal(10, batch3.MaterializedCount);
        Assert.Equal(50, batch3.NewCursorOrdinal);

        RunProgressSnapshot finalSnap = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(50, finalSnap.Admitted);
        Assert.Equal(50, finalSnap.Ready);
        Assert.Equal(0, finalSnap.Unexpanded);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task R18_Concurrent_Expansion_And_Random_Overrides_Match_Row_By_Row_Baseline_100_Percent(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using L3FaultFixture fixture = await L3FaultFixture.CreateAsync(backend, TimeProvider.System, ct);

        const int totalTasks = 300;
        List<TaskSpec> tasks = BuildSkuBatch(totalTasks, startId: 5000);

        // Deterministic override plan: cancel every 7th ordinal, reprioritize every 5th (not cancelled) to priority 99.
        HashSet<long> cancelledOrdinals = [];
        Dictionary<long, int> priorityOverrides = new();
        for (long ord = 0; ord < totalTasks; ord++)
        {
            if (ord % 7 == 0)
            {
                cancelledOrdinals.Add(ord);
            }
            else if (ord % 5 == 0)
            {
                priorityOverrides[ord] = 99;
            }
        }

        // 1. Row-by-row exact baseline Run
        RunRecord baselineRun = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId("t-r18"), new SolutionId("sol-1"), new SpiderId("sp-base"), TestVersion),
            ct);
        List<TaskSubmissionItem> baselineItems = [];
        for (int i = 0; i < totalTasks; i++)
        {
            if (cancelledOrdinals.Contains(i))
            {
                continue;
            }

            TaskSpec s = priorityOverrides.TryGetValue(i, out int prio) ? WithPriority(tasks[i], prio) : tasks[i];
            baselineItems.Add(new TaskSubmissionItem(s, DedupKeyFactory.CreateForTask(baselineRun.RunId, s)));
        }

        await fixture.FrontierStore.SubmitAsync(baselineRun.RunId, baselineItems, ct);
        Dictionary<string, int> baselineActive = await DrainAllReadyTasksAsync(fixture.FrontierStore, baselineRun.RunId, ct);

        // 2. L3 Block Run with concurrent ExpandNextBatchAsync workers + concurrent RecordOrdinalOverrideAsync!
        RunRecord l3Run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId("t-r18"), new SolutionId("sol-1"), new SpiderId("sp-l3"), TestVersion),
            ct);

        SegmentId segId = new(7200);
        BlockId blockId = new(9200);
        using MemoryStream segMs = new();
        await L3SegmentWriter.WritePackedSpecAsync(segId, 0, tasks, segMs, l3Run.RunId, ct: ct);
        segMs.Position = 0;
        SegmentManifest manifest = await L3SegmentWriter.WriteToSegmentStoreAsync(
            fixture.SegmentStore, segId, totalTasks, segMs, publishManifest: true, ct);

        await fixture.BlockStore.RegisterSegmentAndBlockAsync(
            new RegisterBlockRequest(
                blockId, l3Run.RunId, 0, segId, L3TaskLayoutKind.PackedSpecBlock, 0, totalTasks,
                5, null, manifest.Checksum, "local-seg", LocalSegmentStore.GetSegmentObjectKey(segId),
                L3SegmentFormat.FormatVersion, manifest.ByteLength, manifest.SealedAtUtc),
            ct);

        IL3BlockTaskSource taskSource = fixture.CreateTaskSource();

        // Run 4 concurrent expansion loops AND concurrent override writers simultaneously!
        Task overrideTask = Task.Run(async () =>
        {
            for (long ord = 0; ord < totalTasks; ord++)
            {
                if (cancelledOrdinals.Contains(ord))
                {
                    await fixture.BlockStore.RecordOrdinalOverrideAsync(blockId, ord, BlockOverrideKind.Cancel, ct: ct);
                }
                else if (priorityOverrides.TryGetValue(ord, out int prio))
                {
                    await fixture.BlockStore.RecordOrdinalOverrideAsync(blockId, ord, BlockOverrideKind.PriorityOverride, prio, ct);
                }
            }
        }, ct);

        Task[] expanders = Enumerable.Range(0, 4).Select(_ => Task.Run(async () =>
        {
            System.Diagnostics.Stopwatch expandSw = System.Diagnostics.Stopwatch.StartNew();
            bool expandedAll = false;
            long lastCursor = -1;
            while (expandSw.Elapsed < TimeSpan.FromSeconds(60))
            {
                BlockExpansionBatchResult res = await fixture.BlockStore.ExpandNextBatchAsync(l3Run.RunId, blockId, 17, taskSource, ct);
                lastCursor = res.NewCursorOrdinal;
                if (res.NewCursorOrdinal >= totalTasks)
                {
                    expandedAll = true;
                    break;
                }
            }

            Assert.True(
                expandedAll,
                $"L3 expander failed to reach totalTasks={totalTasks} within {expandSw.Elapsed.TotalSeconds:F1}s (LastCursor={lastCursor}).");
        }, ct)).ToArray();

        await Task.WhenAll([overrideTask, .. expanders]);

        // Claim and drain ALL ready tasks from the L3 run and compare exact businessKey + priority set!
        Dictionary<string, int> l3Active = await DrainAllReadyTasksAsync(fixture.FrontierStore, l3Run.RunId, ct);

        Assert.Equal(baselineActive.Count, l3Active.Count);
        foreach ((string bk, int expectedPrio) in baselineActive)
        {
            Assert.True(l3Active.TryGetValue(bk, out int actualPrio), $"Missing businessKey '{bk}' in L3 run.");
            Assert.Equal(expectedPrio, actualPrio);
        }

        RunProgressSnapshot l3Progress = (await fixture.FrontierStore.GetRunProgressAsync(l3Run.RunId, ct))!;
        Assert.Equal(0, l3Progress.Unexpanded);
        Assert.Equal(baselineActive.Count, l3Progress.Succeeded);
    }

    [Theory]
    [InlineData(FaultStoreBackend.Sqlite)]
    [InlineData(FaultStoreBackend.PostgreSql)]
    public async Task R16_Atomic_Manifest_Switch_Defers_Old_Segment_Deletion_Until_Active_Readers_Drain(
        FaultStoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using L3FaultFixture fixture = await L3FaultFixture.CreateAsync(backend, TimeProvider.System, ct);

        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(new TenantId("t-r16"), new SolutionId("sol-1"), new SpiderId("sp-r16"), TestVersion),
            ct);

        List<TaskSpec> tasks = BuildSkuBatch(40, startId: 8000);
        SegmentId oldSegId = new(7300);
        SegmentId migratedSegId = new(7301);
        BlockId blockId = new(9300);

        using MemoryStream segMs = new();
        await L3SegmentWriter.WriteExplicitAsync(oldSegId, 0, tasks, segMs, run.RunId, ct: ct);
        segMs.Position = 0;
        SegmentManifest oldManifest = await L3SegmentWriter.WriteToSegmentStoreAsync(
            fixture.SegmentStore, oldSegId, tasks.Count, segMs, publishManifest: true, ct);

        await fixture.BlockStore.RegisterSegmentAndBlockAsync(
            new RegisterBlockRequest(
                blockId, run.RunId, 0, oldSegId, L3TaskLayoutKind.ExplicitTask, 0, tasks.Count,
                5, null, oldManifest.Checksum, "local-seg", LocalSegmentStore.GetSegmentObjectKey(oldSegId),
                L3SegmentFormat.FormatVersion, oldManifest.ByteLength, oldManifest.SealedAtUtc),
            ct);

        // Active reader acquires read lease pinning Generation 1
        SegmentReadLeaseRecord leaseGen1 = (await fixture.BlockStore.AcquireSegmentReadLeaseAsync(oldSegId, ct))!;
        Assert.Equal(1, leaseGen1.ManifestGeneration);

        // Write & checksum-verify migrated segment into new store object key (migratedSegId)
        segMs.Position = 0;
        SegmentManifest newFileManifest = await L3SegmentWriter.WriteToSegmentStoreAsync(
            fixture.SegmentStore, migratedSegId, tasks.Count, segMs, publishManifest: true, ct);
        Assert.Equal(oldManifest.Checksum, newFileManifest.Checksum);

        // Simulate crash before CAS manifest switch commit -> Generation stays at 1!
        fixture.SetBeforeCommitHook(stage =>
            stage == "SwitchSegmentManifest"
                ? throw new IOException("Simulated crash during SwitchSegmentManifest.")
                : ValueTask.CompletedTask);

        SwitchSegmentManifestRequest switchReq = new(
            oldSegId,
            ExpectedManifestGeneration: 1,
            NewStoreId: "local-seg",
            NewObjectKey: LocalSegmentStore.GetSegmentObjectKey(migratedSegId),
            NewByteLength: newFileManifest.ByteLength,
            NewChecksum: newFileManifest.Checksum,
            NewRecordCount: newFileManifest.RecordCount,
            SealedAtUtc: newFileManifest.SealedAtUtc);

        await Assert.ThrowsAsync<IOException>(() =>
            fixture.BlockStore.SwitchSegmentManifestAtomicallyAsync(switchReq, ct).AsTask());
        Assert.Equal(1, (await fixture.BlockStore.GetSegmentManifestAsync(oldSegId, ct))!.ManifestGeneration);

        // Clear fault hook and perform atomic CAS manifest switch (1 -> 2)
        fixture.SetBeforeCommitHook(null);
        SegmentManifestRecord switched = (await fixture.BlockStore.SwitchSegmentManifestAtomicallyAsync(switchReq, ct))!;
        Assert.Equal(2, switched.ManifestGeneration);
        Assert.Equal(LocalSegmentStore.GetSegmentObjectKey(migratedSegId), switched.ObjectKey);

        // Stale generation CAS is rejected (returns null)
        Assert.Null(await fixture.BlockStore.SwitchSegmentManifestAtomicallyAsync(switchReq, ct));

        // While Generation 1 reader lease is still held, SweepRetiredSegmentsAsync MUST NOT delete old segment!
        List<string> deletedKeys = [];
        int sweptWhileReading = await fixture.BlockStore.SweepRetiredSegmentsAsync(
            (_, key, _) =>
            {
                deletedKeys.Add(key);
                return ValueTask.FromResult(true);
            },
            ct);
        Assert.Equal(0, sweptWhileReading);
        Assert.Empty(deletedKeys);
        Assert.True(File.Exists(Path.Combine(fixture.SegmentRootDir, LocalSegmentStore.GetSegmentObjectKey(oldSegId))));

        // Generation 1 reader can still read its pinned segment intact before releasing!
        L3SegmentReader oldReader = await L3SegmentReader.OpenAsync(
            new SegmentStoreByteRangeSource(fixture.SegmentStore, oldSegId, leaseGen1.ByteLength),
            verifyFullSegmentDigest: true,
            ct);
        Assert.Equal(tasks.Count, oldReader.TotalRecordCount);

        // Release Generation 1 reader lease -> SweepRetiredSegmentsAsync now safely deletes old file!
        await fixture.BlockStore.ReleaseSegmentReadLeaseAsync(leaseGen1.LeaseId, ct);
        int sweptAfterDrain = await fixture.BlockStore.SweepRetiredSegmentsAsync(
            async (_, key, token) =>
            {
                deletedKeys.Add(key);
                await fixture.SegmentStore.DeleteSegmentAsync(oldSegId, token).ConfigureAwait(false);
                return true;
            },
            ct);
        Assert.Equal(1, sweptAfterDrain);
        Assert.Single(deletedKeys, LocalSegmentStore.GetSegmentObjectKey(oldSegId));
        Assert.False(File.Exists(Path.Combine(fixture.SegmentRootDir, LocalSegmentStore.GetSegmentObjectKey(oldSegId))));

        // New readers see Generation 2 and expand cleanly!
        SegmentReadLeaseRecord leaseGen2 = (await fixture.BlockStore.AcquireSegmentReadLeaseAsync(oldSegId, ct))!;
        Assert.Equal(2, leaseGen2.ManifestGeneration);
        Assert.Equal(LocalSegmentStore.GetSegmentObjectKey(migratedSegId), leaseGen2.ObjectKey);
        await fixture.BlockStore.ReleaseSegmentReadLeaseAsync(leaseGen2.LeaseId, ct);
    }

    private static async Task<Dictionary<string, int>> DrainAllReadyTasksAsync(
        IFrontierStore frontier,
        RunId runId,
        CancellationToken ct)
    {
        Dictionary<string, int> drained = new(StringComparer.Ordinal);
        WorkerIdentity worker = new(new WorkerId("drain-w"), 1);

        int iterations = 0;
        const int maxIterations = 10_000;
        while (iterations < maxIterations)
        {
            iterations++;
            IReadOnlyList<LeasedTask> claimed = await frontier.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker, 64),
                TimeSpan.FromSeconds(30),
                ct);
            if (claimed.Count == 0)
            {
                break;
            }

            List<CommitBatchItem> commits = [];
            foreach (LeasedTask t in claimed)
            {
                if (t.Spec.BusinessKey is not null)
                {
                    drained[t.Spec.BusinessKey] = t.Spec.Priority;
                }

                commits.Add(new CommitBatchItem(
                    t.TaskId,
                    t.AttemptEpoch,
                    RunGeneration.Initial,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [new ResultEffect("schema.v1", Encoding.UTF8.GetBytes($"{{\"bk\":\"{t.Spec.BusinessKey}\"}}"), t.Spec.BusinessKey, $"res-{t.TaskId.Value}")],
                            [], [], [], [], []))));
            }

            IReadOnlyList<CommitItemResult> results = await frontier.CommitBatchAsync(commits, ct);
            Assert.All(results, static r => Assert.True(r.Committed));
        }

        Assert.True(iterations < maxIterations, $"DrainAllReadyTasksAsync exceeded {maxIterations} claim iterations.");

        return drained;
    }

    private static List<TaskSpec> BuildSkuBatch(int count, long startId)
    {
        List<TaskSpec> list = new(count);
        RequestTarget target = new("src-l3", new Uri("https://example.invalid"), "scope-l3");
        for (int i = 0; i < count; i++)
        {
            long id = startId + i;
            RequestSpec req = new("GET", new Uri($"https://example.invalid/sku/{id}"), target, responseMode: ResponseMode.Buffer);
            list.Add(new TaskSpec(
                TaskKind.Handler,
                new SpiderId("sp-l3"),
                TestVersion,
                "Op.L3",
                "schema.v1",
                Encoding.UTF8.GetBytes($"{{\"id\":{id}}}"),
                null,
                req,
                $"SKU-{id}",
                new TenantId("t-l3"),
                new SolutionId("sol-1"),
                "src-l3",
                "scope-l3",
                priority: 5));
        }

        return list;
    }

    private static TaskSpec WithPriority(TaskSpec spec, int newPriority) =>
        new(
            spec.Kind, spec.SpiderId, spec.SpiderVersion, spec.TargetName, spec.SchemaId,
            spec.InputUtf8Json, spec.LargeInputRef, spec.DeclarativeRequest, spec.BusinessKey,
            spec.TenantId, spec.SolutionId, spec.SourceId, spec.AuthorizationScope,
            spec.SessionAffinityKey, newPriority, spec.DueAtUtc, spec.DeadlineUtc,
            spec.DedupPolicy, spec.RetryPolicy, spec.ParentTaskId);

    private sealed class TestClock(DateTimeOffset utcNow) : TimeProvider
    {
        private DateTimeOffset _now = utcNow;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class L3FaultFixture : IAsyncDisposable
    {
        private readonly FaultStoreBackend _backend;
        private readonly string _rootDir;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDbName;
        private readonly SqliteFrontierStore? _sqliteStore;
        private readonly PostgresFrontierStore? _postgresStore;
        private readonly SqliteFrontierStoreOptions? _sqliteOpts;
        private readonly PostgresFrontierStoreOptions? _pgOpts;

        private L3FaultFixture(
            FaultStoreBackend backend,
            string rootDir,
            LocalSegmentStore segmentStore,
            SqliteFrontierStore? sqliteStore,
            PostgresFrontierStore? postgresStore,
            SqliteFrontierStoreOptions? sqliteOpts,
            PostgresFrontierStoreOptions? pgOpts,
            string? pgAdminConn,
            string? pgDbName)
        {
            _backend = backend;
            _rootDir = rootDir;
            SegmentStore = segmentStore;
            _sqliteStore = sqliteStore;
            _postgresStore = postgresStore;
            _sqliteOpts = sqliteOpts;
            _pgOpts = pgOpts;
            _pgAdminConn = pgAdminConn;
            _pgDbName = pgDbName;
        }

        public LocalSegmentStore SegmentStore { get; }
        public string SegmentRootDir => SegmentStore.RootPath;
        public IFrontierStore FrontierStore => _backend == FaultStoreBackend.Sqlite ? _sqliteStore! : _postgresStore!;
        public IRunStore RunStore => _backend == FaultStoreBackend.Sqlite ? _sqliteStore! : _postgresStore!;
        public IL3BlockStore BlockStore => _backend == FaultStoreBackend.Sqlite ? _sqliteStore! : _postgresStore!;

        public IL3BlockTaskSource CreateTaskSource() =>
            new SegmentStoreL3BlockTaskSource(
                (manifest, _) =>
                {
                    // Parse segment id from key "segments/seg-{id}.seg" so migrated keys resolve accurately.
                    string fileName = Path.GetFileNameWithoutExtension(manifest.ObjectKey);
                    SegmentId physicalSegId = fileName.StartsWith("seg-", StringComparison.Ordinal) &&
                        long.TryParse(fileName[4..], out long parsedId)
                        ? new SegmentId(parsedId)
                        : manifest.SegmentId;

                    return ValueTask.FromResult<IL3ByteRangeSource>(
                        new SegmentStoreByteRangeSource(SegmentStore, physicalSegId, manifest.ByteLength));
                },
                verifyDigestOnOpen: false);

        public void SetBeforeCommitHook(Func<string, ValueTask>? hook)
        {
            if (_sqliteOpts is not null)
            {
                _sqliteOpts.BeforeCommitHook = hook;
            }

            if (_pgOpts is not null)
            {
                _pgOpts.BeforeCommitHook = hook;
            }
        }

        public static async ValueTask<L3FaultFixture> CreateAsync(
            FaultStoreBackend backend,
            TimeProvider timeProvider,
            CancellationToken ct)
        {
            string rootDir = Path.Combine(Path.GetTempPath(), $"maguire_l3_fault_{Guid.NewGuid():N}");
            Directory.CreateDirectory(rootDir);
            LocalSegmentStore segmentStore = new(new LocalSegmentStoreOptions
            {
                RootDirectory = Path.Combine(rootDir, "l3-segments"),
                TimeProvider = timeProvider,
            });

            if (backend == FaultStoreBackend.Sqlite)
            {
                string connStr = $"Data Source={Path.Combine(rootDir, "l3.db")};Mode=ReadWriteCreate;Cache=Shared";
                SqliteFrontierStoreOptions opts = new() { PartitionCount = 1, TimeProvider = timeProvider };
                SqliteFrontierStore store = new(connStr, opts);
                await store.InitializeAsync(ct).ConfigureAwait(false);
                return new L3FaultFixture(backend, rootDir, segmentStore, store, null, opts, null, null, null);
            }
            else
            {
                string adminConn = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
                    ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
                string dbName = $"maguire_test_{Guid.NewGuid():N}"[..25];

                await using (NpgsqlConnection admin = new(adminConn))
                {
                    await admin.OpenAsync(ct).ConfigureAwait(false);
                    await using NpgsqlCommand cmd = new($"""CREATE DATABASE "{dbName}";""", admin);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                NpgsqlConnectionStringBuilder csb = new(adminConn) { Database = dbName };
                PostgresFrontierStoreOptions opts = new() { PartitionCount = 1 };
                PostgresFrontierStore store = new(csb.ConnectionString, opts);
                await store.InitializeAsync(ct).ConfigureAwait(false);
                return new L3FaultFixture(backend, rootDir, segmentStore, null, store, null, opts, adminConn, dbName);
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_sqliteStore is not null)
            {
                await _sqliteStore.DisposeAsync().ConfigureAwait(false);
            }

            if (_postgresStore is not null)
            {
                await _postgresStore.DisposeAsync().ConfigureAwait(false);
            }

            SegmentStore.Dispose();

            if (_pgAdminConn is not null && _pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await using NpgsqlConnection admin = new(_pgAdminConn);
                await admin.OpenAsync().ConfigureAwait(false);
                await using NpgsqlCommand cmd = new($"""DROP DATABASE IF EXISTS "{_pgDbName}" WITH (FORCE);""", admin);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
            }

            SqliteConnection.ClearAllPools();
            try
            {
                if (Directory.Exists(_rootDir))
                {
                    Directory.Delete(_rootDir, recursive: true);
                }
            }
            catch
            {
            }
        }
    }
}
