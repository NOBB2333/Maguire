using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Hosting.Api;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Scheduling;
using Maguire.Sdk.Client;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Api;

public sealed class Phase1EnterpriseTelemetryAndSdkParityTests
{
    public enum BackendKind
    {
        Sqlite,
        PostgreSql,
    }

    private const string AdminToken = "p1-admin-token";
    private const string TenantAToken = "p1-tenant-a-token";
    private const string TenantBToken = "p1-tenant-b-token";

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task P1_01_SchemaV12_Capabilities_AndAttemptPhaseTimings_DirectAndGrpcRoundTrip(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Assert.Equal(14, PostgresDatabaseMigrator.CurrentSchemaVersion);
        Assert.Equal(14, SqliteDatabaseMigrator.CurrentSchemaVersion);

        await using Phase1Fixture fixture = await Phase1Fixture.CreateAsync(backend, MaguireHostRole.All, ct);

        JsonElement caps = await fixture.AdminClient.GetCapabilitiesAsync(ct);
        Assert.Equal(14, caps.GetProperty("schemaVersion").GetInt32());
        string[] features = caps.GetProperty("features").EnumerateArray().Select(static e => e.GetString()!).ToArray();
        Assert.Contains("attempt-phase-timings", features);
        Assert.Contains("wait-age-histogram", features);
        Assert.Contains("prometheus-histograms", features);
        Assert.Contains("cluster-plugins-matrix", features);
        Assert.Contains("outputs-summary", features);
        Assert.Contains("outbox-dlq", features);
        Assert.Contains("plan-manual-trigger", features);

        TenantId tenantA = new("tenant-a");
        SolutionId sol = new("sol-1");
        SpiderId spider = new("phase1-spider");
        SpiderVersionId version = new("phase1.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000011");

        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantA, sol, spider, version, SourceKind: "Api"),
            ct);

        IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [
                new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "bk-direct"), MakeDedupKey(tenantA, run.RunId, "dk-direct")),
                new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "bk-grpc"), MakeDedupKey(tenantA, run.RunId, "dk-grpc")),
            ],
            ct);
        Assert.Equal(2, receipts.Count);

        // Backdate available_at by 1.5s so queue_wait_ms is deterministically > 1000ms.
        DateTimeOffset backdated = DateTimeOffset.UtcNow.AddMilliseconds(-1500);
        await fixture.SetTaskAvailabilityAsync(receipts[0].TaskId, TaskState.Ready, backdated, backdated, ct);
        await fixture.SetTaskAvailabilityAsync(receipts[1].TaskId, TaskState.Ready, backdated, backdated, ct);

        WorkerIdentity worker = new(new WorkerId("w-phase1"), 1);
        await fixture.Coordinator.RegisterWorkerAsync(worker, [version], ct);
        PartitionOwnership? lease = await fixture.Coordinator.AcquirePartitionAsync(new PartitionId(0), worker, TimeSpan.FromSeconds(30), ct);
        Assert.NotNull(lease);

        IReadOnlyList<LeasedTask> claimed = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), worker, 2, RunId: run.RunId),
            TimeSpan.FromSeconds(30),
            ct);
        Assert.Equal(2, claimed.Count);

        LeasedTask directTask = claimed.Single(t => t.TaskId == receipts[0].TaskId);
        LeasedTask grpcTask = claimed.Single(t => t.TaskId == receipts[1].TaskId);

        // 1. Direct FrontierStore commit with all 9 phase timing fields
        AttemptPhaseTimings directTimings = new(
            QueueWaitMs: null,
            QuotaWaitMs: 11.25,
            HttpMs: 42.5,
            PlaywrightMs: 120.75,
            DownloadMs: 15.0,
            ParseMs: 8.5,
            CommitMs: 4.25,
            HttpStatusCode: 200,
            ResponseBytes: 4096);

        IReadOnlyList<CommitItemResult> directCommit = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(directTask.TaskId, directTask.AttemptEpoch, directTask.RunGeneration ?? run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty, PhaseTimings: directTimings))],
            ct);
        Assert.True(Assert.Single(directCommit).Committed);

        IReadOnlyList<RemoteTaskAttemptItem> directAttempts = await fixture.TenantAClient.GetTaskAttemptsAsync(directTask.TaskId, ct);
        RemoteTaskAttemptItem directAttempt = Assert.Single(directAttempts);
        Assert.NotNull(directAttempt.QueueWaitMs);
        Assert.True(directAttempt.QueueWaitMs >= 1000.0, $"QueueWaitMs={directAttempt.QueueWaitMs}");
        Assert.Equal(11.25, directAttempt.QuotaWaitMs);
        Assert.Equal(42.5, directAttempt.HttpMs);
        Assert.Equal(120.75, directAttempt.PlaywrightMs);
        Assert.Equal(15.0, directAttempt.DownloadMs);
        Assert.Equal(8.5, directAttempt.ParseMs);
        Assert.Equal(4.25, directAttempt.CommitMs);
        Assert.Equal(200, directAttempt.HttpStatusCode);
        Assert.Equal(4096L, directAttempt.ResponseBytes);

        // 2. gRPC CommitBatch round-trip carrying additive proto fields 15..23
        using GrpcClusterClient grpcClient = new(new GrpcClusterClientOptions
        {
            BaseAddress = new Uri(fixture.GrpcUrl),
            BearerToken = AdminToken,
        });

        AttemptPhaseTimings grpcTimings = new(
            QueueWaitMs: null,
            QuotaWaitMs: 7.5,
            HttpMs: 65.0,
            PlaywrightMs: 210.0,
            DownloadMs: 33.25,
            ParseMs: 12.75,
            CommitMs: 6.5,
            HttpStatusCode: 206,
            ResponseBytes: 8192);

        CommitBatchGrpcResult grpcResult = await grpcClient.CommitBatchAsync(
            worker,
            [new CommitBatchItem(grpcTask.TaskId, grpcTask.AttemptEpoch, grpcTask.RunGeneration ?? run.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty, PhaseTimings: grpcTimings))],
            fencedPartitionId: lease.PartitionId,
            fencedOwnerEpoch: lease.OwnerEpoch,
            ct: ct);
        Assert.Single(grpcResult.AcceptedTaskIds);

        IReadOnlyList<RemoteTaskAttemptItem> grpcAttempts = await fixture.TenantAClient.GetTaskAttemptsAsync(grpcTask.TaskId, ct);
        RemoteTaskAttemptItem grpcAttempt = Assert.Single(grpcAttempts);
        Assert.NotNull(grpcAttempt.QueueWaitMs);
        Assert.True(grpcAttempt.QueueWaitMs >= 1000.0, $"QueueWaitMs={grpcAttempt.QueueWaitMs}");
        Assert.Equal(7.5, grpcAttempt.QuotaWaitMs);
        Assert.Equal(65.0, grpcAttempt.HttpMs);
        Assert.Equal(210.0, grpcAttempt.PlaywrightMs);
        Assert.Equal(33.25, grpcAttempt.DownloadMs);
        Assert.Equal(12.75, grpcAttempt.ParseMs);
        Assert.Equal(6.5, grpcAttempt.CommitMs);
        Assert.Equal(206, grpcAttempt.HttpStatusCode);
        Assert.Equal(8192L, grpcAttempt.ResponseBytes);
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task P1_02_WaitAgeHistogram_RunAndCluster_WithTenantIsolation_AndPrometheusBuckets(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using Phase1Fixture fixture = await Phase1Fixture.CreateAsync(backend, MaguireHostRole.All, ct);

        TenantId tenantA = new("tenant-a");
        TenantId tenantB = new("tenant-b");
        SolutionId sol = new("sol-1");
        SpiderId spider = new("wait-spider");
        SpiderVersionId version = new("wait.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000012");

        RunRecord runA = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantA, sol, spider, version), ct);
        RunRecord runCancelled = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantA, sol, spider, version), ct);
        RunRecord runB = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantB, sol, spider, version), ct);

        // 7 tasks on runA: 6 waiting across all 6 buckets (4 Ready, 2 RetryWait) + 1 Running (excluded).
        TaskSubmissionItem[] itemsA = Enumerable.Range(0, 7)
            .Select(i => new TaskSubmissionItem(
                MakeTaskSpec(tenantA, sol, spider, version, $"bk-a-{i}"),
                MakeDedupKey(tenantA, runA.RunId, $"dk-a-{i}")))
            .ToArray();
        IReadOnlyList<TaskSubmissionReceipt> receiptsA = await fixture.FrontierStore.SubmitAsync(runA.RunId, itemsA, ct);

        DateTimeOffset now = DateTimeOffset.UtcNow;
        await fixture.SetTaskAvailabilityAsync(receiptsA[0].TaskId, TaskState.Ready, now.AddMilliseconds(-200), now, ct);      // <1s
        await fixture.SetTaskAvailabilityAsync(receiptsA[1].TaskId, TaskState.Ready, now.AddSeconds(-2.5), now, ct);           // 1-5s
        await fixture.SetTaskAvailabilityAsync(receiptsA[2].TaskId, TaskState.RetryWait, now.AddSeconds(-12), now.AddSeconds(-12), ct); // 5-30s
        await fixture.SetTaskAvailabilityAsync(receiptsA[3].TaskId, TaskState.Ready, now.AddSeconds(-60), now, ct);            // 30s-2m
        await fixture.SetTaskAvailabilityAsync(receiptsA[4].TaskId, TaskState.RetryWait, now.AddSeconds(-240), now.AddSeconds(-240), ct); // 2-10m
        await fixture.SetTaskAvailabilityAsync(receiptsA[5].TaskId, TaskState.Ready, now.AddSeconds(-900), now, ct);           // >10m
        await fixture.SetTaskAvailabilityAsync(receiptsA[6].TaskId, TaskState.Running, now.AddSeconds(-1200), now, ct);        // Excluded

        // Cancelled run task MUST be excluded from cluster wait-age histogram
        await fixture.FrontierStore.SubmitAsync(
            runCancelled.RunId,
            [new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "bk-canc"), MakeDedupKey(tenantA, runCancelled.RunId, "dk-canc"))],
            ct);
        await fixture.RunStore.CancelRunAsync(runCancelled.RunId, ct: ct);

        // Tenant B task (in >10m bucket)
        IReadOnlyList<TaskSubmissionReceipt> receiptsB = await fixture.FrontierStore.SubmitAsync(
            runB.RunId,
            [new TaskSubmissionItem(MakeTaskSpec(tenantB, sol, spider, version, "bk-b-0"), MakeDedupKey(tenantB, runB.RunId, "dk-b-0"))],
            ct);
        await fixture.SetTaskAvailabilityAsync(receiptsB[0].TaskId, TaskState.Ready, now.AddSeconds(-1500), now, ct);

        RemoteWaitAgeHistogram runHist = await fixture.TenantAClient.GetRunWaitAgeHistogramAsync(runA.RunId, ct);
        Assert.Equal(runA.RunId.ToString(), runHist.RunId);
        Assert.Equal(6, runHist.TotalWaiting);
        Assert.Equal(4, runHist.ReadyCount);
        Assert.Equal(2, runHist.RetryWaitCount);
        Assert.NotNull(runHist.OldestWaitingMs);
        Assert.True(runHist.OldestWaitingMs >= 850_000.0, $"OldestWaitingMs={runHist.OldestWaitingMs}");
        Assert.Equal(6, runHist.Buckets.Count);
        Assert.Equal(["<1s", "1-5s", "5-30s", "30s-2m", "2-10m", ">10m"], runHist.Buckets.Select(static b => b.Label).ToArray());
        Assert.All(runHist.Buckets, static b => Assert.Equal(1, b.Count));
        Assert.Equal(1, runHist.Buckets[2].RetryWaitCount);
        Assert.Equal(1, runHist.Buckets[4].RetryWaitCount);

        // Cross-tenant isolation on run histogram -> 403
        MaguireApiException forbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.GetRunWaitAgeHistogramAsync(runA.RunId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);

        // Cluster histogram: Tenant A sees only its 6 active waiting tasks (cancelled excluded); Admin sees 7 (Tenant A + Tenant B).
        RemoteWaitAgeHistogram tenantACluster = await fixture.TenantAClient.GetClusterWaitAgeHistogramAsync(ct: ct);
        Assert.Null(tenantACluster.RunId);
        Assert.Equal(6, tenantACluster.TotalWaiting);

        RemoteWaitAgeHistogram adminCluster = await fixture.AdminClient.GetClusterWaitAgeHistogramAsync(ct: ct);
        Assert.Equal(7, adminCluster.TotalWaiting);
        Assert.Equal(2, adminCluster.Buckets.Single(b => b.Label == ">10m").Count);

        // Prometheus /metrics emits histogram TYPE + _bucket + +Inf series
        using HttpClient http = new() { BaseAddress = new Uri(fixture.BaseUrl) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", AdminToken);
        string metricsText = await http.GetStringAsync("/metrics", ct);
        Assert.Contains("# TYPE maguire_executions_duration_ms histogram", metricsText, StringComparison.Ordinal);
        Assert.Contains("# TYPE maguire_admission_wait_ms histogram", metricsText, StringComparison.Ordinal);
        Assert.Contains("maguire_executions_duration_ms_bucket{", metricsText, StringComparison.Ordinal);
        Assert.Contains("le=\"+Inf\"}", metricsText, StringComparison.Ordinal);
        Assert.Contains("maguire_admission_wait_ms_bucket{", metricsText, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task P1_03_SplitApiNode_AggregatesClusterWorkerResources_AndClusterPluginsMatrix(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        // Split API role: no local worker executing -> must aggregate from cluster worker telemetry!
        await using Phase1Fixture fixture = await Phase1Fixture.CreateAsync(backend, MaguireHostRole.Api, ct);

        SpiderVersionId v1 = new("matrix.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000100");
        SpiderVersionId v2 = new("matrix.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000110");

        await fixture.PluginRegistryStore.RegisterVersionAsync(
            new PluginVersionRegistration(v1, "1.0.0", "Matrix.dll", "Matrix.Entry", "{}", "/staged/v1", [new SpiderId("matrix-spider")], InitialState: PluginLifecycleState.Active),
            ct);
        await fixture.PluginRegistryStore.RegisterVersionAsync(
            new PluginVersionRegistration(v2, "1.1.0", "Matrix.dll", "Matrix.Entry", "{}", "/staged/v2", [new SpiderId("matrix-spider")], InitialState: PluginLifecycleState.Validated),
            ct);

        WorkerIdentity w1 = new(new WorkerId("w-agg-1"), 1);
        WorkerIdentity w2 = new(new WorkerId("w-agg-2"), 1);
        WorkerIdentity w3 = new(new WorkerId("w-agg-3"), 1);
        await fixture.Coordinator.RegisterWorkerAsync(w1, [v1], ct);
        await fixture.Coordinator.RegisterWorkerAsync(w2, [v1, v2], ct);
        await fixture.Coordinator.RegisterWorkerAsync(w3, [v1], ct);

        DateTimeOffset now = DateTimeOffset.UtcNow;
        WorkerTelemetryReport r1 = new(
            w1.WorkerId,
            w1.Incarnation,
            TelemetrySequence: 5,
            now,
            [],
            [new WorkerPluginStatusRecord("matrix.pkg", "1.0.0", v1.ContentHash, ["matrix-spider"], PluginLifecycleState.Loaded, null, now)],
            ActiveBrowserSessions: 2,
            ActiveDownloads: 1,
            ProcessSample: new ProcessResourceSample(now, 100_000_000, 15.0, 4, 40_000_000, 80_000_000, 1, 0, 0, false, CgroupMemoryBytes: 300_000_000, CgroupMemoryLimitBytes: 1_000_000_000, ChildProcessTreeRssBytes: 90_000_000),
            HttpInUse: 4,
            BrowserSlotsInUse: 2,
            BrowserActiveSessions: 2,
            BrowserProcessCount: 1,
            BrowserCrashRestartCount: 1,
            DownloadsInUse: 1,
            CurrentWorkerBufferedBytes: 1_048_576,
            MaxBufferedBytesPerWorker: 16_777_216,
            HttpWaiters: new WaiterMetricsSnapshot(1, 10, 50.0, KnownWaitCondition.QuotaConcurrency),
            ByteWaiters: new WaiterMetricsSnapshot(0, 2, 10.0, KnownWaitCondition.BufferedBytes),
            PrimaryWaitCondition: KnownWaitCondition.QuotaConcurrency,
            CgroupMemoryBytes: 300_000_000,
            CgroupMemoryLimitBytes: 1_000_000_000,
            ChildProcessTreeRssBytes: 90_000_000,
            StageSnapshots:
            [
                new StageResourceSnapshot(ResourceStageKind.Browser, 4, 2, 2, new WaiterMetricsSnapshot(0, 1, 5.0, KnownWaitCondition.StageSlot)),
                new StageResourceSnapshot(ResourceStageKind.FileTransfer, 4, 1, 3, new WaiterMetricsSnapshot(0, 0, 0.0, KnownWaitCondition.None)),
            ]);

        WorkerTelemetryReport r2 = new(
            w2.WorkerId,
            w2.Incarnation,
            TelemetrySequence: 5,
            now,
            [],
            [
                new WorkerPluginStatusRecord("matrix.pkg", "1.0.0", v1.ContentHash, ["matrix-spider"], PluginLifecycleState.Loaded, null, now),
                new WorkerPluginStatusRecord("matrix.pkg", "1.1.0", v2.ContentHash, ["matrix-spider"], PluginLifecycleState.LoadFailed, "Missing native dep", now),
            ],
            ActiveBrowserSessions: 3,
            ActiveDownloads: 2,
            ProcessSample: new ProcessResourceSample(now, 120_000_000, 20.0, 4, 50_000_000, 90_000_000, 2, 0, 0, false, CgroupMemoryBytes: 400_000_000, CgroupMemoryLimitBytes: 1_000_000_000, ChildProcessTreeRssBytes: 110_000_000),
            HttpInUse: 6,
            BrowserSlotsInUse: 3,
            BrowserActiveSessions: 3,
            BrowserProcessCount: 2,
            BrowserCrashRestartCount: 3,
            DownloadsInUse: 2,
            CurrentWorkerBufferedBytes: 2_097_152,
            MaxBufferedBytesPerWorker: 16_777_216,
            HttpWaiters: new WaiterMetricsSnapshot(2, 20, 75.0, KnownWaitCondition.QuotaConcurrency),
            ByteWaiters: new WaiterMetricsSnapshot(1, 4, 25.0, KnownWaitCondition.BufferedBytes),
            PrimaryWaitCondition: KnownWaitCondition.BufferedBytes,
            CgroupMemoryBytes: 400_000_000,
            CgroupMemoryLimitBytes: 1_000_000_000,
            ChildProcessTreeRssBytes: 110_000_000,
            StageSnapshots:
            [
                new StageResourceSnapshot(ResourceStageKind.Browser, 4, 3, 1, new WaiterMetricsSnapshot(1, 2, 15.0, KnownWaitCondition.StageSlot)),
                new StageResourceSnapshot(ResourceStageKind.FileTransfer, 4, 2, 2, new WaiterMetricsSnapshot(0, 0, 0.0, KnownWaitCondition.None)),
            ]);

        WorkerTelemetryReport r3 = new(
            w3.WorkerId,
            w3.Incarnation,
            TelemetrySequence: 5,
            now,
            [],
            [new WorkerPluginStatusRecord("matrix.pkg", "1.0.0", v1.ContentHash, ["matrix-spider"], PluginLifecycleState.Loaded, null, now)],
            ActiveBrowserSessions: 1,
            ActiveDownloads: 1,
            HttpInUse: 5,
            BrowserSlotsInUse: 1,
            BrowserActiveSessions: 1,
            BrowserProcessCount: 1,
            BrowserCrashRestartCount: 0,
            DownloadsInUse: 1,
            CurrentWorkerBufferedBytes: 500_000,
            MaxBufferedBytesPerWorker: 16_777_216,
            CgroupMemoryBytes: 200_000_000,
            CgroupMemoryLimitBytes: 1_000_000_000,
            ChildProcessTreeRssBytes: 50_000_000);

        Assert.True(await fixture.Coordinator.ReportWorkerTelemetryAsync(r1, ct));
        Assert.True(await fixture.Coordinator.ReportWorkerTelemetryAsync(r2, ct));
        Assert.True(await fixture.Coordinator.ReportWorkerTelemetryAsync(r3, ct));

        // All 3 workers fresh -> coverage == "complete" and totals equal sum of w1 + w2 + w3
        RemoteResourcesSnapshot freshSnap = await fixture.AdminClient.GetResourcesSnapshotAsync(ct: ct);
        Assert.Equal("complete", freshSnap.Coverage);
        Assert.Equal(15, freshSnap.TotalHttpInUse);
        Assert.Equal(4, freshSnap.TotalBrowserProcessCount);
        Assert.Equal(4, freshSnap.TotalBrowserCrashRestartCount);
        Assert.Equal(4, freshSnap.TotalDownloadsInUse);
        Assert.Equal(3_645_728L, freshSnap.CurrentWorkerBufferedBytes);
        Assert.Equal(900_000_000L, freshSnap.TotalCgroupMemoryBytes);
        Assert.Equal(3_000_000_000L, freshSnap.TotalCgroupMemoryLimitBytes);
        Assert.Equal(250_000_000L, freshSnap.TotalChildProcessTreeRssBytes);
        Assert.NotNull(freshSnap.BrowserSessions);
        Assert.Equal(6, freshSnap.BrowserSessions.ActiveSessionCount);
        Assert.Equal(3, freshSnap.HttpWaiters?.CurrentWaiting);
        Assert.Equal(1, freshSnap.ByteWaiters?.CurrentWaiting);
        Assert.NotNull(freshSnap.Workers);
        Assert.Equal(3, freshSnap.Workers.Count);

        // Worker activity exposes extended telemetry fields
        RemoteWorkerActivityResponse w1Act = (await fixture.AdminClient.GetWorkerActivityAsync("w-agg-1", ct: ct))!;
        Assert.Equal(4, w1Act.HttpInUse);
        Assert.Equal(2, w1Act.BrowserSlotsInUse);
        Assert.Equal(1, w1Act.BrowserProcessCount);
        Assert.Equal(1, w1Act.BrowserCrashRestartCount);
        Assert.Equal(300_000_000L, w1Act.CgroupMemoryBytes);
        Assert.Equal(1_000_000_000L, w1Act.CgroupMemoryLimitBytes);
        Assert.Equal(90_000_000L, w1Act.ChildProcessTreeRssBytes);

        // Mark w3 stale -> coverage becomes "partial" and w3 excluded from active sums (w1 + w2 only)
        await fixture.BackdateWorkerLastSeenAsync("w-agg-3", DateTimeOffset.UtcNow.AddMinutes(-10), ct);
        RemoteResourcesSnapshot partialSnap = await fixture.AdminClient.GetResourcesSnapshotAsync(ct: ct);
        Assert.Equal("partial", partialSnap.Coverage);
        Assert.Equal(10, partialSnap.TotalHttpInUse);
        Assert.Equal(3, partialSnap.TotalBrowserProcessCount);
        Assert.Equal(700_000_000L, partialSnap.TotalCgroupMemoryBytes);
        Assert.Equal(200_000_000L, partialSnap.TotalChildProcessTreeRssBytes);

        // Cluster plugins matrix in a single O(1) call
        RemoteClusterPluginsMatrix matrix = await fixture.AdminClient.GetClusterPluginsMatrixAsync(ct);
        Assert.Equal("partial", matrix.Coverage);
        Assert.Equal(3, matrix.Workers.Count);
        Assert.Equal(2, matrix.Versions.Count);

        RemoteClusterPluginMatrixRow v1Row = Assert.Single(matrix.Versions, r => r.Version == "1.0.0");
        Assert.Equal(2, v1Row.LoadedWorkerCount); // w1 and w2 active; w3 stale -> excluded from fresh counts
        Assert.Equal(0, v1Row.FailedWorkerCount);
        Assert.Equal(3, v1Row.WorkerStates.Count);

        RemoteClusterPluginMatrixRow v2Row = Assert.Single(matrix.Versions, r => r.Version == "1.1.0");
        Assert.Equal(0, v2Row.LoadedWorkerCount);
        Assert.Equal(1, v2Row.FailedWorkerCount);
        Assert.Equal(1, v2Row.MissingWorkerCount); // w1 is fresh and missing v2
        RemoteClusterPluginWorkerCell w2Cell = Assert.Single(v2Row.WorkerStates, c => c.WorkerId == "w-agg-2");
        Assert.Equal("LoadFailed", w2Cell.PluginState);
        Assert.Equal("Missing native dep", w2Cell.SanitizedError);
        RemoteClusterPluginWorkerCell w1Cell = Assert.Single(v2Row.WorkerStates, c => c.WorkerId == "w-agg-1");
        Assert.Equal("NotLoaded", w1Cell.PluginState);

        // Non-admin tenant without spiders:read/cluster:read -> 403
        MaguireApiException matrixForbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.GetClusterPluginsMatrixAsync(ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, matrixForbidden.StatusCode);
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task P1_04_UnifiedOutputsSummary_ResultsAndDeduplicatedAssets_RunAndGlobal(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using Phase1Fixture fixture = await Phase1Fixture.CreateAsync(backend, MaguireHostRole.All, ct);

        TenantId tenantA = new("tenant-a");
        TenantId tenantB = new("tenant-b");
        SolutionId sol = new("sol-1");
        SpiderId spider = new("output-spider");
        SpiderVersionId version = new("out.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000014");

        RunRecord runA = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantA, sol, spider, version), ct);
        RunRecord runB = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantB, sol, spider, version), ct);

        // Commit 3 results across 2 schemas on runA, and 1 result on runB
        await fixture.FrontierStore.SubmitAsync(
            runA.RunId,
            [new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "bk-out-a"), MakeDedupKey(tenantA, runA.RunId, "dk-out-a"))],
            ct);
        LeasedTask taskA = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-out"), 1), 1, RunId: runA.RunId),
            TimeSpan.FromSeconds(30),
            ct));

        byte[] prod1 = Encoding.UTF8.GetBytes("{\"id\":1,\"title\":\"Widget\"}");
        byte[] prod2 = Encoding.UTF8.GetBytes("{\"id\":2,\"title\":\"Gadget\"}");
        byte[] rev1 = Encoding.UTF8.GetBytes("{\"rating\":5}");

        await fixture.FrontierStore.CommitBatchAsync(
            [
                new CommitBatchItem(
                    taskA.TaskId,
                    taskA.AttemptEpoch,
                    taskA.RunGeneration ?? runA.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects(
                            [
                                new ResultEffect("product-v1", prod1),
                                new ResultEffect("product-v1", prod2),
                                new ResultEffect("review-v1", rev1),
                            ],
                            [],
                            [],
                            [],
                            [],
                            []))),
            ],
            ct);

        await fixture.FrontierStore.SubmitAsync(
            runB.RunId,
            [new TaskSubmissionItem(MakeTaskSpec(tenantB, sol, spider, version, "bk-out-b"), MakeDedupKey(tenantB, runB.RunId, "dk-out-b"))],
            ct);
        LeasedTask taskB = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-out"), 1), 1, RunId: runB.RunId),
            TimeSpan.FromSeconds(30),
            ct));
        await fixture.FrontierStore.CommitBatchAsync(
            [
                new CommitBatchItem(
                    taskB.TaskId,
                    taskB.AttemptEpoch,
                    taskB.RunGeneration ?? runB.Generation,
                    new AttemptOutcome(
                        AttemptOutcomeKind.Succeeded,
                        new TaskEffects([new ResultEffect("other-v1", "{\"b\":true}"u8.ToArray())], [], [], [], [], []))),
            ],
            ct);

        // Commit 3 asset references on runA: 2 PDF references sharing 1 deduplicated 1000-byte object + 1 PNG 500-byte object
        byte[] pdfBytes = new byte[1000];
        Array.Fill(pdfBytes, (byte)'P');
        byte[] pngBytes = new byte[500];
        Array.Fill(pngBytes, (byte)'I');

        AssetId pdfId = new(Convert.ToHexStringLower(SHA256.HashData(pdfBytes)));
        AssetId pngId = new(Convert.ToHexStringLower(SHA256.HashData(pngBytes)));

        await fixture.AssetCatalogStore.CommitObjectAndReferenceAsync(
            new AssetCommitRequest(tenantA, pdfId, "local", "assets", $"a/{pdfId.Value}.pdf", pdfBytes.Length, "application/pdf", "https://example.invalid/doc1.pdf", "scope-1", ETag: null, RunId: runA.RunId, TaskId: taskA.TaskId, BusinessKey: "doc-1", FileName: "doc1.pdf"),
            ct);
        await fixture.AssetCatalogStore.CommitObjectAndReferenceAsync(
            new AssetCommitRequest(tenantA, pdfId, "local", "assets", $"a/{pdfId.Value}.pdf", pdfBytes.Length, "application/pdf", "https://example.invalid/doc2.pdf", "scope-1", ETag: null, RunId: runA.RunId, TaskId: taskA.TaskId, BusinessKey: "doc-2", FileName: "doc2.pdf"),
            ct);
        await fixture.AssetCatalogStore.CommitObjectAndReferenceAsync(
            new AssetCommitRequest(tenantA, pngId, "local", "assets", $"a/{pngId.Value}.png", pngBytes.Length, "image/png", "https://example.invalid/img1.png", "scope-1", ETag: null, RunId: runA.RunId, TaskId: taskA.TaskId, BusinessKey: "img-1", FileName: "img1.png"),
            ct);

        RemoteOutputsSummary runSummary = await fixture.TenantAClient.GetRunOutputsSummaryAsync(runA.RunId, ct);
        Assert.Equal(runA.RunId.ToString(), runSummary.RunId);
        Assert.Equal(3, runSummary.ValidRecordCount);
        Assert.True(runSummary.TotalJsonBytes >= prod1.Length + prod2.Length + rev1.Length);
        Assert.Equal(2, runSummary.BySchemaId.Count);
        Assert.Equal(2, Assert.Single(runSummary.BySchemaId, s => s.SchemaId == "product-v1").RecordCount);
        Assert.Equal(1, Assert.Single(runSummary.BySchemaId, s => s.SchemaId == "review-v1").RecordCount);

        Assert.Equal(3, runSummary.FileReferenceCount);
        Assert.Equal(2, runSummary.DistinctObjectCount);
        Assert.Equal(2500L, runSummary.TotalLogicalBytes);
        Assert.Equal(1500L, runSummary.DeduplicatedPhysicalBytes);
        Assert.Equal(1000L, runSummary.DedupSavingsBytes);
        Assert.Equal(2, runSummary.ByContentType.Count);
        RemoteOutputContentTypeSummary pdfCt = Assert.Single(runSummary.ByContentType, c => c.ContentType == "application/pdf");
        Assert.Equal(2, pdfCt.FileReferenceCount);
        Assert.Equal(1, pdfCt.DistinctObjectCount);
        Assert.Equal(2000L, pdfCt.TotalLogicalBytes);
        Assert.Equal(1000L, pdfCt.DeduplicatedPhysicalBytes);

        // Tenant isolation + global aggregation
        MaguireApiException forbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.GetRunOutputsSummaryAsync(runA.RunId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, forbidden.StatusCode);

        RemoteOutputsSummary tenantAGlobal = await fixture.TenantAClient.GetOutputsSummaryAsync(ct: ct);
        Assert.Equal(3, tenantAGlobal.ValidRecordCount);
        Assert.Equal(3, tenantAGlobal.FileReferenceCount);

        RemoteOutputsSummary adminGlobal = await fixture.AdminClient.GetOutputsSummaryAsync(ct: ct);
        Assert.Equal(4, adminGlobal.ValidRecordCount);
        Assert.Equal(3, adminGlobal.FileReferenceCount);
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task P1_05_SubscriptionsCrud_OutboxDlqReplay_PlanLifecycleAndManualTrigger_AndSdkParity(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using Phase1Fixture fixture = await Phase1Fixture.CreateAsync(backend, MaguireHostRole.All, ct);

        TenantId tenantA = new("tenant-a");
        SolutionId sol = new("sol-1");
        SpiderId spider = new("parity-spider");
        SpiderVersionId version = new("parity.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000015");

        // Register active spider version so plan creation & trigger succeed
        await fixture.PluginRegistryStore.RegisterVersionAsync(
            new PluginVersionRegistration(version, "1.1.0", "Parity.dll", "Parity.Entry", BuildMinimalManifest(version, "Parity.dll", "Parity.Entry", spider), "/staged/parity", [spider], InitialState: PluginLifecycleState.Loaded),
            ct);
        await fixture.PluginRegistryStore.ActivateVersionAsync(version, PluginActivationMode.GracefulDrain, ct);

        // 1. Subscriptions CRUD (POST -> GET -> PATCH -> deliveries -> cross-tenant 403 -> DELETE)
        RemoteSubscription createdSub = await fixture.TenantAClient.CreateSubscriptionAsync(
            new RemoteCreateSubscriptionRequest(
                SubscriptionId: "sub-kafka-1",
                Kind: "Kafka",
                Destination: "maguire.events.v1",
                SecretRef: "sub-secret-ref-1",
                EventTypeFilter: "run.completed",
                IsActive: true),
            ct);
        Assert.Equal("sub-kafka-1", createdSub.SubscriptionId);
        Assert.Equal("tenant-a", createdSub.TenantId);
        Assert.Equal("sub-secret-ref-1", createdSub.SecretRef);
        Assert.True(createdSub.IsActive);

        IReadOnlyList<RemoteSubscription> listedSubs = await fixture.TenantAClient.ListSubscriptionsAsync(isActive: true, kind: "Kafka", ct: ct);
        Assert.Single(listedSubs, s => s.SubscriptionId == "sub-kafka-1");

        RemoteSubscription patchedSub = await fixture.TenantAClient.PatchSubscriptionAsync(
            "sub-kafka-1",
            new RemotePatchSubscriptionRequest(Destination: "maguire.events.v2", EventTypeFilter: "task.*", IsActive: false),
            ct);
        Assert.Equal("maguire.events.v2", patchedSub.Destination);
        Assert.Equal("task.*", patchedSub.EventTypeFilter);
        Assert.False(patchedSub.IsActive);

        MaguireApiException subForbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.PatchSubscriptionAsync("sub-kafka-1", new RemotePatchSubscriptionRequest(IsActive: true), ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, subForbidden.StatusCode);

        RemoteSubscriptionDeliveriesResponse deliveries = await fixture.TenantAClient.GetSubscriptionDeliveriesAsync("sub-kafka-1", ct: ct);
        Assert.Equal("sub-kafka-1", deliveries.SubscriptionId);
        Assert.Empty(deliveries.Items);

        // 2. Outbox Query & DeadLetter Replay
        RunRecord run = await fixture.RunStore.CreateRunAsync(new CreateRunRequest(tenantA, sol, spider, version), ct);
        IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spider, version, "bk-dlq"), MakeDedupKey(tenantA, run.RunId, "dk-dlq"))],
            ct);

        Maguire.Abstractions.Identifiers.EventId dlqEventId = new(99001);
        await fixture.OutboxStore.EnqueueAsync(
            dlqEventId,
            run.RunId,
            receipts[0].TaskId,
            "run.completed",
            "{\"summary\":\"ok\"}"u8.ToArray(),
            tenantA,
            ct);
        await fixture.OutboxStore.MarkFailedAsync(
            dlqEventId,
            "sub-kafka-1",
            attemptNumber: 3,
            nextRetryAtUtc: DateTimeOffset.UtcNow.AddMinutes(5),
            moveToDeadLetter: true,
            errorMessage: "Broker timeout",
            utcNow: DateTimeOffset.UtcNow,
            ct);

        IReadOnlyList<RemoteOutboxEvent> dlqEvents = await fixture.TenantAClient.QueryOutboxAsync(state: "DeadLetter", subscriptionId: "sub-kafka-1", ct: ct);
        RemoteOutboxEvent dlqEvent = Assert.Single(dlqEvents);
        Assert.Equal("99001", dlqEvent.EventId);
        Assert.Equal("DeadLetter", dlqEvent.DeliveryState);
        Assert.Equal("Broker timeout", dlqEvent.LastError);

        // Cross-tenant replay forbidden -> 403
        MaguireApiException replayForbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.ReplayOutboxEventAsync(dlqEventId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, replayForbidden.StatusCode);

        // Replay transitions DeadLetter -> Pending
        RemoteOutboxReplayResult replayResult = await fixture.TenantAClient.ReplayOutboxEventAsync(dlqEventId, ct);
        Assert.True(replayResult.Replayed);
        Assert.Equal("Pending", replayResult.DeliveryState);

        // Second replay while already Pending -> 409 Conflict
        MaguireApiException replayConflict = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.ReplayOutboxEventAsync(dlqEventId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Conflict, replayConflict.StatusCode);

        // Delete subscription
        Assert.True(await fixture.TenantAClient.DeleteSubscriptionAsync("sub-kafka-1", ct));
        Assert.False(await fixture.TenantAClient.DeleteSubscriptionAsync("sub-kafka-1", ct));

        // Permanent subscription ownership: cross-tenant recreate & delivery history probe must be rejected.
        MaguireApiException subHijack = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.CreateSubscriptionAsync(
                new RemoteCreateSubscriptionRequest("sub-kafka-1", "Kafka", "maguire.events.evil"),
                ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, subHijack.StatusCode);

        MaguireApiException subHistoryCrossTenant = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.GetSubscriptionDeliveriesAsync("sub-kafka-1", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, subHistoryCrossTenant.StatusCode);

        MaguireApiException subHistoryOwnerAfterDelete = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.GetSubscriptionDeliveriesAsync("sub-kafka-1", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.NotFound, subHistoryOwnerAfterDelete.StatusCode);

        // Owning tenant can recreate its own deleted subscription ID and preserve secretRef.
        RemoteSubscription recreatedSub = await fixture.TenantAClient.CreateSubscriptionAsync(
            new RemoteCreateSubscriptionRequest("sub-kafka-1", "Kafka", "maguire.events.recreated", SecretRef: "sub-secret-ref-2"),
            ct);
        Assert.Equal("sub-secret-ref-2", recreatedSub.SecretRef);
        Assert.True(await fixture.TenantAClient.DeleteSubscriptionAsync("sub-kafka-1", ct));

        // 3. Plan Lifecycle (POST -> GET -> PATCH -> manual POST /trigger preserving cursor -> DELETE)
        TriggerPlanStateRecord createdPlan = await fixture.TenantAClient.CreatePlanAsync(
            new RemoteCreatePlanRequest(
                PlanId: "plan-p1-1",
                SpiderId: spider.Value,
                CronExpression: "0 0 1 1 *",
                Enabled: false,
                SpiderVersion: version.Version),
            ct);
        Assert.Equal("plan-p1-1", createdPlan.Plan.PlanId);
        Assert.False(createdPlan.Plan.Enabled);
        DateTimeOffset? originalNextFire = createdPlan.NextFireAtUtc;
        DateTimeOffset? originalLastFire = createdPlan.LastFireAtUtc;

        TriggerPlanStateRecord? fetchedPlan = await fixture.TenantAClient.GetPlanAsync("plan-p1-1", ct);
        Assert.NotNull(fetchedPlan);

        TriggerPlanStateRecord patchedPlan = await fixture.TenantAClient.PatchPlanAsync(
            "plan-p1-1",
            new RemotePatchPlanRequest(OverlapPolicy: "Allow"),
            ct);
        Assert.Equal(OverlapPolicy.Allow, patchedPlan.Plan.OverlapPolicy);

        RemotePlanTriggerResult manualTrigger = await fixture.TenantAClient.TriggerPlanAsync("plan-p1-1", reason: "ops-run-now", ct);
        Assert.Equal("Fired", manualTrigger.Status);
        Assert.Equal("ops-run-now", manualTrigger.Reason);
        Assert.NotNull(manualTrigger.RunId);
        Assert.Equal(originalNextFire, manualTrigger.NextFireAtUtc);
        Assert.Equal(originalLastFire, manualTrigger.LastFireAtUtc);

        RemoteRunRecord triggeredRun = (await fixture.TenantAClient.GetRunAsync(RunId.Parse(manualTrigger.RunId!, CultureInfo.InvariantCulture), ct))!;
        Assert.NotNull(triggeredRun);
        Assert.Equal("ManualPlan", triggeredRun.SourceKind);
        Assert.Equal("plan-p1-1", triggeredRun.PlanId);

        RemotePlanExecutionsPage planExecs = await fixture.TenantAClient.GetPlanExecutionsAsync("plan-p1-1", ct: ct);
        Assert.Contains(planExecs.Items, e => e.Status == "Fired" && e.Reason == "ops-run-now");

        // Cross-tenant delete forbidden -> 403
        MaguireApiException planForbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.DeletePlanAsync("plan-p1-1", ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, planForbidden.StatusCode);

        Assert.True(await fixture.TenantAClient.DeletePlanAsync("plan-p1-1", ct));
        Assert.Null(await fixture.TenantAClient.GetPlanAsync("plan-p1-1", ct));
        Assert.False(await fixture.TenantAClient.DeletePlanAsync("plan-p1-1", ct));

        // Permanent plan ownership: cross-tenant recreate & execution history probe must be rejected.
        MaguireApiException planHijack = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.CreatePlanAsync(
                new RemoteCreatePlanRequest("plan-p1-1", spider.Value, CronExpression: "0 0 1 1 *", Enabled: false, SpiderVersion: version.Version),
                ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, planHijack.StatusCode);

        MaguireApiException planHistoryCrossTenant = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.GetPlanExecutionsAsync("plan-p1-1", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, planHistoryCrossTenant.StatusCode);

        MaguireApiException planHistoryOwnerAfterDelete = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.GetPlanExecutionsAsync("plan-p1-1", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.NotFound, planHistoryOwnerAfterDelete.StatusCode);

        // Owning tenant can recreate its own deleted plan ID cleanly.
        TriggerPlanStateRecord recreatedPlan = await fixture.TenantAClient.CreatePlanAsync(
            new RemoteCreatePlanRequest("plan-p1-1", spider.Value, CronExpression: "0 0 1 1 *", Enabled: false, SpiderVersion: version.Version),
            ct);
        Assert.Equal("tenant-a", recreatedPlan.Plan.TenantId.Value);
        Assert.True(await fixture.TenantAClient.DeletePlanAsync("plan-p1-1", ct));

        // 4. Remaining RemoteMaguireClient SDK parity methods
        RemoteRunTasksPage runTasks = await fixture.TenantAClient.QueryRunTasksAsync(run.RunId, ct: ct);
        Assert.Single(runTasks.Items);
        Assert.Equal("bk-dlq", runTasks.Items[0].BusinessKey);

        RemoteResourcePolicy policy = await fixture.AdminClient.PatchResourcePolicyAsync(
            "Tenant",
            "tenant-a",
            maxConcurrency: 12,
            maxRequestsPerSecond: 25.0,
            maxBufferedBytes: 10_485_760,
            ct: ct);
        Assert.Equal(12, policy.MaxConcurrency);
        RemoteResourcePolicy? readPolicy = await fixture.AdminClient.GetResourcePolicyAsync("Tenant", "tenant-a", ct);
        Assert.NotNull(readPolicy);
        Assert.Equal(12, readPolicy.MaxConcurrency);

        WorkerIdentity wParity = new(new WorkerId("w-parity-1"), 1);
        await fixture.Coordinator.RegisterWorkerAsync(wParity, [version], ct);
        await fixture.Coordinator.AcquirePartitionAsync(new PartitionId(0), wParity, TimeSpan.FromSeconds(30), ct);

        IReadOnlyList<RemoteWorkerNodeSummary> workers = await fixture.AdminClient.ListWorkersAsync(ct);
        Assert.Contains(workers, w => w.WorkerId == "w-parity-1");

        IReadOnlyList<RemotePartitionOwnership> partitions = await fixture.AdminClient.ListPartitionsAsync(ct);
        Assert.Contains(partitions, p => p.PartitionId == 0 && p.OwnerWorkerId == "w-parity-1");

        RemoteWorkerDrainResult? drainRes = await fixture.AdminClient.DrainWorkerAsync("w-parity-1", ct);
        Assert.NotNull(drainRes);
        Assert.Equal("Draining", drainRes.State);

        Assert.Null(await fixture.AdminClient.GetControlOperationAsync("nonexistent-op", ct));

        // Dev sessions SDK parity
        RemoteDevSession devSession = await fixture.AdminClient.CreateDevSessionAsync(
            sessionId: "dev-p1-1",
            packageId: "dev.pkg",
            ttlSeconds: 300,
            maxConcurrency: 2,
            ct: ct);
        Assert.Equal("dev-p1-1", devSession.SessionId);
        Assert.Contains(await fixture.AdminClient.ListDevSessionsAsync(ct), s => s.SessionId == "dev-p1-1");
        Assert.NotNull(await fixture.AdminClient.GetDevSessionAsync("dev-p1-1", ct));
        Assert.True(await fixture.AdminClient.DeleteDevSessionAsync("dev-p1-1", ct));
        Assert.Null(await fixture.AdminClient.GetDevSessionAsync("dev-p1-1", ct));
    }

    private static DedupKey MakeDedupKey(TenantId tenant, RunId runId, string rawKey)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(rawKey);
        byte[] hash = SHA256.HashData(bytes);
        UInt128 fp = new(BitConverter.ToUInt64(hash, 0), BitConverter.ToUInt64(hash, 8));
        return new DedupKey(
            new DedupScope(tenant, DedupScopeKind.Run, runId.ToString(), "src-1", "scope-1", "Operation"),
            bytes,
            fp);
    }

    private static TaskSpec MakeTaskSpec(
        TenantId tenant,
        SolutionId sol,
        SpiderId spider,
        SpiderVersionId version,
        string businessKey,
        int maxAttempts = 3) =>
        new(
            TaskKind.Operation,
            spider,
            version,
            "op.run",
            "schema-v1",
            "{}"u8.ToArray(),
            null,
            null,
            businessKey,
            tenant,
            sol,
            "src-1",
            "scope-1",
            retryPolicy: new RetryPolicy(maxAttempts, TimeSpan.FromMilliseconds(50), TimeSpan.FromSeconds(1), 2.0, RespectRetryAfter: false));

    private static void TryDeleteDirectory(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task P1_06_IndependentTelemetryStaleness_AndOrphanedLegacyOwnershipFailClosed(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using Phase1Fixture fixture = await Phase1Fixture.CreateAsync(backend, MaguireHostRole.All, ct);

        SpiderId spider = new("stale-tel-spider");
        SpiderVersionId v1 = new("stale.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000099");
        await fixture.PluginRegistryStore.RegisterVersionAsync(
            new PluginVersionRegistration(v1, "1.0.0", "Stale.dll", "Stale.Entry", BuildMinimalManifest(v1, "Stale.dll", "Stale.Entry", spider), "/staged/stale-v1", [spider], InitialState: PluginLifecycleState.Loaded),
            ct);
        await fixture.PluginRegistryStore.ActivateVersionAsync(v1, PluginActivationMode.GracefulDrain, ct);

        WorkerIdentity wFresh = new(new WorkerId("w-tel-fresh"), 1);
        WorkerIdentity wStale = new(new WorkerId("w-tel-stale"), 1);
        await fixture.Coordinator.RegisterWorkerAsync(wFresh, [v1], ct);
        await fixture.Coordinator.RegisterWorkerAsync(wStale, [v1], ct);

        DateTimeOffset now = DateTimeOffset.UtcNow;
        WorkerTelemetryReport freshReport = new(
            wFresh.WorkerId,
            wFresh.Incarnation,
            TelemetrySequence: 1,
            now,
            [],
            [new WorkerPluginStatusRecord("stale.pkg", "1.0.0", v1.ContentHash, [spider.Value], PluginLifecycleState.Active, null, now)],
            ActiveBrowserSessions: 2,
            ActiveDownloads: 1,
            HttpInUse: 4,
            BrowserActiveSessions: 2,
            DownloadsInUse: 1,
            CurrentWorkerBufferedBytes: 1_024,
            MaxBufferedBytesPerWorker: 4_096);
        WorkerTelemetryReport staleReport = new(
            wStale.WorkerId,
            wStale.Incarnation,
            TelemetrySequence: 1,
            now,
            [],
            [new WorkerPluginStatusRecord("stale.pkg", "1.0.0", v1.ContentHash, [spider.Value], PluginLifecycleState.Active, null, now)],
            ActiveBrowserSessions: 3,
            ActiveDownloads: 2,
            HttpInUse: 6,
            BrowserActiveSessions: 3,
            DownloadsInUse: 2,
            CurrentWorkerBufferedBytes: 2_048,
            MaxBufferedBytesPerWorker: 4_096);

        Assert.True(await fixture.Coordinator.ReportWorkerTelemetryAsync(freshReport, ct));
        Assert.True(await fixture.Coordinator.ReportWorkerTelemetryAsync(staleReport, ct));

        // Backdate ONLY telemetry_updated_at on w-tel-stale while heartbeat (last_seen) remains fresh.
        await fixture.BackdateWorkerTelemetryUpdatedAtAsync("w-tel-stale", DateTimeOffset.UtcNow.AddMinutes(-10), ct);

        RemoteWorkerActivityResponse staleAct = (await fixture.AdminClient.GetWorkerActivityAsync("w-tel-stale", ct: ct))!;
        Assert.False(staleAct.IsStale);
        Assert.True(staleAct.IsTelemetryStale);
        Assert.Equal("partial", staleAct.Coverage);
        Assert.Equal(0, staleAct.HttpInUse);
        Assert.Equal(0, staleAct.ActiveBrowserSessions);
        Assert.Equal(0, staleAct.ActiveDownloads);
        Assert.Equal(0, staleAct.CurrentWorkerBufferedBytes);

        RemoteResourcesSnapshot snap = await fixture.AdminClient.GetResourcesSnapshotAsync(ct: ct);
        Assert.Equal("partial", snap.Coverage);
        Assert.Equal(4, snap.TotalHttpInUse);
        Assert.Equal(1, snap.TotalDownloadsInUse);
        Assert.Equal(1_024L, snap.CurrentWorkerBufferedBytes);
        RemoteWorkerResourceTelemetry wStaleSnap = Assert.Single(snap.Workers!, w => w.WorkerId == "w-tel-stale");
        Assert.False(wStaleSnap.IsStale);
        Assert.True(wStaleSnap.IsTelemetryStale);
        Assert.Equal(0, wStaleSnap.HttpInUse);

        RemoteClusterPluginsMatrix matrix = await fixture.AdminClient.GetClusterPluginsMatrixAsync(ct);
        Assert.Equal("partial", matrix.Coverage);
        RemoteClusterPluginMatrixWorker wStaleMatrix = Assert.Single(matrix.Workers, w => w.WorkerId == "w-tel-stale");
        Assert.False(wStaleMatrix.IsStale);
        Assert.True(wStaleMatrix.IsTelemetryStale);
        RemoteClusterPluginMatrixRow v1Row = Assert.Single(matrix.Versions, r => r.Version == "1.0.0");
        Assert.Equal(1, v1Row.ActiveWorkerCount);
        Assert.Equal(1, v1Row.LoadedWorkerCount);
        RemoteClusterPluginWorkerCell wStaleCell = Assert.Single(v1Row.WorkerStates, c => c.WorkerId == "w-tel-stale");
        Assert.False(wStaleCell.IsStale);
        Assert.True(wStaleCell.IsTelemetryStale);

        // Orphaned unowned legacy plan/subscription rows must fail closed with 404 on history endpoints.
        await fixture.TenantAClient.CreatePlanAsync(
            new RemoteCreatePlanRequest("plan-orphan-1", spider.Value, CronExpression: "0 0 1 1 *", Enabled: false, SpiderVersion: v1.Version),
            ct);
        await fixture.TenantAClient.CreateSubscriptionAsync(
            new RemoteCreateSubscriptionRequest("sub-orphan-1", "Kafka", "maguire.events.orphan", SecretRef: "orphan-sec"),
            ct);
        await fixture.DeleteOwnershipRowsForTestAsync("plan-orphan-1", "sub-orphan-1", ct);

        MaguireApiException orphanPlanEx = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.GetPlanExecutionsAsync("plan-orphan-1", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.NotFound, orphanPlanEx.StatusCode);

        MaguireApiException orphanSubEx = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.GetSubscriptionDeliveriesAsync("sub-orphan-1", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.NotFound, orphanSubEx.StatusCode);
    }

    private static string BuildMinimalManifest(SpiderVersionId version, string entryAssembly, string entryType, SpiderId spider) =>
        JsonSerializer.Serialize(new
        {
            manifestVersion = 1,
            packageId = version.PackageId,
            version = version.Version,
            sdkVersion = "1.2.0",
            runtime = "managed",
            entryAssembly,
            entryType,
            spiders = new[]
            {
                new { id = spider.Value, operations = new[] { "default" } },
            },
        });

    private sealed class Phase1Fixture : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDbName;
        private readonly NpgsqlDataSource? _pgDataSource;
        private readonly string _connString;
        private readonly BackendKind _kind;

        private Phase1Fixture(
            BackendKind kind,
            string tempRoot,
            string connString,
            string? pgAdminConn,
            string? pgDbName,
            NpgsqlDataSource? pgDataSource,
            WebApplication app,
            string baseUrl,
            string grpcUrl,
            IClusterCoordinator coordinator,
            IOpenControlStore openControlStore,
            IFrontierStore frontierStore,
            IRunStore runStore,
            ITriggerStore triggerStore,
            IAssetCatalogStore assetCatalogStore,
            IPluginRegistryStore pluginRegistryStore,
            IOutboxStore outboxStore,
            ISubscriptionStore subscriptionStore)
        {
            _kind = kind;
            TempRoot = tempRoot;
            _connString = connString;
            _pgAdminConn = pgAdminConn;
            _pgDbName = pgDbName;
            _pgDataSource = pgDataSource;
            _app = app;
            BaseUrl = baseUrl;
            GrpcUrl = grpcUrl;
            Coordinator = coordinator;
            OpenControlStore = openControlStore;
            FrontierStore = frontierStore;
            RunStore = runStore;
            TriggerStore = triggerStore;
            AssetCatalogStore = assetCatalogStore;
            PluginRegistryStore = pluginRegistryStore;
            OutboxStore = outboxStore;
            SubscriptionStore = subscriptionStore;

            AdminClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = AdminToken });
            TenantAClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantAToken });
            TenantBClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantBToken });
        }

        public string TempRoot { get; }
        public string BaseUrl { get; }
        public string GrpcUrl { get; }
        public IClusterCoordinator Coordinator { get; }
        public IOpenControlStore OpenControlStore { get; }
        public IFrontierStore FrontierStore { get; }
        public IRunStore RunStore { get; }
        public ITriggerStore TriggerStore { get; }
        public IAssetCatalogStore AssetCatalogStore { get; }
        public IPluginRegistryStore PluginRegistryStore { get; }
        public IOutboxStore OutboxStore { get; }
        public ISubscriptionStore SubscriptionStore { get; }
        public RemoteMaguireClient AdminClient { get; }
        public RemoteMaguireClient TenantAClient { get; }
        public RemoteMaguireClient TenantBClient { get; }

        public async Task SetTaskAvailabilityAsync(
            GlobalTaskId taskId,
            TaskState state,
            DateTimeOffset availableAtUtc,
            DateTimeOffset updatedAtUtc,
            CancellationToken ct)
        {
            if (_kind == BackendKind.PostgreSql)
            {
                await using NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct);
                await using NpgsqlCommand cmd = new(
                    "UPDATE runtime.task SET state = @state, available_at = @avail, updated_at = @upd WHERE task_id = @id;",
                    conn);
                cmd.Parameters.AddWithValue("@state", (int)state);
                cmd.Parameters.AddWithValue("@avail", availableAtUtc.ToUniversalTime());
                cmd.Parameters.AddWithValue("@upd", updatedAtUtc.ToUniversalTime());
                cmd.Parameters.AddWithValue("@id", taskId.Value);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using SqliteConnection conn = new(_connString);
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd = new(
                    "UPDATE runtime_task SET state = @state, available_at_unix_ms = @avail_ms, updated_at_utc = @upd WHERE task_id = @id;",
                    conn);
                cmd.Parameters.AddWithValue("@state", (int)state);
                cmd.Parameters.AddWithValue("@avail_ms", availableAtUtc.ToUniversalTime().ToUnixTimeMilliseconds());
                cmd.Parameters.AddWithValue("@upd", updatedAtUtc.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
                cmd.Parameters.AddWithValue("@id", taskId.Value);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        public async Task BackdateWorkerLastSeenAsync(string workerId, DateTimeOffset ts, CancellationToken ct)
        {
            if (_kind == BackendKind.PostgreSql)
            {
                await using NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct);
                await using NpgsqlCommand cmd = new("UPDATE cluster.worker SET last_seen = @ts WHERE worker_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime());
                cmd.Parameters.AddWithValue("@id", workerId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using SqliteConnection conn = new(_connString);
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd = new("UPDATE cluster_worker SET last_seen_utc = @ts WHERE worker_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
                cmd.Parameters.AddWithValue("@id", workerId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        public async Task BackdateWorkerTelemetryUpdatedAtAsync(string workerId, DateTimeOffset ts, CancellationToken ct)
        {
            if (_kind == BackendKind.PostgreSql)
            {
                await using NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct);
                await using NpgsqlCommand cmd = new("UPDATE cluster.worker SET telemetry_updated_at = @ts WHERE worker_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime());
                cmd.Parameters.AddWithValue("@id", workerId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using SqliteConnection conn = new(_connString);
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd = new("UPDATE cluster_worker SET telemetry_updated_at = @ts WHERE worker_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
                cmd.Parameters.AddWithValue("@id", workerId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        public async Task DeleteOwnershipRowsForTestAsync(string planId, string subscriptionId, CancellationToken ct)
        {
            if (_kind == BackendKind.PostgreSql)
            {
                await using NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct);
                await using NpgsqlCommand cmd1 = new("DELETE FROM runtime.plan_ownership WHERE plan_id = @id;", conn);
                cmd1.Parameters.AddWithValue("@id", planId);
                await cmd1.ExecuteNonQueryAsync(ct);
                await using NpgsqlCommand cmd2 = new("DELETE FROM events.subscription_ownership WHERE subscription_id = @id;", conn);
                cmd2.Parameters.AddWithValue("@id", subscriptionId);
                await cmd2.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using SqliteConnection conn = new(_connString);
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd1 = new("DELETE FROM runtime_plan_ownership WHERE plan_id = @id;", conn);
                cmd1.Parameters.AddWithValue("@id", planId);
                await cmd1.ExecuteNonQueryAsync(ct);
                await using SqliteCommand cmd2 = new("DELETE FROM events_subscription_ownership WHERE subscription_id = @id;", conn);
                cmd2.Parameters.AddWithValue("@id", subscriptionId);
                await cmd2.ExecuteNonQueryAsync(ct);
            }
        }

        public static async Task<Phase1Fixture> CreateAsync(
            BackendKind kind,
            MaguireHostRole role,
            CancellationToken ct)
        {
            string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_p1_api_{Guid.NewGuid():N}");
            string packagesRoot = Path.Combine(tempRoot, "packages");
            string objectRoot = Path.Combine(tempRoot, "objects");
            Directory.CreateDirectory(packagesRoot);
            Directory.CreateDirectory(objectRoot);

            string? pgAdmin = null;
            string? pgDb = null;
            NpgsqlDataSource? pgDataSource = null;
            string connString;

            IClusterCoordinator coordinator;
            IOpenControlStore openControlStore;
            IFrontierStore frontierStore;
            IRunStore runStore;
            ITriggerStore triggerStore;
            IAssetCatalogStore assetCatalogStore;
            IPluginRegistryStore pluginRegistryStore;
            IOutboxStore outboxStore;
            ISubscriptionStore subscriptionStore;

            if (kind == BackendKind.PostgreSql)
            {
                (pgAdmin, pgDb, connString) = await DynamicPluginBuildHelper.CreateEphemeralPgDatabaseAsync("maguire_p1", ct);
                pgDataSource = NpgsqlDataSource.Create(connString);
                await PostgresDatabaseMigrator.MigrateAsync(pgDataSource, ct);
                PostgresFrontierStore pgFrontier = new(pgDataSource);
                PostgresDeliveryStore pgDelivery = new(pgDataSource);
                coordinator = new PostgresClusterCoordinator(pgDataSource);
                openControlStore = new PostgresOpenControlStore(pgDataSource);
                frontierStore = pgFrontier;
                runStore = pgFrontier;
                triggerStore = new PostgresTriggerStore(pgDataSource);
                assetCatalogStore = new PostgresAssetCatalogStore(pgDataSource);
                pluginRegistryStore = new PostgresPluginRegistryStore(pgDataSource);
                outboxStore = pgDelivery;
                subscriptionStore = pgDelivery;
            }
            else
            {
                connString = $"Data Source={Path.Combine(tempRoot, "p1.db")};Mode=ReadWriteCreate;Cache=Shared";
                await SqliteDatabaseMigrator.MigrateAsync(connString, ct);
                SqliteFrontierStore sqFrontier = new(connString);
                SqliteDeliveryStore sqDelivery = new(connString);
                coordinator = new SqliteClusterCoordinator(connString);
                openControlStore = new SqliteOpenControlStore(connString);
                frontierStore = sqFrontier;
                runStore = sqFrontier;
                triggerStore = new SqliteTriggerStore(connString);
                assetCatalogStore = new SqliteAssetCatalogStore(connString);
                pluginRegistryStore = new SqlitePluginRegistryStore(connString);
                outboxStore = sqDelivery;
                subscriptionStore = sqDelivery;
            }

            try
            {
                LocalObjectStore objectStore = new(new LocalObjectStoreOptions { RootDirectory = objectRoot });
                BrowserSessionRegistry browserTracker = new();
                InMemoryQuotaGrantAuthority quotaAuthority = new();
                ClusterResourceGovernor governor = new(
                    new WorkerIdentity(new WorkerId("api-local"), 1),
                    quotaAuthority,
                    new ClusterResourceGovernorOptions { BrowserSessionTracker = browserTracker });
                AuthoritativePluginRegistry pluginRegistry = new(pluginRegistryStore, new CollectibleAlcPluginLoader());

                MaguireApiSecurityOptions security = new();
                security.AddApiKey(AdminToken, "tenant-admin", isOperatorAdmin: true, "spiders:write", "runs:write", "policies:write", "secrets:write", "cluster:write", "subscriptions:write", "plans:write", "dev:write");
                security.AddApiKey(TenantAToken, "tenant-a", isOperatorAdmin: false, "runs:write", "policies:write", "secrets:write", "subscriptions:write", "plans:write");
                security.AddApiKey(TenantBToken, "tenant-b", isOperatorAdmin: false, "runs:write", "policies:write", "secrets:write", "subscriptions:write", "plans:write");

                MaguireServerOptions serverOpts = new()
                {
                    Role = role,
                    Storage = kind == BackendKind.PostgreSql ? MaguireStorageProvider.Postgres : MaguireStorageProvider.Sqlite,
                    PackagesRoot = packagesRoot,
                    EnablePackageUploads = true,
                    WorkerStaleThreshold = TimeSpan.FromSeconds(30),
                };

                WebApplicationBuilder builder = WebApplication.CreateBuilder();
                builder.Logging.ClearProviders();
                builder.WebHost.ConfigureKestrel(k =>
                {
                    k.Listen(IPAddress.Loopback, 0, lo => lo.Protocols = HttpProtocols.Http1);
                    k.Listen(IPAddress.Loopback, 0, lo => lo.Protocols = HttpProtocols.Http2);
                });

                builder.Services.AddMaguireOpenControlApi(security, serverOpts);
                builder.Services.AddSingleton(coordinator);
                builder.Services.AddSingleton(openControlStore);
                CronTriggerEngine triggerEngine = new(triggerStore);
                builder.Services.AddSingleton<ITriggerEngine>(triggerEngine);
                builder.Services.AddSingleton(triggerEngine);
                builder.Services.AddSingleton(frontierStore);
                builder.Services.AddSingleton(runStore);
                builder.Services.AddSingleton(triggerStore);
                builder.Services.AddSingleton(assetCatalogStore);
                builder.Services.AddSingleton(pluginRegistryStore);
                builder.Services.AddSingleton(pluginRegistry);
                builder.Services.AddSingleton<IObjectStore>(objectStore);
                builder.Services.AddSingleton<IQuotaGrantAuthority>(quotaAuthority);
                builder.Services.AddSingleton<IResourceGovernor>(governor);
                builder.Services.AddSingleton<IBrowserSessionTracker>(browserTracker);
                builder.Services.AddSingleton(outboxStore);
                builder.Services.AddSingleton(subscriptionStore);

                WebApplication app = builder.Build();
                app.UseMaguireOpenControlAuth();
                app.MapMaguireOpenControlEndpoints();
                await app.StartAsync(ct);

                string[] addresses = app.Services.GetRequiredService<IServer>()
                    .Features.Get<IServerAddressesFeature>()!
                    .Addresses.ToArray();

                return new Phase1Fixture(
                    kind,
                    tempRoot,
                    connString,
                    pgAdmin,
                    pgDb,
                    pgDataSource,
                    app,
                    addresses[0],
                    addresses[1],
                    coordinator,
                    openControlStore,
                    frontierStore,
                    runStore,
                    triggerStore,
                    assetCatalogStore,
                    pluginRegistryStore,
                    outboxStore,
                    subscriptionStore);
            }
            catch
            {
                if (pgDataSource is not null)
                {
                    await pgDataSource.DisposeAsync();
                }

                if (pgAdmin is not null && pgDb is not null)
                {
                    await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(pgAdmin, pgDb);
                }

                TryDeleteDirectory(tempRoot);
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            AdminClient.Dispose();
            TenantAClient.Dispose();
            TenantBClient.Dispose();
            await _app.DisposeAsync();
            if (Coordinator is IAsyncDisposable c)
            {
                await c.DisposeAsync();
            }

            if (FrontierStore is IAsyncDisposable f)
            {
                await f.DisposeAsync();
            }

            if (TriggerStore is IAsyncDisposable t)
            {
                await t.DisposeAsync();
            }

            if (AssetCatalogStore is IAsyncDisposable a)
            {
                await a.DisposeAsync();
            }

            if (PluginRegistryStore is IAsyncDisposable p)
            {
                await p.DisposeAsync();
            }

            if (OpenControlStore is IAsyncDisposable o)
            {
                await o.DisposeAsync();
            }

            if (_pgDataSource is not null)
            {
                await _pgDataSource.DisposeAsync();
            }

            if (_pgAdminConn is not null && _pgDbName is not null)
            {
                await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(_pgAdminConn, _pgDbName);
            }

            TryDeleteDirectory(TempRoot);
        }
    }
}
