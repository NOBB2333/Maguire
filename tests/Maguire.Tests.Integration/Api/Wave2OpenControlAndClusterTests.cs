using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Host;
using Maguire.Hosting.Api;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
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
using Xunit;

namespace Maguire.Tests.Integration.Api;

public sealed class Wave2OpenControlAndClusterTests
{
    public enum BackendKind
    {
        Sqlite,
        PostgreSql,
    }

    private const string AdminToken = "w2-admin-token";
    private const string TenantAToken = "w2-tenant-a-token";
    private const string TenantBToken = "w2-tenant-b-token";

    [Fact]
    public void HostConfigurationLoader_HardwareSamplingDefaultsOff_AndCanBeEnabled()
    {
        HostLaunchConfig defaultCfg = HostConfigurationLoader.LoadLaunchConfig([], new Dictionary<string, string?>());
        Assert.NotNull(defaultCfg.Observability);
        Assert.False(defaultCfg.Observability.HardwareSamplingEnabled);
        Assert.Equal(30, defaultCfg.Observability.ProcessSampleIntervalSeconds);
        Assert.Equal(60, defaultCfg.Observability.VolumeSampleIntervalSeconds);
        Assert.Equal(60, defaultCfg.Observability.HardwareSampleIntervalSeconds);

        HostLaunchConfig cliCfg = HostConfigurationLoader.LoadLaunchConfig(
            ["--enable-hardware-sampling"],
            new Dictionary<string, string?>());
        Assert.NotNull(cliCfg.Observability);
        Assert.True(cliCfg.Observability.HardwareSamplingEnabled);

        HostLaunchConfig envCfg = HostConfigurationLoader.LoadLaunchConfig(
            [],
            new Dictionary<string, string?> { ["MAGUIRE_HARDWARE_SAMPLING_ENABLED"] = "true" });
        Assert.NotNull(envCfg.Observability);
        Assert.True(envCfg.Observability.HardwareSamplingEnabled);
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task F04_BidirectionalWorkerRunActivity_Fencing_StaleExclusion_AndHistoricalAttribution(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using BackendFixture fixture = await BackendFixture.CreateAsync(backend, enableUploads: true, maxUploadBytes: 64 * 1024 * 1024, ct);

        SpiderId spiderId = new("catalog-spider");
        SpiderVersionId version = new("catalog.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000001");
        TenantId tenantA = new("tenant-a");
        SolutionId sol = new("sol-1");

        RunRecord run1 = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantA, sol, spiderId, version, SourceKind: "Platform"),
            ct);
        RunRecord run2 = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantA, sol, spiderId, version, SourceKind: "Plan", PlanId: "plan-1"),
            ct);

        // Register 6 workers across separate coordinator instances (proving cross-process SQLite & PG parity).
        List<IClusterCoordinator> extraCoordinators = [];
        try
        {
            WorkerIdentity[] workers = Enumerable.Range(1, 6)
                .Select(i => new WorkerIdentity(new WorkerId($"w-{i}"), 1))
                .ToArray();

            for (int i = 0; i < workers.Length; i++)
            {
                IClusterCoordinator coord = fixture.CreateSecondaryCoordinator();
                extraCoordinators.Add(coord);
                await coord.RegisterWorkerAsync(workers[i], [version], ct);

                DateTimeOffset now = DateTimeOffset.UtcNow;
                // Cross-execute: even workers focus on run2 executing + run1 pending; odd workers vice versa.
                WorkerRunActivityItem[] items = i % 2 == 0
                    ?
                    [
                        new(run1.RunId.Value, tenantA.Value, spiderId.Value, "1.0.0", "Http", LeasedPending: 1, Executing: 2, ActiveBrowserSessions: 0, ActiveDownloads: 1, now),
                        new(run2.RunId.Value, tenantA.Value, spiderId.Value, "1.0.0", "Browser", LeasedPending: 0, Executing: 1, ActiveBrowserSessions: 1, ActiveDownloads: 0, now),
                    ]
                    :
                    [
                        new(run1.RunId.Value, tenantA.Value, spiderId.Value, "1.0.0", "Browser", LeasedPending: 0, Executing: 1, ActiveBrowserSessions: 1, ActiveDownloads: 0, now),
                        new(run2.RunId.Value, tenantA.Value, spiderId.Value, "1.0.0", "Http", LeasedPending: 2, Executing: 1, ActiveBrowserSessions: 0, ActiveDownloads: 0, now),
                    ];

                WorkerTelemetryReport report = new(
                    workers[i].WorkerId,
                    workers[i].Incarnation,
                    TelemetrySequence: 10,
                    now,
                    items,
                    [new WorkerPluginStatusRecord("catalog.pkg", "1.0.0", version.ContentHash, [spiderId.Value], PluginLifecycleState.Loaded, null, now)],
                    ActiveBrowserSessions: 1,
                    ActiveDownloads: i % 2 == 0 ? 1 : 0,
                    ProcessSample: new ProcessResourceSample(now, 64 * 1024 * 1024, 12.5, 8, 16 * 1024 * 1024, 32 * 1024 * 1024, 1, 0, 0, false));

                Assert.True(await coord.ReportWorkerTelemetryAsync(report, ct));
            }

            // Bidirectional consistency check via RemoteMaguireClient.
            RemoteRunWorkersResponse run1Workers = await fixture.AdminClient.GetRunWorkersAsync(run1.RunId, ct: ct);
            Assert.Equal("complete", run1Workers.Coverage);
            Assert.Equal(6, run1Workers.Workers.Count);
            Assert.Equal(3, run1Workers.TotalLeasedPending);
            Assert.Equal(9, run1Workers.TotalExecuting);
            Assert.Equal(3, run1Workers.TotalActiveBrowserSessions);
            Assert.Equal(3, run1Workers.TotalActiveDownloads);

            RemoteWorkerActivityResponse w1Activity = (await fixture.AdminClient.GetWorkerActivityAsync("w-1", ct: ct))!;
            Assert.False(w1Activity.IsStale);
            Assert.Equal(10, w1Activity.TelemetrySequence);
            Assert.Equal(2, w1Activity.Activities.Count);
            Assert.Equal(1, w1Activity.Activities.Single(a => a.RunId == run1.RunId.ToString()).LeasedPending);
            Assert.Equal(2, w1Activity.Activities.Single(a => a.RunId == run1.RunId.ToString()).Executing);

            // Out-of-order telemetry sequence (<= 10) MUST be rejected.
            WorkerTelemetryReport staleSeq = new(
                workers[0].WorkerId,
                Incarnation: 1,
                TelemetrySequence: 9,
                DateTimeOffset.UtcNow,
                [],
                [],
                ActiveBrowserSessions: 0,
                ActiveDownloads: 0);
            Assert.False(await extraCoordinators[0].ReportWorkerTelemetryAsync(staleSeq, ct));

            // Restart w-1 with incarnation = 2 -> clears activity_json and resets telemetry_seq = 0.
            WorkerIdentity w1Restarted = new(new WorkerId("w-1"), 2);
            await extraCoordinators[0].RegisterWorkerAsync(w1Restarted, [version], ct);

            // Late report from old incarnation (incarnation 1, even higher seq = 99) MUST be rejected.
            WorkerTelemetryReport oldIncarnationReport = new(
                new WorkerId("w-1"),
                Incarnation: 1,
                TelemetrySequence: 99,
                DateTimeOffset.UtcNow,
                [new(run1.RunId.Value, tenantA.Value, spiderId.Value, "1.0.0", "Http", 9, 9, 9, 9, DateTimeOffset.UtcNow)],
                [],
                9,
                9);
            Assert.False(await extraCoordinators[0].ReportWorkerTelemetryAsync(oldIncarnationReport, ct));

            RemoteWorkerActivityResponse w1AfterRestart = (await fixture.AdminClient.GetWorkerActivityAsync("w-1", ct: ct))!;
            Assert.Equal(2, w1AfterRestart.Incarnation);
            Assert.Equal(0, w1AfterRestart.TelemetrySequence);
            Assert.Empty(w1AfterRestart.Activities);
            Assert.Equal(0, w1AfterRestart.TotalExecuting);

            // Mark w-6 stale by backdating last_seen_utc -> retains lastSeenUtc, excluded from active totals, coverage = "partial".
            await fixture.BackdateWorkerLastSeenAsync("w-6", DateTimeOffset.UtcNow - TimeSpan.FromMinutes(10), ct);
            RemoteRunWorkersResponse afterStale = await fixture.AdminClient.GetRunWorkersAsync(run1.RunId, ct: ct);
            Assert.Equal("partial", afterStale.Coverage);
            RemoteRunWorkerContribution w6Contrib = Assert.Single(afterStale.Workers, w => w.WorkerId == "w-6");
            Assert.True(w6Contrib.IsStale);
            Assert.True(w6Contrib.LastSeenUtc < DateTimeOffset.UtcNow - TimeSpan.FromMinutes(5));
            // Active totals exclude both restarted w-1 (0 exec) and stale w-6 (was 1 exec).
            Assert.Equal(6, afterStale.TotalExecuting);

            // Historical Attempt attribution must remain unchanged after partition takeover.
            PartitionId part0 = new(0);
            PartitionOwnership? lease1 = await fixture.Coordinator.AcquirePartitionAsync(part0, new WorkerIdentity(new WorkerId("w-2"), 1), TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(lease1);
            IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(
                run1.RunId,
                [new TaskSubmissionItem(MakeTaskSpec(tenantA, sol, spiderId, version, "item-hist-1"), MakeDedupKey(tenantA, run1.RunId, "hist-1"))],
                ct);
            IReadOnlyList<LeasedTask> claimed = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(part0, new WorkerIdentity(new WorkerId("w-2"), 1), 1, RunId: run1.RunId),
                TimeSpan.FromSeconds(30),
                ct);
            LeasedTask task = Assert.Single(claimed);
            IReadOnlyList<CommitItemResult> committed = await fixture.FrontierStore.CommitBatchAsync(
                [new CommitBatchItem(task.TaskId, task.AttemptEpoch, task.RunGeneration ?? run1.Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                ct);
            Assert.True(Assert.Single(committed).Committed);

            // Simulate lease expiry & partition takeover by w-3.
            await fixture.BackdatePartitionLeaseAsync(0, DateTimeOffset.UtcNow - TimeSpan.FromMinutes(1), ct);
            PartitionOwnership? lease2 = await fixture.Coordinator.AcquirePartitionAsync(part0, new WorkerIdentity(new WorkerId("w-3"), 1), TimeSpan.FromSeconds(30), ct);
            Assert.NotNull(lease2);
            IReadOnlyList<TaskAttemptRecord> attempts = await fixture.RunStore.QueryAttemptsAsync(receipts[0].TaskId, ct);
            TaskAttemptRecord recorded = Assert.Single(attempts);
            Assert.Equal("w-2", recorded.WorkerId.Value);
            Assert.Equal(1, recorded.WorkerIncarnation);
        }
        finally
        {
            foreach (IClusterCoordinator c in extraCoordinators)
            {
                if (c is IAsyncDisposable ad)
                {
                    await ad.DisposeAsync();
                }
            }
        }
    }

    [Fact]
    public async Task F04_SixWorkers_OneMissingStagedPackage_RecordsLoadFailedWithoutAbortingHealthyPackages()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_w2_plug_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        try
        {
            string dbPath = Path.Combine(tempRoot, "plugins.db");
            string conn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
            await SqliteDatabaseMigrator.MigrateAsync(conn, ct);
            await using SqlitePluginRegistryStore store = new(conn);

            string sharedPkgRoot = Path.Combine(tempRoot, "shared-packages");
            string missingPkgRoot = Path.Combine(tempRoot, "missing-packages");
            Directory.CreateDirectory(sharedPkgRoot);
            Directory.CreateDirectory(missingPkgRoot);

            string srcHealthy = Path.Combine(tempRoot, "src-healthy");
            string srcPartial = Path.Combine(tempRoot, "src-partial");
            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                srcHealthy, "HealthyPkg", "w2.healthy", "1.0.0", "healthy-spider", "op.ok",
                MinimalSpiderCode("HealthyPkg", "healthy-spider", "op.ok"));
            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                srcPartial, "PartialPkg", "w2.partial", "1.0.0", "partial-spider", "op.ok",
                MinimalSpiderCode("PartialPkg", "partial-spider", "op.ok"));

            string healthyArchive = Path.Combine(tempRoot, "healthy.spider");
            string partialArchive = Path.Combine(tempRoot, "partial.spider");
            SpiderPackagePacker.PackDirectory(srcHealthy, healthyArchive);
            SpiderPackagePacker.PackDirectory(srcPartial, partialArchive);

            // Install & activate both on shared root; install ONLY healthy on worker 6's root.
            AuthoritativePluginRegistry seedRegistry = new(store, new CollectibleAlcPluginLoader());
            PluginVersionRecord healthyRec = await seedRegistry.InstallAndLoadAsync(healthyArchive, sharedPkgRoot, activate: true, ct: ct);
            PluginVersionRecord partialRec = await seedRegistry.InstallAndLoadAsync(partialArchive, sharedPkgRoot, activate: true, ct: ct);

            // Delete partial package directory right before worker 6 reconciles, simulating missing volume file on 1 of 6 workers.
            List<AuthoritativePluginRegistry> workerRegistries = [];
            for (int i = 0; i < 5; i++)
            {
                AuthoritativePluginRegistry reg = new(store, new CollectibleAlcPluginLoader());
                await reg.ReconcileOnStartupAsync(ct);
                workerRegistries.Add(reg);
            }

            string partialDir = Directory.Exists(partialRec.ArtifactPath)
                ? partialRec.ArtifactPath
                : Path.GetDirectoryName(partialRec.ArtifactPath)!;
            Assert.NotEqual(Path.GetFullPath(healthyRec.ArtifactPath), Path.GetFullPath(partialRec.ArtifactPath));
            Directory.Delete(partialDir, recursive: true);
            AuthoritativePluginRegistry worker6Reg = new(store, new CollectibleAlcPluginLoader());
            await worker6Reg.ReconcileOnStartupAsync(ct);
            workerRegistries.Add(worker6Reg);

            int loadedPartialCount = 0;
            int failedPartialCount = 0;
            foreach (AuthoritativePluginRegistry reg in workerRegistries)
            {
                IReadOnlyList<WorkerPluginStatusRecord> statuses = reg.GetLocalPluginStatuses();
                Assert.Contains(statuses, s => s.PackageId == "w2.healthy" && s.State == PluginLifecycleState.Loaded);
                WorkerPluginStatusRecord partialStatus = Assert.Single(statuses, s => s.PackageId == "w2.partial");
                if (partialStatus.State == PluginLifecycleState.Loaded)
                {
                    loadedPartialCount++;
                }
                else if (partialStatus.State == PluginLifecycleState.LoadFailed)
                {
                    failedPartialCount++;
                    Assert.False(string.IsNullOrWhiteSpace(partialStatus.SanitizedError));
                }
            }

            Assert.Equal(5, loadedPartialCount);
            Assert.Equal(1, failedPartialCount);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task F04_Grpc_ReportWorkerTelemetry_EndToEnd_AuthAndFencing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using BackendFixture fixture = await BackendFixture.CreateAsync(BackendKind.Sqlite, enableUploads: true, maxUploadBytes: 64 * 1024 * 1024, ct);

        WorkerIdentity worker = new(new WorkerId("grpc-w1"), 3);
        await fixture.Coordinator.RegisterWorkerAsync(worker, [], ct);

        // Unauthorized gRPC client must be rejected.
        await using (GrpcClusterClient unauthClient = new(new GrpcClusterClientOptions
        {
            BaseAddress = new Uri(fixture.GrpcUrl),
            BearerToken = "invalid-token",
        }))
        {
            await Assert.ThrowsAsync<RpcException>(() => unauthClient.ReportWorkerTelemetryAsync(
                new WorkerTelemetryReport(worker.WorkerId, 3, 1, DateTimeOffset.UtcNow, [], [], 0, 0),
                ct).AsTask());
        }

        // Authorized gRPC client reports telemetry -> persisted & readable via /v1/workers/{id}/activity.
        await using GrpcClusterClient client = new(new GrpcClusterClientOptions
        {
            BaseAddress = new Uri(fixture.GrpcUrl),
            BearerToken = AdminToken,
        });

        DateTimeOffset now = DateTimeOffset.UtcNow;
        WorkerTelemetryReport report = new(
            worker.WorkerId,
            worker.Incarnation,
            TelemetrySequence: 5,
            now,
            [new WorkerRunActivityItem(42, "tenant-a", "sp-grpc", "1.0.0", "Http", 1, 3, 0, 1, now)],
            [],
            ActiveBrowserSessions: 0,
            ActiveDownloads: 1);

        Assert.True(await client.ReportWorkerTelemetryAsync(report, ct));
        // Duplicate/older sequence rejected.
        Assert.False(await client.ReportWorkerTelemetryAsync(report with { TelemetrySequence = 4 }, ct));
        // Stale incarnation rejected.
        Assert.False(await client.ReportWorkerTelemetryAsync(report with { Incarnation = 2, TelemetrySequence = 99 }, ct));

        RemoteWorkerActivityResponse activity = (await fixture.AdminClient.GetWorkerActivityAsync("grpc-w1", ct: ct))!;
        Assert.Equal(3, activity.Incarnation);
        Assert.Equal(5, activity.TelemetrySequence);
        Assert.Equal(1, activity.TotalLeasedPending);
        Assert.Equal(3, activity.TotalExecuting);
        Assert.Equal(1, activity.ActiveDownloads);
    }

    [Theory]
    [InlineData(BackendKind.Sqlite)]
    [InlineData(BackendKind.PostgreSql)]
    public async Task F01_F02_F03_F05_F06_OpenControlAndRemoteClient_FullParity(BackendKind backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        const int maxUploadBytes = 256 * 1024; // 256 KiB ceiling for deterministic 413 test
        await using BackendFixture fixture = await BackendFixture.CreateAsync(backend, enableUploads: true, maxUploadBytes: maxUploadBytes, ct);

        // 0. Capabilities negotiation
        JsonElement caps = await fixture.AdminClient.GetCapabilitiesAsync(ct);
        string[] features = caps.GetProperty("features").EnumerateArray().Select(e => e.GetString()!).ToArray();
        foreach (string expected in new[]
        {
            "runs-catalog", "runs-summary", "failures-catalog", "plans-catalog", "plan-executions",
            "resources-snapshot", "worker-activity", "run-workers", "run-assets", "package-uploads",
        })
        {
            Assert.Contains(expected, features);
        }

        // F06: Build v1.0.0 and v2.0.0 .spider archives cleanly.
        string tempPkg = Path.Combine(fixture.TempRoot, "upload-build");
        string srcV1 = Path.Combine(tempPkg, "v1");
        string srcV2 = Path.Combine(tempPkg, "v2");
        DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
            srcV1, "UpV1", "w2.upload", "1.0.0", "up-spider", "op.run",
            MinimalSpiderCode("UpV1", "up-spider", "op.run"));
        DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
            srcV2, "UpV2", "w2.upload", "2.0.0", "up-spider", "op.run",
            MinimalSpiderCode("UpV2", "up-spider", "op.run"));
        string v1Path = Path.Combine(tempPkg, "up-1.0.0.spider");
        string v2Path = Path.Combine(tempPkg, "up-2.0.0.spider");
        SpiderPackagePacker.PackDirectory(srcV1, v1Path);
        SpiderPackagePacker.PackDirectory(srcV2, v2Path);

        RemoteSpiderVersionInfo v1Info;
        await using (FileStream fs = File.OpenRead(v1Path))
        {
            v1Info = await fixture.AdminClient.UploadSpiderPackageAsync(fs, "up-1.0.0.spider", activate: true, ct: ct);
        }
        Assert.Equal("1.0.0", v1Info.Version);
        Assert.True(v1Info.IsDefaultActive);

        // Default activate=false MUST install without replacing active default v1.0.0.
        RemoteSpiderVersionInfo v2Info;
        await using (FileStream fs = File.OpenRead(v2Path))
        {
            v2Info = await fixture.AdminClient.UploadSpiderPackageAsync(fs, "up-2.0.0.spider", ct: ct);
        }
        Assert.Equal("2.0.0", v2Info.Version);
        Assert.False(v2Info.IsDefaultActive);

        // Corrupt archive -> 400, active default stays v1.0.0.
        using (MemoryStream corrupt = new("not-a-zip-archive"u8.ToArray()))
        {
            MaguireApiException ex = await Assert.ThrowsAsync<MaguireApiException>(() =>
                fixture.AdminClient.UploadSpiderPackageAsync(corrupt, "bad.spider", ct: ct).AsTask());
            Assert.Equal(HttpStatusCode.BadRequest, ex.StatusCode);
        }

        // Oversize archive (> maxUploadBytes) -> 413.
        using (MemoryStream oversize = new(new byte[maxUploadBytes + 4096]))
        {
            MaguireApiException ex = await Assert.ThrowsAsync<MaguireApiException>(() =>
                fixture.AdminClient.UploadSpiderPackageAsync(oversize, "huge.spider", ct: ct).AsTask());
            Assert.Equal(HttpStatusCode.RequestEntityTooLarge, ex.StatusCode);
        }

        // Zip-bomb (65 MiB uncompressed zeros compressed to ~65 KiB) -> 400.
        string bombPath = Path.Combine(tempPkg, "bomb.spider");
        using (FileStream bfs = File.Create(bombPath))
        using (ZipArchive zip = new(bfs, ZipArchiveMode.Create))
        {
            ZipArchiveEntry entry = zip.CreateEntry("bomb.bin", CompressionLevel.Optimal);
            await using Stream es = entry.Open();
            byte[] zeros = new byte[1024 * 1024];
            for (int mb = 0; mb < 65; mb++)
            {
                await es.WriteAsync(zeros, ct);
            }
        }
        Assert.True(new FileInfo(bombPath).Length < maxUploadBytes);
        await using (FileStream bfs = File.OpenRead(bombPath))
        {
            MaguireApiException ex = await Assert.ThrowsAsync<MaguireApiException>(() =>
                fixture.AdminClient.UploadSpiderPackageAsync(bfs, "bomb.spider", ct: ct).AsTask());
            Assert.Equal(HttpStatusCode.BadRequest, ex.StatusCode);
        }

        // Confirm default active version is still 1.0.0 and temp staging folder is empty.
        IReadOnlyList<PluginVersionRecord> uploadedVersions = await fixture.PluginRegistryStore.ListVersionsAsync("w2.upload", ct: ct);
        Assert.Equal("1.0.0", uploadedVersions.Single(v => v.IsDefaultActive).VersionId.Version);
        string uploadStaging = Path.Combine(fixture.PackagesRoot, ".upload-staging");
        Assert.True(!Directory.Exists(uploadStaging) || Directory.GetFiles(uploadStaging).Length == 0);

        // F01: Create Runs with sourceKind & planId across tenant-a and tenant-b, verify catalog, summary, failures & tenant isolation.
        RemoteRunRecord runA1 = await fixture.TenantAClient.CreateRunAsync("up-spider", sealInput: false, "sol-a", "rk-a1", "Platform", null, ct);
        RemoteRunRecord runA2 = await fixture.TenantAClient.CreateRunAsync("up-spider", sealInput: false, "sol-a", "rk-a2", "Plan", "plan-alpha", ct);
        RemoteRunRecord runB1 = await fixture.TenantBClient.CreateRunAsync("up-spider", sealInput: false, "sol-b", "rk-b1", "Platform", null, ct);
        Assert.Equal("Platform", runA1.SourceKind);
        Assert.Equal("plan-alpha", runA2.PlanId);
        Assert.NotNull(runA1.StartedAtUtc);

        // Tenant A querying Tenant B -> 403.
        MaguireApiException crossTenantEx = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantAClient.QueryRunsAsync(tenantId: "tenant-b", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, crossTenantEx.StatusCode);

        // Cursor pagination for Tenant A (limit = 1).
        RemoteRunsCatalogPage page1 = await fixture.TenantAClient.QueryRunsAsync(limit: 1, ct: ct);
        Assert.Single(page1.Items);
        Assert.True(page1.HasMore);
        Assert.NotNull(page1.NextCursor);
        RemoteRunsCatalogPage page2 = await fixture.TenantAClient.QueryRunsAsync(cursor: page1.NextCursor, limit: 1, ct: ct);
        Assert.Single(page2.Items);
        Assert.NotEqual(page1.Items[0].Run.RunId, page2.Items[0].Run.RunId);
        Assert.DoesNotContain(page1.Items.Concat(page2.Items), x => x.Run.TenantId == "tenant-b");

        RemoteRunsSummary summaryA = await fixture.TenantAClient.GetRunsSummaryAsync(ct: ct);
        Assert.Equal(2, summaryA.TotalRunCount);

        // Seed a failing + dead task on runA1 and verify GET /v1/failures mode=current & mode=history.
        RunId runA1Id = RunId.Parse(runA1.RunId, System.Globalization.CultureInfo.InvariantCulture);
        SpiderVersionId v1Id = new("w2.upload", "1.0.0", v1Info.ContentHash);
        await fixture.FrontierStore.SubmitAsync(
            runA1Id,
            [new TaskSubmissionItem(MakeTaskSpec(new TenantId("tenant-a"), new SolutionId("sol-a"), new SpiderId("up-spider"), v1Id, "bk-fail-1", maxAttempts: 1), MakeDedupKey(new TenantId("tenant-a"), runA1Id, "dk-fail-1"))],
            ct);
        LeasedTask failTask = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-err"), 1), 1, RunId: runA1Id),
            TimeSpan.FromSeconds(30),
            ct));
        await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(failTask.TaskId, failTask.AttemptEpoch, failTask.RunGeneration ?? new RunGeneration(0), new AttemptOutcome(AttemptOutcomeKind.PermanentFailure, TaskEffects.Empty, "Http500", "upstream boom"))],
            ct);

        RemoteFailuresCatalogPage currentFails = await fixture.TenantAClient.QueryFailuresAsync(mode: "current", runId: runA1.RunId, ct: ct);
        Assert.Single(currentFails.Items);
        Assert.Equal("bk-fail-1", currentFails.Items[0].BusinessKey);
        RemoteFailuresCatalogPage historyFails = await fixture.TenantAClient.QueryFailuresAsync(mode: "history", runId: runA1.RunId, ct: ct);
        Assert.NotEmpty(historyFails.Items);
        Assert.Contains(historyFails.Items, i => i.ErrorCategory == "Http500");

        // F02: Seed a trigger plan + fired occurrence and verify /v1/plans & /v1/plans/{id}/executions.
        DateTimeOffset fireAt = DateTimeOffset.UtcNow.AddMinutes(-5);
        await fixture.TriggerStore.UpsertPlanAsync(
            new TriggerPlanSpec("plan-alpha", new TenantId("tenant-a"), new SpiderId("up-spider"), "*/5 * * * *", null, SolutionId: new SolutionId("sol-a"), SpiderVersion: v1Id),
            fireAt.AddMinutes(5),
            ct);
        await fixture.TriggerStore.TryFireOccurrenceAsync(
            new TriggerFireRequest(
                "plan-alpha",
                ExpectedScheduleRevision: 1,
                ScheduledFireUtc: fireAt,
                NextFireAtUtc: fireAt.AddMinutes(5),
                FiredAtUtc: fireAt,
                RunRequest: null,
                OverlapPolicy: OverlapPolicy.Allow,
                SkipStatus: "Skipped",
                Reason: "OverlapActiveRun"),
            ct);

        RemotePlansCatalogPage plansPage = await fixture.TenantAClient.QueryPlansAsync(ct: ct);
        Assert.Contains(plansPage.Items, p => p.PlanId == "plan-alpha" && p.LastStatus == "Skipped");
        RemotePlanExecutionsPage execPage = await fixture.TenantAClient.GetPlanExecutionsAsync("plan-alpha", ct: ct);
        Assert.Single(execPage.Items);
        Assert.Equal("OverlapActiveRun", execPage.Items[0].Reason);

        // F03: Verify /v1/resources/snapshot returns governor occupancy + browser sessions cleanly with zero double-counting.
        using IDisposable browserSession = fixture.BrowserTracker.RegisterActiveSession(
            new WorkerIdentity(new WorkerId("api-w"), 1),
            new TenantId("tenant-a"),
            runA1Id,
            new SpiderId("up-spider"),
            DateTimeOffset.UtcNow);
        RemoteResourcesSnapshot resSnap = await fixture.TenantAClient.GetResourcesSnapshotAsync(ct: ct);
        Assert.NotNull(resSnap.BrowserSessions);
        Assert.Equal(1, resSnap.BrowserSessions.ActiveSessionCount);
        Assert.Null(resSnap.TotalHttpInUse);
        Assert.Empty(resSnap.Stages);

        RemoteResourcesSnapshot adminResSnap = await fixture.AdminClient.GetResourcesSnapshotAsync(ct: ct);
        Assert.Equal(0, adminResSnap.TotalHttpInUse);

        // F05: Commit a real object in LocalObjectStore + AssetCatalogStore, read metadata (sanitized) & stream bytes.
        byte[] payload = Encoding.UTF8.GetBytes("maguire-f05-streaming-asset-bytes");
        string shaHex = Convert.ToHexStringLower(SHA256.HashData(payload));
        AssetId assetId = new(shaHex);
        string objKey = $"tenant-a/{shaHex}.txt";
        await using (MemoryStream ms = new(payload))
        {
            await fixture.ObjectStore.PutAsync("assets", objKey, ms, "text/plain", assetId, ct);
        }

        await fixture.AssetCatalogStore.CommitObjectAndReferenceAsync(
            new AssetCommitRequest(
                new TenantId("tenant-a"),
                assetId,
                "local",
                "assets",
                objKey,
                payload.Length,
                "text/plain",
                "https://cdn.example.com/secret/file.txt?signature=top-secret-sig",
                "scope-a",
                ETag: "\"etag-1\"",
                RunId: runA1Id,
                TaskId: failTask.TaskId,
                BusinessKey: "bk-asset-1",
                FileName: "report.txt"),
            ct);

        RemoteRunAssetsPage assetsPage = await fixture.TenantAClient.GetRunAssetsAsync(runA1Id, ct: ct);
        RemoteRunAssetReference assetRef = Assert.Single(assetsPage.Items);
        Assert.Equal("report.txt", assetRef.SafeFileName);
        Assert.Equal(payload.Length, assetRef.LengthBytes);
        string assetJson = JsonSerializer.Serialize(assetsPage);
        Assert.DoesNotContain("top-secret-sig", assetJson, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(objKey, assetJson, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(fixture.ObjectRoot, assetJson, StringComparison.OrdinalIgnoreCase);

        // Re-authenticated streaming content read returns exact bytes & nosniff.
        await using (RemoteAssetContentStream? content = await fixture.TenantAClient.OpenRunAssetContentAsync(runA1Id, assetRef.ReferenceId, ct))
        {
            Assert.NotNull(content);
            Assert.Equal("text/plain", content.ContentType);
            Assert.Equal("report.txt", content.FileName);
            using MemoryStream downloaded = new();
            await content.Stream.CopyToAsync(downloaded, ct);
            Assert.Equal(payload, downloaded.ToArray());
        }

        // Cross-tenant streaming attempt -> 403.
        MaguireApiException assetForbidden = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.TenantBClient.OpenRunAssetContentAsync(runA1Id, assetRef.ReferenceId, ct).AsTask());
        Assert.Equal(HttpStatusCode.Forbidden, assetForbidden.StatusCode);

        // Admin also sees Tenant B's run cleanly.
        Assert.Equal(3, (await fixture.AdminClient.GetRunsSummaryAsync(ct: ct)).TotalRunCount);
        Assert.NotNull(runB1);
    }

    [Fact]
    public async Task F06_WhenPackageUploadsDisabled_CapabilityOmitted_AndEndpointReturns404()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using BackendFixture fixture = await BackendFixture.CreateAsync(BackendKind.Sqlite, enableUploads: false, maxUploadBytes: 1024 * 1024, ct);

        JsonElement caps = await fixture.AdminClient.GetCapabilitiesAsync(ct);
        string[] features = caps.GetProperty("features").EnumerateArray().Select(e => e.GetString()!).ToArray();
        Assert.DoesNotContain("package-uploads", features);

        using MemoryStream ms = new([1, 2, 3, 4]);
        MaguireApiException ex = await Assert.ThrowsAsync<MaguireApiException>(() =>
            fixture.AdminClient.UploadSpiderPackageAsync(ms, "disabled.spider", ct: ct).AsTask());
        Assert.Equal(HttpStatusCode.NotFound, ex.StatusCode);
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

    private static string MinimalSpiderCode(string ns, string spiderId, string opId) => $$"""
        using System.Threading;
        using System.Threading.Tasks;
        using Maguire.Sdk;

        namespace {{ns}};

        public sealed record PingInput(string Value);
        public sealed record PingOutput(string Value);

        [Spider("{{spiderId}}")]
        public sealed class TestSpider : Spider
        {
            [SpiderOperation("{{opId}}", IsOpenApi = true)]
            public ValueTask<PingOutput> PingAsync(PingInput input, SpiderContext context, CancellationToken ct) =>
                ValueTask.FromResult(new PingOutput(input.Value));
        }
        """;

    private static void CopyDirectory(string sourceDir, string targetDir)
    {
        Directory.CreateDirectory(targetDir);
        foreach (string file in Directory.GetFiles(sourceDir))
        {
            File.Copy(file, Path.Combine(targetDir, Path.GetFileName(file)), overwrite: true);
        }

        foreach (string dir in Directory.GetDirectories(sourceDir))
        {
            CopyDirectory(dir, Path.Combine(targetDir, Path.GetFileName(dir)));
        }
    }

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

    private sealed class XunitLoggerProvider : ILoggerProvider
    {
        public ILogger CreateLogger(string categoryName) => new XunitLogger(categoryName);
        public void Dispose() { }

        private sealed class XunitLogger(string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Error;

            public void Log<TState>(LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                TestContext.Current.TestOutputHelper?.WriteLine($"[{logLevel}] {category}: {formatter(state, exception)} {exception}");
            }
        }
    }

    private sealed class BackendFixture : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDbName;
        private readonly Npgsql.NpgsqlDataSource? _pgDataSource;
        private readonly string _connString;
        private readonly BackendKind _kind;

        private BackendFixture(
            BackendKind kind,
            string tempRoot,
            string packagesRoot,
            string objectRoot,
            string connString,
            string? pgAdminConn,
            string? pgDbName,
            Npgsql.NpgsqlDataSource? pgDataSource,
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
            IObjectStore objectStore,
            IBrowserSessionTracker browserTracker)
        {
            _kind = kind;
            TempRoot = tempRoot;
            PackagesRoot = packagesRoot;
            ObjectRoot = objectRoot;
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
            ObjectStore = objectStore;
            BrowserTracker = browserTracker;

            AdminClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = AdminToken });
            TenantAClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantAToken });
            TenantBClient = new RemoteMaguireClient(new RemoteMaguireClientOptions { BaseAddress = new Uri(baseUrl), BearerToken = TenantBToken });
        }

        public string TempRoot { get; }
        public string PackagesRoot { get; }
        public string ObjectRoot { get; }
        public string BaseUrl { get; }
        public string GrpcUrl { get; }
        public IClusterCoordinator Coordinator { get; }
        public IOpenControlStore OpenControlStore { get; }
        public IFrontierStore FrontierStore { get; }
        public IRunStore RunStore { get; }
        public ITriggerStore TriggerStore { get; }
        public IAssetCatalogStore AssetCatalogStore { get; }
        public IPluginRegistryStore PluginRegistryStore { get; }
        public IObjectStore ObjectStore { get; }
        public IBrowserSessionTracker BrowserTracker { get; }
        public RemoteMaguireClient AdminClient { get; }
        public RemoteMaguireClient TenantAClient { get; }
        public RemoteMaguireClient TenantBClient { get; }

        public IClusterCoordinator CreateSecondaryCoordinator() =>
            _kind == BackendKind.PostgreSql
                ? new PostgresClusterCoordinator(_pgDataSource!)
                : new SqliteClusterCoordinator(_connString);

        public async Task BackdateWorkerLastSeenAsync(string workerId, DateTimeOffset ts, CancellationToken ct)
        {
            if (_kind == BackendKind.PostgreSql)
            {
                await using Npgsql.NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct);
                await using Npgsql.NpgsqlCommand cmd = new("UPDATE cluster.worker SET last_seen = @ts WHERE worker_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime());
                cmd.Parameters.AddWithValue("@id", workerId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using SqliteConnection conn = new(_connString);
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd = new("UPDATE cluster_worker SET last_seen_utc = @ts WHERE worker_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime().ToString("O"));
                cmd.Parameters.AddWithValue("@id", workerId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        public async Task BackdatePartitionLeaseAsync(int partitionId, DateTimeOffset ts, CancellationToken ct)
        {
            if (_kind == BackendKind.PostgreSql)
            {
                await using Npgsql.NpgsqlConnection conn = await _pgDataSource!.OpenConnectionAsync(ct);
                await using Npgsql.NpgsqlCommand cmd = new("UPDATE cluster.partition SET lease_until = @ts WHERE partition_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime());
                cmd.Parameters.AddWithValue("@id", partitionId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            else
            {
                await using SqliteConnection conn = new(_connString);
                await conn.OpenAsync(ct);
                await using SqliteCommand cmd = new("UPDATE cluster_partition SET lease_until_utc = @ts WHERE partition_id = @id;", conn);
                cmd.Parameters.AddWithValue("@ts", ts.ToUniversalTime().ToString("O"));
                cmd.Parameters.AddWithValue("@id", partitionId);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        public static async Task<BackendFixture> CreateAsync(
            BackendKind kind,
            bool enableUploads,
            long maxUploadBytes,
            CancellationToken ct)
        {
            string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_w2_api_{Guid.NewGuid():N}");
            string packagesRoot = Path.Combine(tempRoot, "packages");
            string objectRoot = Path.Combine(tempRoot, "objects");
            Directory.CreateDirectory(packagesRoot);
            Directory.CreateDirectory(objectRoot);

            string? pgAdmin = null;
            string? pgDb = null;
            Npgsql.NpgsqlDataSource? pgDataSource = null;
            string connString;

            IClusterCoordinator coordinator;
            IOpenControlStore openControlStore;
            IFrontierStore frontierStore;
            IRunStore runStore;
            ITriggerStore triggerStore;
            IAssetCatalogStore assetCatalogStore;
            IPluginRegistryStore pluginRegistryStore;

            if (kind == BackendKind.PostgreSql)
            {
                (pgAdmin, pgDb, connString) = await DynamicPluginBuildHelper.CreateEphemeralPgDatabaseAsync("maguire_w2", ct);
                pgDataSource = Npgsql.NpgsqlDataSource.Create(connString);
                await PostgresDatabaseMigrator.MigrateAsync(pgDataSource, ct);
                PostgresFrontierStore pgFrontier = new(pgDataSource);
                coordinator = new PostgresClusterCoordinator(pgDataSource);
                openControlStore = new PostgresOpenControlStore(pgDataSource);
                frontierStore = pgFrontier;
                runStore = pgFrontier;
                triggerStore = new PostgresTriggerStore(pgDataSource);
                assetCatalogStore = new PostgresAssetCatalogStore(pgDataSource);
                pluginRegistryStore = new PostgresPluginRegistryStore(pgDataSource);
            }
            else
            {
                connString = $"Data Source={Path.Combine(tempRoot, "w2.db")};Mode=ReadWriteCreate;Cache=Shared";
                await SqliteDatabaseMigrator.MigrateAsync(connString, ct);
                SqliteFrontierStore sqFrontier = new(connString);
                coordinator = new SqliteClusterCoordinator(connString);
                openControlStore = new SqliteOpenControlStore(connString);
                frontierStore = sqFrontier;
                runStore = sqFrontier;
                triggerStore = new SqliteTriggerStore(connString);
                assetCatalogStore = new SqliteAssetCatalogStore(connString);
                pluginRegistryStore = new SqlitePluginRegistryStore(connString);
            }

            try
            {
                LocalObjectStore objectStore = new(new LocalObjectStoreOptions { RootDirectory = objectRoot });
                BrowserSessionRegistry browserTracker = new();
                InMemoryQuotaGrantAuthority quotaAuthority = new();
                ClusterResourceGovernor governor = new(
                    new WorkerIdentity(new WorkerId("api-w"), 1),
                    quotaAuthority,
                    new ClusterResourceGovernorOptions { BrowserSessionTracker = browserTracker });
                AuthoritativePluginRegistry pluginRegistry = new(pluginRegistryStore, new CollectibleAlcPluginLoader());

                MaguireApiSecurityOptions security = new();
                security.AddApiKey(AdminToken, "tenant-admin", isOperatorAdmin: true, "spiders:write", "runs:write", "policies:write", "secrets:write", "cluster:write");
                security.AddApiKey(TenantAToken, "tenant-a", isOperatorAdmin: false, "runs:write", "policies:write", "secrets:write");
                security.AddApiKey(TenantBToken, "tenant-b", isOperatorAdmin: false, "runs:write", "policies:write", "secrets:write");

                MaguireServerOptions serverOpts = new()
                {
                    Storage = kind == BackendKind.PostgreSql ? MaguireStorageProvider.Postgres : MaguireStorageProvider.Sqlite,
                    PackagesRoot = packagesRoot,
                    EnablePackageUploads = enableUploads,
                    MaxPackageUploadBytes = maxUploadBytes,
                    WorkerStaleThreshold = TimeSpan.FromSeconds(30),
                };

                WebApplicationBuilder builder = WebApplication.CreateBuilder();
                builder.Logging.ClearProviders();
                builder.Logging.AddProvider(new XunitLoggerProvider());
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

                if (kind == BackendKind.PostgreSql)
                {
                    PostgresDeliveryStore delivery = new(pgDataSource!);
                    builder.Services.AddSingleton<IOutboxStore>(delivery);
                    builder.Services.AddSingleton<ISubscriptionStore>(delivery);
                }
                else
                {
                    SqliteDeliveryStore delivery = new(connString);
                    builder.Services.AddSingleton<IOutboxStore>(delivery);
                    builder.Services.AddSingleton<ISubscriptionStore>(delivery);
                }

                WebApplication app = builder.Build();
                app.UseMaguireOpenControlAuth();
                app.MapMaguireOpenControlEndpoints();
                await app.StartAsync(ct);

                string[] addresses = app.Services.GetRequiredService<IServer>()
                    .Features.Get<IServerAddressesFeature>()!
                    .Addresses.ToArray();
                string url = addresses[0];
                string grpcUrl = addresses[1];

                return new BackendFixture(
                    kind,
                    tempRoot,
                    packagesRoot,
                    objectRoot,
                    connString,
                    pgAdmin,
                    pgDb,
                    pgDataSource,
                    app,
                    url,
                    grpcUrl,
                    coordinator,
                    openControlStore,
                    frontierStore,
                    runStore,
                    triggerStore,
                    assetCatalogStore,
                    pluginRegistryStore,
                    objectStore,
                    browserTracker);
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
