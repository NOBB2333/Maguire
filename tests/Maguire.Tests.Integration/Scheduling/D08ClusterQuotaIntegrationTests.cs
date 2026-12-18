using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Tests.Integration.Persistence;
using Maguire.Transport.Http;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Scheduling;

public sealed class D08ClusterQuotaIntegrationTests(ITestOutputHelper output)
{
    private static async ValueTask<FrontierStoreFixture> CreatePgFixtureAsync(CancellationToken ct) =>
        await FrontierStoreFixture.CreateAsync(StoreBackend.PostgreSql, ct);

    [Fact]
    public async Task D08_FourWorkers_OversubscribedHierarchy_And_CrossCuttingSource_NeverOverIssues_ObserverOnAndOff()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await RunOversubscribedHierarchyScenarioAsync(enableObserver: true, ct);
        await RunOversubscribedHierarchyScenarioAsync(enableObserver: false, ct);
    }

    private async Task RunOversubscribedHierarchyScenarioAsync(bool enableObserver, CancellationToken ct)
    {
        await using FrontierStoreFixture pgFixture = await CreatePgFixtureAsync(ct);
        await PostgresDatabaseMigrator.MigrateAsync(pgFixture.ConnectionString, ct);

        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions
        {
            SignatureWindow = TimeSpan.FromSeconds(5),
        }, ct);

        await using PostgresQuotaGrantAuthority adminAuthority = new(pgFixture.ConnectionString);

        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        ResourceScopeKey tenantA = new(ResourceScopeKind.Tenant, "tenant-a");
        ResourceScopeKey tenantB = new(ResourceScopeKind.Tenant, "tenant-b");
        ResourceScopeKey tenantC = new(ResourceScopeKind.Tenant, "tenant-c");
        ResourceScopeKey spiderPrice = new(ResourceScopeKind.Spider, "price");
        ResourceScopeKey run1Scope = new(ResourceScopeKind.Run, "1");
        ResourceScopeKey run2Scope = new(ResourceScopeKind.Run, "2");
        ResourceScopeKey sharedSource = new(ResourceScopeKind.Source, "shared-api");

        // Nominal tenant sum = 5 + 8 + 10 = 23 > Global 16; Spider "price" = 3 < Run1(2)+Run2(2)=4; shared-api = 6 cross-tenant.
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), 16, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantA, new PolicyRevision(1), 5, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantB, new PolicyRevision(1), 8, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(tenantC, new PolicyRevision(1), 10, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(spiderPrice, new PolicyRevision(1), 3, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(run1Scope, new PolicyRevision(1), 2, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(run2Scope, new PolicyRevision(1), 2, null, null), ct);
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(sharedSource, new PolicyRevision(1), 6, null, null), ct);

        EndpointSecurityPolicy securityPolicy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
        };
        EndpointSecurityValidator validator = new(securityPolicy);
        ScopePeakTracker tracker = new();

        WorkerClusterNode[] workers = new WorkerClusterNode[4];
        for (int i = 0; i < workers.Length; i++)
        {
            WorkerIdentity wid = new(new WorkerId($"worker-{i + 1}"), 1);
            PostgresQuotaGrantAuthority workerAuth = new(pgFixture.ConnectionString);
            ClusterResourceGovernor governor = new(wid, workerAuth, new ClusterResourceGovernorOptions
            {
                GrantBatchSize = 2,
                GrantTtl = TimeSpan.FromSeconds(15),
            });
            HttpTransport rawTransport = new(new HttpTransportOptions(), validator);
            ScopeInstrumentedTransport transport = new(rawTransport, tracker);
            InMemorySessionManager sessions = new();
            RecordingExecutionObserver? recorder = enableObserver ? new RecordingExecutionObserver() : null;
            IExecutionObserver? observer = recorder is not null ? new FaultIsolatedExecutionObserver([recorder]) : null;
            RequestExecutor executor = new(governor, sessions, transport, observer, new RequestExecutorOptions
            {
                DefaultBaseUri = server.BaseUri,
            });
            workers[i] = new WorkerClusterNode(wid, workerAuth, governor, rawTransport, executor, recorder);
        }

        try
        {
            List<WorkloadTask> workload = [];

            int taskSeq = 1;
            for (int i = 0; i < 16; i++)
            {
                workload.Add(new WorkloadTask(
                    "tenant-a", "sol-1", "price", RunId: (i % 2) + 1,
                    SourceId: i % 2 == 0 ? "shared-api" : "tenant-a-only",
                    Kind: WorkloadKind.SlowStream, Index: taskSeq++));
            }

            for (int i = 0; i < 20; i++)
            {
                workload.Add(new WorkloadTask(
                    "tenant-b", "sol-1", "catalog", RunId: 3,
                    SourceId: i % 2 == 0 ? "shared-api" : "tenant-b-only",
                    Kind: i % 5 == 0 ? WorkloadKind.Redirect : WorkloadKind.SlowStream, Index: taskSeq++));
            }

            for (int i = 0; i < 20; i++)
            {
                workload.Add(new WorkloadTask(
                    "tenant-c", "sol-1", "logistics", RunId: 4,
                    SourceId: i % 2 == 0 ? "shared-api" : "tenant-c-only",
                    Kind: i % 4 == 0 ? WorkloadKind.SessionPost : WorkloadKind.SlowStream, Index: taskSeq++));
            }

            workload.Add(new WorkloadTask("tenant-b", "sol-1", "catalog", 3, "shared-api", WorkloadKind.FlakyRetry, taskSeq++));

            int workerIdx = 0;
            await Parallel.ForEachAsync(
                workload,
                new ParallelOptions { MaxDegreeOfParallelism = 32, CancellationToken = ct },
                async (task, token) =>
                {
                    int w = (Interlocked.Increment(ref workerIdx) & int.MaxValue) % workers.Length;
                    WorkerClusterNode node = workers[w];
                    RequestExecutionContext ctx = new(
                        new TenantId(task.TenantId),
                        new SolutionId(task.SolutionId),
                        new SpiderId(task.SpiderId),
                        new SpiderVersionId("D08.Pkg", "1.0.0", "sha256:d08"),
                        new RunId(task.RunId),
                        new GlobalTaskId(task.Index + 100),
                        new AttemptEpoch(1),
                        node.Identity,
                        null,
                        token);

                    Dictionary<string, IReadOnlyList<string>> scopeHeaders = new(StringComparer.OrdinalIgnoreCase)
                    {
                        ["X-Scope-Tenant"] = [task.TenantId],
                        ["X-Scope-Spider"] = [task.SpiderId],
                        ["X-Scope-Run"] = [task.RunId.ToString(CultureInfo.InvariantCulture)],
                    };

                    switch (task.Kind)
                    {
                        case WorkloadKind.SlowStream:
                        {
                            RequestTarget target = RequestTarget.ForSource(task.SourceId, $"{server.BaseUri}api/slow-stream?chunks=3&chunkSize=512&delayMs=20");
                            RequestSpec spec = new("GET", new Uri($"{server.BaseUri}api/slow-stream?chunks=3&chunkSize=512&delayMs=20"), target, headers: scopeHeaders, responseMode: ResponseMode.Stream);
                            await using TransportResponse resp = await node.Executor.ExecuteAsync(ctx, spec, token);
                            Assert.Equal(200, resp.Metadata.StatusCode);
                            Stream stream = resp.Body.OpenStream();
                            byte[] buffer = new byte[2048];
                            int totalRead = 0;
                            while (true)
                            {
                                int n = await stream.ReadAsync(buffer, token);
                                if (n == 0)
                                {
                                    break;
                                }

                                totalRead += n;
                            }

                            Assert.Equal(3 * 512, totalRead);
                            break;
                        }
                        case WorkloadKind.Redirect:
                        {
                            RequestTarget target = RequestTarget.ForSource(task.SourceId, $"{server.BaseUri}api/redirect/same-origin");
                            RequestSpec spec = new("GET", new Uri($"{server.BaseUri}api/redirect/same-origin"), target, headers: scopeHeaders);
                            await using TransportResponse resp = await node.Executor.ExecuteAsync(ctx, spec, token);
                            Assert.Equal(200, resp.Metadata.StatusCode);
                            break;
                        }
                        case WorkloadKind.FlakyRetry:
                        {
                            RequestTarget target = RequestTarget.ForSource(task.SourceId, $"{server.BaseUri}api/flaky/d08-flaky?failures=1");
                            RequestSpec spec = new(
                                "GET",
                                new Uri($"{server.BaseUri}api/flaky/d08-flaky?failures=1"),
                                target,
                                headers: scopeHeaders,
                                retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(5), TimeSpan.FromMilliseconds(20)));
                            await using TransportResponse resp = await node.Executor.ExecuteAsync(ctx, spec, token);
                            Assert.Equal(200, resp.Metadata.StatusCode);
                            break;
                        }
                        case WorkloadKind.SessionPost:
                        {
                            RequestTarget sessTarget = RequestTarget.ForSource(task.SourceId, $"{server.BaseUri}api/session", sessionId: $"sess-{task.Index}");
                            await using TransportResponse sessResp = await node.Executor.ExecuteAsync(ctx, sessTarget, b =>
                            {
                                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture);
                                string sig = ComputeHmacHex("maguire-v1-secret", $"d08|{ts}");
                                b.WithMethod("GET")
                                    .WithHeader("X-Client-Id", "d08")
                                    .WithHeader("X-Timestamp-Ms", ts)
                                    .WithHeader("X-Sign-V1", sig)
                                    .WithHeader("X-Scope-Tenant", task.TenantId)
                                    .WithHeader("X-Scope-Spider", task.SpiderId)
                                    .WithHeader("X-Scope-Run", task.RunId.ToString(CultureInfo.InvariantCulture));
                            }, token);
                            Assert.Equal(200, sessResp.Metadata.StatusCode);
                            break;
                        }
                    }
                });

            foreach (WorkerClusterNode node in workers)
            {
                await node.Governor.FlushSettlementsAsync(ct);
                await node.Governor.RecallUnusedCreditsAsync(null, ct);
            }

            long serverMaxInFlight = server.Stats.MaxObservedInFlight;
            int maxGlobal = tracker.GetMax("global");
            int maxTenantA = tracker.GetMax("tenant:tenant-a");
            int maxTenantB = tracker.GetMax("tenant:tenant-b");
            int maxTenantC = tracker.GetMax("tenant:tenant-c");
            int maxSpiderPrice = tracker.GetMax("spider:price");
            int maxSharedSource = tracker.GetMax("source:shared-api");

            output.WriteLine(
                $"D08 Observer={enableObserver}: ServerPeak={serverMaxInFlight}, Global={maxGlobal}/16, TenantA={maxTenantA}/5, TenantB={maxTenantB}/8, TenantC={maxTenantC}/10, SpiderPrice={maxSpiderPrice}/3, SharedSource={maxSharedSource}/6");

            Assert.True(serverMaxInFlight <= 16, $"Server max in-flight {serverMaxInFlight} exceeded Global=16");
            Assert.True(maxGlobal <= 16);
            Assert.True(maxTenantA <= 5);
            Assert.True(maxTenantB <= 8);
            Assert.True(maxTenantC <= 10);
            Assert.True(maxSpiderPrice <= 3);
            Assert.True(maxSharedSource <= 6);

            Assert.Equal(0, (await adminAuthority.GetPolicySnapshotAsync(globalScope, ct))!.CurrentInFlight);
            Assert.Equal(0, (await adminAuthority.GetPolicySnapshotAsync(sharedSource, ct))!.CurrentInFlight);
        }
        finally
        {
            foreach (WorkerClusterNode node in workers)
            {
                await node.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task D08_Dynamic_Policy_Reduction_16_To_6_Drains_Twelve_InFlight_Streams_Without_Abort()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture pgFixture = await CreatePgFixtureAsync(ct);
        await PostgresDatabaseMigrator.MigrateAsync(pgFixture.ConnectionString, ct);

        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);
        await using PostgresQuotaGrantAuthority adminAuthority = new(pgFixture.ConnectionString);
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await adminAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), 16, null, null), ct);

        EndpointSecurityValidator validator = new(new EndpointSecurityPolicy
        {
            AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
        });

        WorkerClusterNode[] workers = new WorkerClusterNode[4];
        for (int i = 0; i < 4; i++)
        {
            WorkerIdentity wid = new(new WorkerId($"drain-worker-{i + 1}"), 1);
            PostgresQuotaGrantAuthority workerAuth = new(pgFixture.ConnectionString);
            ClusterResourceGovernor governor = new(wid, workerAuth, new ClusterResourceGovernorOptions
            {
                GrantBatchSize = 2,
                GrantTtl = TimeSpan.FromSeconds(30),
            });
            HttpTransport transport = new(new HttpTransportOptions(), validator);
            RequestExecutor executor = new(governor, new InMemorySessionManager(), transport, options: new RequestExecutorOptions
            {
                DefaultBaseUri = server.BaseUri,
            });
            workers[i] = new WorkerClusterNode(wid, workerAuth, governor, transport, executor, null);
        }

        try
        {
            const string holdId = "d08-drain";
            server.Stats.CreateHoldGate(holdId);
            TaskCompletionSource releaseStreamsTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            int startedReading = 0;
            TaskCompletionSource allTwelveInFlightTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

            Task<int>[] wave1Tasks = new Task<int>[12];
            for (int i = 0; i < 12; i++)
            {
                int idx = i;
                WorkerClusterNode node = workers[idx % 4];
                wave1Tasks[idx] = Task.Run(async () =>
                {
                    RequestExecutionContext ctx = new(
                        new TenantId("t-drain"),
                        new SolutionId("s-drain"),
                        new SpiderId("sp-drain"),
                        new SpiderVersionId("Drain.Pkg", "1.0.0", "sha256:drain"),
                        new RunId(100),
                        new GlobalTaskId(idx + 1),
                        new AttemptEpoch(1),
                        node.Identity,
                        null,
                        ct);

                    RequestTarget target = RequestTarget.ForSource("drain-src", $"{server.BaseUri}api/slow-stream?chunks=6&chunkSize=512&delayMs=5&holdId={holdId}");
                    RequestSpec spec = new("GET", new Uri($"{server.BaseUri}api/slow-stream?chunks=6&chunkSize=512&delayMs=5&holdId={holdId}"), target, responseMode: ResponseMode.Stream);
                    await using TransportResponse resp = await node.Executor.ExecuteAsync(ctx, spec, ct);
                    Assert.Equal(200, resp.Metadata.StatusCode);

                    Stream stream = resp.Body.OpenStream();
                    byte[] buf = new byte[1024];
                    int firstRead = await stream.ReadAsync(buf, ct);
                    int total = firstRead;

                    if (Interlocked.Increment(ref startedReading) == 12)
                    {
                        allTwelveInFlightTcs.TrySetResult();
                    }

                    await releaseStreamsTcs.Task.WaitAsync(ct);

                    while (true)
                    {
                        int n = await stream.ReadAsync(buf, ct);
                        if (n == 0)
                        {
                            break;
                        }

                        total += n;
                    }

                    return total;
                }, ct);
            }

            await allTwelveInFlightTcs.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
            Assert.Equal(12, server.Stats.CurrentInFlight);

            // Reduce Global 16 -> 6 while 12 requests are actively in flight!
            ResourcePolicySnapshot drainingSnap = await workers[0].Governor.UpdatePolicyAsync(
                new ResourceQuotaPolicy(globalScope, new PolicyRevision(2), 6, null, null), ct);

            Assert.Equal(PolicyEnforcementState.Draining, drainingSnap.Policy.State);
            Assert.True(drainingSnap.CurrentInFlight >= 12 && drainingSnap.CurrentInFlight <= 16);
            Assert.Equal(0, drainingSnap.AvailableConcurrency);

            foreach (WorkerClusterNode node in workers)
            {
                await node.Governor.RecallUnusedCreditsAsync(null, ct);
                Assert.Equal(0, node.Governor.CachedUnusedCreditCount);
            }

            ResourcePolicySnapshot? afterRecallSnap = await workers[0].Governor.GetPolicySnapshotAsync(globalScope, ct);
            Assert.NotNull(afterRecallSnap);
            Assert.Equal(PolicyEnforcementState.Draining, afterRecallSnap.Policy.State);
            Assert.Equal(12, afterRecallSnap.CurrentInFlight);

            int wave2AdmittedWhileOverLimit = 0;
            Task[] wave2Tasks = new Task[8];
            for (int i = 0; i < 8; i++)
            {
                int idx = i;
                WorkerClusterNode node = workers[idx % 4];
                wave2Tasks[idx] = Task.Run(async () =>
                {
                    RequestExecutionContext ctx = new(
                        new TenantId("t-drain"),
                        new SolutionId("s-drain"),
                        new SpiderId("sp-drain"),
                        new SpiderVersionId("Drain.Pkg", "1.0.0", "sha256:drain"),
                        new RunId(101),
                        new GlobalTaskId(200 + idx),
                        new AttemptEpoch(1),
                        node.Identity,
                        null,
                        ct);

                    RequestTarget target = RequestTarget.ForSource("drain-src", $"{server.BaseUri}api/slow-stream?chunks=4&chunkSize=512&delayMs=25");
                    RequestSpec spec = new("GET", new Uri($"{server.BaseUri}api/slow-stream?chunks=4&chunkSize=512&delayMs=25"), target, responseMode: ResponseMode.Stream);
                    await using TransportResponse resp = await node.Executor.ExecuteAsync(ctx, spec, ct);
                    if (!releaseStreamsTcs.Task.IsCompleted)
                    {
                        Interlocked.Increment(ref wave2AdmittedWhileOverLimit);
                    }

                    Stream stream = resp.Body.OpenStream();
                    byte[] buf = new byte[1024];
                    int total = 0;
                    while (true)
                    {
                        int n = await stream.ReadAsync(buf, ct);
                        if (n == 0)
                        {
                            break;
                        }

                        total += n;
                    }

                    Assert.Equal(4 * 512, total);
                }, ct);
            }

            await Task.Delay(120, ct);
            Assert.Equal(0, wave2AdmittedWhileOverLimit);
            Assert.Equal(12, server.Stats.MaxObservedInFlight);

            releaseStreamsTcs.SetResult();
            server.Stats.ReleaseHoldGate(holdId);
            int[] wave1Bytes = await Task.WhenAll(wave1Tasks);
            Assert.All(wave1Bytes, static b => Assert.Equal(6 * 512, b));

            await Task.WhenAll(wave2Tasks);

            foreach (WorkerClusterNode node in workers)
            {
                await node.Governor.FlushSettlementsAsync(ct);
                await node.Governor.RecallUnusedCreditsAsync(null, ct);
            }

            ResourcePolicySnapshot? satisfiedSnap = await workers[0].Governor.GetPolicySnapshotAsync(globalScope, ct);
            Assert.NotNull(satisfiedSnap);
            Assert.Equal(PolicyEnforcementState.Satisfied, satisfiedSnap.Policy.State);
            Assert.Equal(0, satisfiedSnap.CurrentInFlight);
            Assert.Equal(12, server.Stats.MaxObservedInFlight);
            output.WriteLine($"D08 16->6 Drain: Peak={server.Stats.MaxObservedInFlight}, Wave2DuringDrain={wave2AdmittedWhileOverLimit}, FinalState={satisfiedSnap.Policy.State}");
        }
        finally
        {
            foreach (WorkerClusterNode node in workers)
            {
                await node.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task P17_Four_Concurrent_Coordinators_Trigger_Twenty_Due_Plans_With_Zero_Duplicates_In_Postgres16()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture pgFixture = await CreatePgFixtureAsync(ct);
        await PostgresDatabaseMigrator.MigrateAsync(pgFixture.ConnectionString, ct);

        DateTimeOffset t0 = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        DateTimeOffset dueAt = t0.AddMinutes(1);

        await using PostgresTriggerStore setupStore = new(pgFixture.ConnectionString);
        for (int i = 0; i < 20; i++)
        {
            await setupStore.UpsertPlanAsync(
                new TriggerPlanSpec(
                    $"pg-plan-{i:D2}",
                    new TenantId("t-trig"),
                    new SpiderId("sp-trig"),
                    CronExpression: "* * * * *",
                    Interval: null,
                    TimeZoneId: "UTC",
                    Enabled: true,
                    SolutionId: new SolutionId("sol-trig"),
                    SpiderVersion: new SpiderVersionId("Trig.Pkg", "1.0.0", "sha256:trig")),
                initialNextFireAtUtc: dueAt,
                ct: ct);
        }

        PostgresTriggerStore[] stores = new PostgresTriggerStore[4];
        CronTriggerEngine[] engines = new CronTriggerEngine[4];
        for (int i = 0; i < 4; i++)
        {
            stores[i] = new PostgresTriggerStore(pgFixture.ConnectionString);
            engines[i] = new CronTriggerEngine(stores[i]);
        }

        try
        {
            using Barrier startBarrier = new(4);
            DateTimeOffset evalUtc = dueAt.AddSeconds(1);

            Task<int>[] coordinatorTasks = Enumerable.Range(0, 4).Select(i => Task.Run(async () =>
            {
                startBarrier.SignalAndWait(ct);
                return await engines[i].TriggerDuePlansAsync(evalUtc, ct);
            }, ct)).ToArray();

            int[] counts = await Task.WhenAll(coordinatorTasks);
            int totalFired = counts.Sum();
            output.WriteLine($"P17 4-Coordinator PG16 race counts: [{string.Join(", ", counts)}] => Total={totalFired}");

            Assert.Equal(20, totalFired);

            await using NpgsqlConnection conn = new(pgFixture.ConnectionString);
            await conn.OpenAsync(ct);
            await using NpgsqlCommand runCountCmd = new("SELECT COUNT(*) FROM runtime.run;", conn);
            long runCount = Convert.ToInt64(await runCountCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);

            await using NpgsqlCommand occCountCmd = new("SELECT COUNT(*) FROM runtime.plan_occurrence;", conn);
            long occCount = Convert.ToInt64(await occCountCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);

            Assert.Equal(20L, runCount);
            Assert.Equal(20L, occCount);
        }
        finally
        {
            foreach (PostgresTriggerStore store in stores)
            {
                await store.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task SqliteWal_TriggerStore_Persists_Plans_And_Prevents_Duplicate_And_Overlap_Triggers()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture sqliteFixture = await FrontierStoreFixture.CreateAsync(StoreBackend.Sqlite, ct);
        await SqliteDatabaseMigrator.MigrateAsync(sqliteFixture.ConnectionString, ct);

        DateTimeOffset dueAt = new(2026, 6, 1, 14, 0, 0, TimeSpan.Zero);
        await using SqliteTriggerStore store = new(sqliteFixture.ConnectionString);
        CronTriggerEngine engine = new(store);

        await store.UpsertPlanAsync(new TriggerPlanSpec(
            "sqlite-plan-1",
            new TenantId("t-sq"),
            new SpiderId("sp-sq"),
            CronExpression: null,
            Interval: TimeSpan.FromMinutes(1),
            OverlapPolicy: OverlapPolicy.Forbid), dueAt, ct);

        Assert.Equal(1, await engine.TriggerDuePlansAsync(dueAt.AddSeconds(1), ct));
        Assert.Equal(0, await engine.TriggerDuePlansAsync(dueAt.AddMinutes(1).AddSeconds(1), ct));

        TriggerPlanStateRecord? state = await store.GetPlanAsync("sqlite-plan-1", ct);
        Assert.NotNull(state);
        Assert.Equal(dueAt.AddMinutes(2), state.NextFireAtUtc);
    }

    [Fact]
    public async Task Q09_D08_Sixteen_Concurrent_Callers_GrantBatchSizeOne_With_Yield_Zero_False_Expiry()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture pgFixture = await CreatePgFixtureAsync(ct);
        await PostgresDatabaseMigrator.MigrateAsync(pgFixture.ConnectionString, ct);

        await using PostgresQuotaGrantAuthority pgAuthority = new(pgFixture.ConnectionString);
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await pgAuthority.UpsertPolicyAsync(new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 4, null, null), ct);

        WorkerIdentity worker = new(new WorkerId("q09-race-worker"), 1);
        YieldingAuthorityProxy yieldingAuth = new(pgAuthority);
        await using ClusterResourceGovernor governor = new(worker, yieldingAuth, new ClusterResourceGovernorOptions
        {
            GrantBatchSize = 1,
            GrantTtl = TimeSpan.FromSeconds(15),
        });

        int inFlight = 0;
        int maxObserved = 0;
        ConcurrentQueue<Exception> exceptions = new();
        using Barrier barrier = new(16);

        Task[] tasks = Enumerable.Range(0, 16).Select(_ => Task.Run(async () =>
        {
            try
            {
                barrier.SignalAndWait(ct);
                for (int round = 0; round < 5; round++)
                {
                    HttpAdmissionRequest req = new(
                        new TenantId("t-q09"),
                        new SolutionId("s-q09"),
                        new SpiderId("sp-q09"),
                        new RunId(1),
                        RequestTarget.ForSource("q09-src", "http://127.0.0.1/item"),
                        worker,
                        EstimatedResponseBytes: 0,
                        ConsumeRateToken: false);

                    await using IResourcePermit permit = await governor.AcquireHttpPermitAsync(req, ct);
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
                }
            }
            catch (Exception ex)
            {
                exceptions.Enqueue(ex);
            }
        }, ct)).ToArray();

        await Task.WhenAll(tasks);
        await governor.FlushSettlementsAsync(ct);

        Assert.Empty(exceptions);
        Assert.InRange(maxObserved, 1, 4);
        QuotaScopeOccupancy? finalOcc = await pgAuthority.GetScopeOccupancyAsync(globalScope, ct);
        Assert.NotNull(finalOcc);
        Assert.Equal(0, finalOcc.ActiveConcurrency);
        Assert.Equal(4, finalOcc.AvailableConcurrency);
    }

    private sealed class YieldingAuthorityProxy(IQuotaGrantAuthority inner) : IQuotaGrantAuthority
    {
        public ValueTask<ResourcePolicySnapshot> UpsertPolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) =>
            inner.UpsertPolicyAsync(policy, ct);
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetPolicySnapshotAsync(scope, ct);
        public ValueTask<QuotaScopeOccupancy?> GetScopeOccupancyAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetScopeOccupancyAsync(scope, ct);
        public async ValueTask<QuotaGrantReceipt> TryAcquireGrantAsync(QuotaGrantRequest request, CancellationToken ct = default)
        {
            QuotaGrantReceipt receipt = await inner.TryAcquireGrantAsync(request, ct).ConfigureAwait(false);
            await Task.Yield();
            return receipt;
        }
        public ValueTask ReturnCreditsAsync(string grantId, WorkerIdentity worker, int completedCount, int unusedReturnedCount, CancellationToken ct = default) =>
            inner.ReturnCreditsAsync(grantId, worker, completedCount, unusedReturnedCount, ct);
        public ValueTask<int> SweepExpiredGrantsAsync(DateTimeOffset utcNow, CancellationToken ct = default) =>
            inner.SweepExpiredGrantsAsync(utcNow, ct);
        public ValueTask<int> ConfirmWorkerStoppedAsync(WorkerIdentity stoppedWorker, CancellationToken ct = default) =>
            inner.ConfirmWorkerStoppedAsync(stoppedWorker, ct);
    }

    private enum WorkloadKind
    {
        SlowStream,
        Redirect,
        FlakyRetry,
        SessionPost,
    }

    private sealed record WorkloadTask(
        string TenantId,
        string SolutionId,
        string SpiderId,
        long RunId,
        string SourceId,
        WorkloadKind Kind,
        int Index);

    private sealed class WorkerClusterNode(
        WorkerIdentity identity,
        PostgresQuotaGrantAuthority authority,
        ClusterResourceGovernor governor,
        HttpTransport transport,
        RequestExecutor executor,
        RecordingExecutionObserver? recorder) : IAsyncDisposable
    {
        public WorkerIdentity Identity { get; } = identity;
        public PostgresQuotaGrantAuthority Authority { get; } = authority;
        public ClusterResourceGovernor Governor { get; } = governor;
        public HttpTransport Transport { get; } = transport;
        public RequestExecutor Executor { get; } = executor;
        public RecordingExecutionObserver? Recorder { get; } = recorder;

        public async ValueTask DisposeAsync()
        {
            await Governor.DisposeAsync();
            Transport.Dispose();
            await Authority.DisposeAsync();
        }
    }

    private sealed class ScopeInstrumentedTransport(ITransport inner, ScopePeakTracker tracker) : ITransport
    {
        public async ValueTask<TransportResponse> SendAsync(
            PreparedRequest request,
            TransportContext context,
            CancellationToken ct = default)
        {
            string tenant = request.EffectiveHeaders.TryGetValue("X-Scope-Tenant", out IReadOnlyList<string>? tv) && tv.Count > 0 ? tv[0] : "unknown";
            string spider = request.EffectiveHeaders.TryGetValue("X-Scope-Spider", out IReadOnlyList<string>? sv) && sv.Count > 0 ? sv[0] : "unknown";
            long runId = request.EffectiveHeaders.TryGetValue("X-Scope-Run", out IReadOnlyList<string>? rv) && rv.Count > 0 && long.TryParse(rv[0], out long r) ? r : 0;

            IDisposable scopeGuard = tracker.Enter(tenant, spider, runId, context.Target.SourceId);
            try
            {
                TransportResponse resp = await inner.SendAsync(request, context, ct).ConfigureAwait(false);
                if (resp.Body.Kind == ResponseBodyKind.Streaming)
                {
                    Stream innerStream = resp.Body.TransferStream();
                    TrackingStream wrapped = new(innerStream, scopeGuard);
                    return new TransportResponse(resp.Metadata, ResponseBody.FromStream(wrapped, resp.Body.KnownLength));
                }

                scopeGuard.Dispose();
                return resp;
            }
            catch
            {
                scopeGuard.Dispose();
                throw;
            }
        }

        private sealed class TrackingStream(Stream inner, IDisposable guard) : Stream
        {
            private int _released;

            public override bool CanRead => inner.CanRead;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position { get => inner.Position; set => throw new NotSupportedException(); }
            public override void Flush() => throw new NotSupportedException();
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

            public override int Read(byte[] buffer, int offset, int count)
            {
                int n = inner.Read(buffer, offset, count);
                if (n == 0)
                {
                    ReleaseOnce();
                }

                return n;
            }

            public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                int n = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
                if (n == 0)
                {
                    ReleaseOnce();
                }

                return n;
            }

            public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
                ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    inner.Dispose();
                    ReleaseOnce();
                }

                base.Dispose(disposing);
            }

            public override async ValueTask DisposeAsync()
            {
                await inner.DisposeAsync().ConfigureAwait(false);
                ReleaseOnce();
                await base.DisposeAsync().ConfigureAwait(false);
            }

            private void ReleaseOnce()
            {
                if (Interlocked.Exchange(ref _released, 1) == 0)
                {
                    guard.Dispose();
                }
            }
        }
    }

    private sealed class ScopePeakTracker
    {
        private readonly ConcurrentDictionary<string, int> _current = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, int> _max = new(StringComparer.Ordinal);

        public IDisposable Enter(string tenant, string spider, long runId, string source)
        {
            string[] keys =
            [
                "global",
                $"tenant:{tenant}",
                $"spider:{spider}",
                $"run:{runId}",
                $"source:{source}",
            ];

            foreach (string key in keys)
            {
                int now = _current.AddOrUpdate(key, 1, static (_, c) => c + 1);
                _max.AddOrUpdate(key, now, (_, old) => Math.Max(old, now));
            }

            return new ReleaseScope(this, keys);
        }

        public int GetMax(string key) => _max.GetValueOrDefault(key);

        private void Exit(string[] keys)
        {
            foreach (string key in keys)
            {
                _current.AddOrUpdate(key, 0, static (_, c) => Math.Max(0, c - 1));
            }
        }

        private sealed class ReleaseScope(ScopePeakTracker owner, string[] keys) : IDisposable
        {
            public void Dispose() => owner.Exit(keys);
        }
    }

    private static string ComputeHmacHex(string secret, string message) =>
        Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes(message)));
}
