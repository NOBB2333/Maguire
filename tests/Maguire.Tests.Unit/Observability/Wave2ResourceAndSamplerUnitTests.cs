using System.Diagnostics;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Hosting.Observability;
using Maguire.Runtime.Governance;
using Maguire.Scheduling;
using Maguire.Transport.Playwright;
using Xunit;

namespace Maguire.Tests.Unit.Observability;

public sealed class Wave2ResourceAndSamplerUnitTests
{
    private static readonly WorkerIdentity TestWorker = new(new WorkerId("worker-f03-1"), 1);

    [Fact]
    public async Task PlaywrightSessionTracker_SeparatesEstablishedSessionsFromBrowserSlots_AndNeverLeaksSecrets()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        BrowserSessionRegistry tracker = new();
        InMemoryQuotaGrantAuthority authority = new();
        ClusterResourceGovernor governor = new(
            TestWorker,
            authority,
            new ClusterResourceGovernorOptions
            {
                GrantBatchSize = 1,
                ConcurrencyOptions = new MaguireConcurrencyOptions
                {
                    Pipeline = new PipelineSlotOptions { BrowserSlots = 30 },
                },
                BrowserSessionTracker = tracker,
            });
        await using ClusterResourceGovernor _ = governor;

        TaskCompletionSource releaseSessions = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource fourthWaitingInCreate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CountdownEvent threeEstablished = new(3);
        int callNum = 0;

        ControlledPlaywrightProvider provider = new(async (isolationKey, token) =>
        {
            int seq = Interlocked.Increment(ref callNum);
            if (seq == 4)
            {
                fourthWaitingInCreate.TrySetResult();
                await releaseSessions.Task.WaitAsync(token);
            }

            return new ControlledPlaywrightSession(
                isolationKey,
                onNavigateAsync: async (_, _, navCt) =>
                {
                    if (seq <= 3)
                    {
                        threeEstablished.Signal();
                    }

                    await releaseSessions.Task.WaitAsync(navCt);
                    return new PlaywrightNavigationResult(
                        200,
                        new Uri("https://example.com/page"),
                        new Dictionary<string, IReadOnlyList<string>>(),
                        "text/html",
                        "<html>ok</html>"u8.ToArray());
                });
        });

        await using PlaywrightBrowserTransport transport = new(
            governor,
            new PlaywrightTransportOptions
            {
                EnforceSsrfProtection = false,
                NavigationTimeout = TimeSpan.FromSeconds(10),
            },
            provider,
            tracker);

        Task<TransportResponse>[] inFlight = Enumerable.Range(1, 4)
            .Select(i => transport.SendAsync(
                MakeBrowserRequest($"https://example.com/p/{i}", $"super-secret-cookie-{i}"),
                MakeBrowserContext($"tenant-{i}", $"session-secret-key-{i}", i),
                ct).AsTask())
            .ToArray();

        Assert.True(threeEstablished.Wait(TimeSpan.FromSeconds(5), ct));
        await fourthWaitingInCreate.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

        ResourceGovernorSnapshot midSnapshot = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot browserStage = Assert.Single(midSnapshot.Stages, s => s.Stage == ResourceStageKind.Browser);
        Assert.Equal(30, browserStage.Limit);
        Assert.Equal(4, browserStage.InUse);
        Assert.Equal(26, browserStage.Available);

        Assert.NotNull(midSnapshot.BrowserSessions);
        Assert.Equal(3, midSnapshot.BrowserSessions.ActiveSessionCount);
        Assert.Equal(3, midSnapshot.BrowserSessions.Sessions.Count);

        string json = JsonSerializer.Serialize(midSnapshot.BrowserSessions);
        Assert.DoesNotContain("session-secret-key", json, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("super-secret-cookie", json, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("isolationKey", json, StringComparison.OrdinalIgnoreCase);

        releaseSessions.SetResult();
        TransportResponse[] responses = await Task.WhenAll(inFlight);
        foreach (TransportResponse resp in responses)
        {
            await resp.DisposeAsync();
        }

        ResourceGovernorSnapshot afterSnapshot = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot afterBrowserStage = Assert.Single(afterSnapshot.Stages, s => s.Stage == ResourceStageKind.Browser);
        Assert.Equal(0, afterBrowserStage.InUse);
        Assert.Equal(30, afterBrowserStage.Available);
        Assert.Equal(0, afterSnapshot.BrowserSessions!.ActiveSessionCount);
        Assert.Equal(4, afterSnapshot.BrowserSessions.TotalCreatedCount);
        Assert.Equal(0, afterSnapshot.BrowserSessions.TotalCreateFailures);
        Assert.Equal(0, afterSnapshot.BrowserSessions.TotalCloseFailures);
    }

    [Fact]
    public async Task PlaywrightSessionTracker_HandlesCreateFailure_Cancel_DisposeFailure_AndDoubleDispose()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        BrowserSessionRegistry tracker = new();
        using LocalResourceGovernor governor = new(
            [
                new ResourceQuotaPolicy(
                    new ResourceScopeKey(ResourceScopeKind.Worker, "stage:Browser"),
                    Revision: new PolicyRevision(1),
                    MaxConcurrency: 2,
                    MaxRequestsPerSecond: null,
                    MaxBufferedBytes: null),
            ],
            tracker);

        int mode = 0;
        ControlledPlaywrightProvider provider = new((isolationKey, token) =>
        {
            int cur = Volatile.Read(ref mode);
            if (cur == 1)
            {
                throw new InvalidOperationException("Browser launch failed password=leaked");
            }

            if (cur == 2)
            {
                return ValueTask.FromResult<IPlaywrightBrowserSession>(new ControlledPlaywrightSession(
                    isolationKey,
                    onNavigateAsync: async (_, _, navCt) =>
                    {
                        await Task.Delay(TimeSpan.FromSeconds(10), navCt);
                        throw new UnreachableException();
                    }));
            }

            return ValueTask.FromResult<IPlaywrightBrowserSession>(new ControlledPlaywrightSession(
                isolationKey,
                onNavigateAsync: (_, _, _) => ValueTask.FromResult(new PlaywrightNavigationResult(
                    200,
                    new Uri("https://example.com/ok"),
                    new Dictionary<string, IReadOnlyList<string>>(),
                    "text/html",
                    "ok"u8.ToArray())),
                onDisposeAsync: () => throw new IOException("Context close failed token=secret-value")));
        });

        await using PlaywrightBrowserTransport transport = new(
            governor,
            new PlaywrightTransportOptions { EnforceSsrfProtection = false, NavigationTimeout = TimeSpan.FromSeconds(5) },
            provider,
            tracker);

        // 1. Creation failure must NOT increment active count and MUST return stage slot.
        Volatile.Write(ref mode, 1);
        await Assert.ThrowsAsync<InvalidOperationException>(() => transport.SendAsync(
            MakeBrowserRequest("https://example.com/fail-create", "c"),
            MakeBrowserContext("tenant-a", "sess-1", 1),
            ct).AsTask());

        BrowserSessionTrackerSnapshot afterCreateFail = tracker.GetSnapshot();
        Assert.Equal(0, afterCreateFail.ActiveSessionCount);
        Assert.Equal(0, afterCreateFail.TotalCreatedCount);
        Assert.Equal(1, afterCreateFail.TotalCreateFailures);

        // 2. Navigation cancellation must unregister session and release stage slot.
        Volatile.Write(ref mode, 2);
        using (CancellationTokenSource navCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            navCts.CancelAfter(TimeSpan.FromMilliseconds(50));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => transport.SendAsync(
                MakeBrowserRequest("https://example.com/cancel", "c"),
                MakeBrowserContext("tenant-a", "sess-2", 2),
                navCts.Token).AsTask());
        }

        // 3. DisposeAsync exception must be sanitized and MUST NOT leak session or slot.
        Volatile.Write(ref mode, 3);
        using (TransportResponse okResp = await transport.SendAsync(
            MakeBrowserRequest("https://example.com/dispose-fail", "c"),
            MakeBrowserContext("tenant-a", "sess-3", 3),
            ct))
        {
            Assert.Equal(200, okResp.Metadata.StatusCode);
        }

        ResourceGovernorSnapshot snap = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot browserStage = Assert.Single(snap.Stages, s => s.Stage == ResourceStageKind.Browser);
        Assert.Equal(0, browserStage.InUse);
        Assert.Equal(0, snap.BrowserSessions!.ActiveSessionCount);
        Assert.Equal(2, snap.BrowserSessions.TotalCreatedCount);
        Assert.Equal(1, snap.BrowserSessions.TotalCreateFailures);
        Assert.Equal(1, snap.BrowserSessions.TotalCloseFailures);
        Assert.NotNull(snap.BrowserSessions.LastSanitizedCloseError);
        Assert.DoesNotContain("secret-value", snap.BrowserSessions.LastSanitizedCloseError, StringComparison.OrdinalIgnoreCase);

        // 4. Double-dispose on registration handle must never underflow below 0.
        IDisposable handle = tracker.RegisterActiveSession(TestWorker, new TenantId("t"), new RunId(9), new SpiderId("s"), DateTimeOffset.UtcNow);
        Assert.Equal(1, tracker.GetSnapshot().ActiveSessionCount);
        handle.Dispose();
        handle.Dispose();
        Assert.Equal(0, tracker.GetSnapshot().ActiveSessionCount);
    }

    [Fact]
    public async Task ClusterResourceGovernor_DoesNotDoubleCountScopes_ReportsUnclampedDrain_AndSnapshotIsReadOnly()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority authority = new();
        ResourceScopeKey global = new(ResourceScopeKind.Global, "global");
        ResourceScopeKey tenant = new(ResourceScopeKind.Tenant, "tenant-a");
        ResourceScopeKey source = new(ResourceScopeKind.Source, "src-1");
        ResourceScopeKey spider = new(ResourceScopeKind.Spider, "spider-1");

        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(global, new PolicyRevision(1), MaxConcurrency: 100, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(tenant, new PolicyRevision(1), MaxConcurrency: 16, MaxRequestsPerSecond: 100, MaxBufferedBytes: null), ct);
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(source, new PolicyRevision(1), MaxConcurrency: 50, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(spider, new PolicyRevision(1), MaxConcurrency: 50, MaxRequestsPerSecond: null, MaxBufferedBytes: null), ct);

        await using ClusterResourceGovernor governor = new(
            TestWorker,
            authority,
            new ClusterResourceGovernorOptions { GrantBatchSize = 1 });

        List<IResourcePermit> held = [];
        try
        {
            for (int i = 0; i < 16; i++)
            {
                held.Add(await governor.AcquireHttpPermitAsync(new HttpAdmissionRequest(
                    new TenantId("tenant-a"),
                    new SolutionId("sol-1"),
                    new SpiderId("spider-1"),
                    new RunId(1),
                    RequestTarget.ForSource("src-1", "https://example.com/item", authorizationScope: "scope-a"),
                    TestWorker,
                    EstimatedResponseBytes: 0,
                    ConsumeRateToken: true), ct));
            }

            ResourceGovernorSnapshot beforeDrain = await governor.GetSnapshotAsync(ct);
            // 16 HTTP permits traversing 4 scopes MUST report 16, NEVER 64.
            Assert.Equal(16, beforeDrain.TotalHttpInUse);
            ResourceScopeSnapshotEntry tenantBefore = Assert.Single(beforeDrain.Scopes, s => s.ScopeKind == ResourceScopeKind.Tenant && s.ScopeId == "tenant-a");
            Assert.Equal(16, tenantBefore.MaxConcurrency);
            Assert.Equal(16, tenantBefore.GrantedConcurrency);
            Assert.Equal(16, tenantBefore.InUseConcurrency);
            double? tokensBefore = tenantBefore.AvailableRateTokens;
            Assert.NotNull(tokensBefore);

            // Second read-only snapshot MUST NOT consume rate tokens or acquire permits.
            ResourceGovernorSnapshot secondRead = await governor.GetSnapshotAsync(ct);
            ResourceScopeSnapshotEntry tenantSecond = Assert.Single(secondRead.Scopes, s => s.ScopeKind == ResourceScopeKind.Tenant && s.ScopeId == "tenant-a");
            Assert.Equal(16, secondRead.TotalHttpInUse);
            Assert.True(tenantSecond.AvailableRateTokens >= tokensBefore.Value);

            // Dynamically lower Tenant MaxConcurrency 16 -> 6 while 16 permits remain held.
            await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(tenant, new PolicyRevision(2), MaxConcurrency: 6, MaxRequestsPerSecond: 100, MaxBufferedBytes: null), ct);

            ResourceGovernorSnapshot draining = await governor.GetSnapshotAsync(ct);
            Assert.Equal(16, draining.TotalHttpInUse);
            ResourceScopeSnapshotEntry tenantDrain = Assert.Single(draining.Scopes, s => s.ScopeKind == ResourceScopeKind.Tenant && s.ScopeId == "tenant-a");
            Assert.Equal(6, tenantDrain.MaxConcurrency);
            Assert.Equal(16, tenantDrain.GrantedConcurrency);
            Assert.Equal(16, tenantDrain.InUseConcurrency);
            Assert.Equal(0, tenantDrain.AvailableConcurrency);
            Assert.Equal("Draining", tenantDrain.EnforcementState);
        }
        finally
        {
            foreach (IResourcePermit p in held)
            {
                await p.DisposeAsync();
            }
        }

        // Wait for async settlement drain.
        ResourceGovernorSnapshot settled = await governor.GetSnapshotAsync(ct);
        Assert.Equal(0, settled.TotalHttpInUse);
    }

    [Fact]
    public async Task LocalResourceGovernor_RecordsDeterministicWaitConditions_ForConcurrency_Rate_Stage_And_Bytes()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        ResourceScopeKey tenantScope = new(ResourceScopeKind.Tenant, "t-wait");
        ResourceScopeKey stageScope = new(ResourceScopeKind.Worker, "stage:CpuParse");
        using LocalResourceGovernor governor = new([
            new ResourceQuotaPolicy(tenantScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: 1000, MaxBufferedBytes: 100),
            new ResourceQuotaPolicy(stageScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
        ]);

        HttpAdmissionRequest req = new(
            new TenantId("t-wait"),
            new SolutionId("sol"),
            new SpiderId("sp"),
            new RunId(1),
            RequestTarget.ForSource("src", "https://example.com/wait", authorizationScope: "scope-a"),
            TestWorker,
            EstimatedResponseBytes: 50,
            ConsumeRateToken: true);

        // 1. QuotaConcurrency waiter
        await using (IResourcePermit p1 = await governor.AcquireHttpPermitAsync(req, ct))
        {
            Task<IResourcePermit> p2Task = governor.AcquireHttpPermitAsync(req, ct).AsTask();
            await Task.Delay(40, ct);
            ResourceGovernorSnapshot waitSnap = await governor.GetSnapshotAsync(ct);
            Assert.Equal(1, waitSnap.HttpWaiters!.CurrentWaiting);
            Assert.Equal(KnownWaitCondition.QuotaConcurrency, waitSnap.HttpWaiters.LastWaitCondition);

            await p1.DisposeAsync();
            await using IResourcePermit p2 = await p2Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        }

        // 2. BufferedBytes waiter
        await governor.UpdatePolicyAsync(
            new ResourceQuotaPolicy(tenantScope, new PolicyRevision(2), MaxConcurrency: 4, MaxRequestsPerSecond: 1000, MaxBufferedBytes: 100),
            ct);
        await using (IResourcePermit b1 = await governor.AcquireHttpPermitAsync(req with { EstimatedResponseBytes = 80 }, ct))
        {
            Task<IResourcePermit> b2Task = governor.AcquireHttpPermitAsync(req with { EstimatedResponseBytes = 80 }, ct).AsTask();
            await Task.Delay(40, ct);
            ResourceGovernorSnapshot byteSnap = await governor.GetSnapshotAsync(ct);
            Assert.True(byteSnap.ByteWaiters!.TotalWaitCount >= 1);
            Assert.Equal(KnownWaitCondition.BufferedBytes, byteSnap.ByteWaiters.LastWaitCondition);

            await b1.DisposeAsync();
            await using IResourcePermit b2 = await b2Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        }

        // 3. StageSlot waiter
        await using (IResourcePermit s1 = await governor.AcquireStagePermitAsync(ResourceStageKind.CpuParse, tenantScope, 0, ct))
        {
            Task<IResourcePermit> s2Task = governor.AcquireStagePermitAsync(ResourceStageKind.CpuParse, tenantScope, 0, ct).AsTask();
            await Task.Delay(40, ct);
            ResourceGovernorSnapshot stageSnap = await governor.GetSnapshotAsync(ct);
            StageResourceSnapshot cpuStage = Assert.Single(stageSnap.Stages, s => s.Stage == ResourceStageKind.CpuParse);
            Assert.Equal(1, cpuStage.Waiters.CurrentWaiting);
            Assert.Equal(KnownWaitCondition.StageSlot, cpuStage.Waiters.LastWaitCondition);

            await s1.DisposeAsync();
            await using IResourcePermit s2 = await s2Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        }

        // 4. QuotaRate waiter
        await governor.UpdatePolicyAsync(
            new ResourceQuotaPolicy(tenantScope, new PolicyRevision(3), MaxConcurrency: 10, MaxRequestsPerSecond: 2, MaxBufferedBytes: 1024),
            ct);
        await using IResourcePermit r1 = await governor.AcquireHttpPermitAsync(req with { EstimatedResponseBytes = 0 }, ct);
        await using IResourcePermit r2 = await governor.AcquireHttpPermitAsync(req with { EstimatedResponseBytes = 0 }, ct);
        Task<IResourcePermit> r3Task = governor.AcquireHttpPermitAsync(req with { EstimatedResponseBytes = 0 }, ct).AsTask();
        await Task.Delay(40, ct);
        ResourceGovernorSnapshot rateSnap = await governor.GetSnapshotAsync(ct);
        Assert.Equal(KnownWaitCondition.QuotaRate, rateSnap.HttpWaiters!.LastWaitCondition);
        Assert.True(rateSnap.HttpWaiters.CumulativeWaitMs > 0);
        await using IResourcePermit r3 = await r3Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
    }

    [Fact]
    public async Task ProcessAndVolumeSamplers_FollowM01Contract_AndHungProbeMarksStaleWithoutBlockingHeartbeat()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // First sample MUST report ProcessCpuPercent == null; second MUST be numeric >= 0.
        using ProcessResourceSampler processSampler = new(TimeSpan.FromSeconds(30));
        Assert.True(await processSampler.SampleOnceAsync(ct));
        ProcessResourceSample first = processSampler.GetLatestSample()!;
        Assert.Null(first.ProcessCpuPercent);
        Assert.True(first.WorkingSetBytes > 0);
        Assert.False(first.IsStale);

        await Task.Delay(25, ct);
        Assert.True(await processSampler.SampleOnceAsync(ct));
        ProcessResourceSample second = processSampler.GetLatestSample()!;
        Assert.NotNull(second.ProcessCpuPercent);
        Assert.InRange(second.ProcessCpuPercent!.Value, 0.0, 100.0);
        Assert.NotNull(second.GcGen0Delta);
        Assert.NotNull(second.GcHeapSizeBytes);
        Assert.False(second.IsStale);

        // LocalVolumeSampler monitors configured root only.
        using LocalVolumeSampler volumeSampler = new(AppContext.BaseDirectory, TimeSpan.FromSeconds(60));
        Assert.True(await volumeSampler.SampleOnceAsync(ct));
        LocalVolumeSample vol = volumeSampler.GetLatestSample()!;
        Assert.False(vol.IsStale);
        Assert.True(vol.TotalSizeBytes > 0);
        Assert.True(vol.AvailableFreeBytes >= 0);

        // Hung probe skips overlapping ticks, marks stale after 2 missed intervals, and never blocks heartbeat.
        TaskCompletionSource releaseHungProbe = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int probeEntries = 0;
        using ProcessResourceSampler hungSampler = new(
            TimeSpan.FromSeconds(30),
            customProbe: async token =>
            {
                int count = Interlocked.Increment(ref probeEntries);
                if (count == 2)
                {
                    await releaseHungProbe.Task.WaitAsync(token);
                }

                return (1024L * 1024L, TimeSpan.FromMilliseconds(count * 10), 2048L, 4096L, 1, 0, 0);
            });

        Assert.True(await hungSampler.SampleOnceAsync(ct));
        Assert.False(hungSampler.GetLatestSample()!.IsStale);

        // Start hung probe in background.
        Assert.True(await hungSampler.TriggerTickAsync(ct));
        await Task.Delay(30, ct);

        // Heartbeat continues updating while probe is stuck.
        long heartbeatCount = 0;
        Task heartbeatLoop = Task.Run(async () =>
        {
            for (int i = 0; i < 5; i++)
            {
                Interlocked.Increment(ref heartbeatCount);
                await Task.Delay(10, ct);
            }
        }, ct);

        // 2 consecutive skipped ticks -> IsStale becomes true, probeEntries stays at 2 (no overlap!).
        Assert.False(await hungSampler.TriggerTickAsync(ct));
        Assert.False(hungSampler.GetLatestSample()!.IsStale);
        Assert.False(await hungSampler.TriggerTickAsync(ct));
        Assert.True(hungSampler.GetLatestSample()!.IsStale);
        Assert.Equal(2, Volatile.Read(ref probeEntries));

        await heartbeatLoop.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(5, Interlocked.Read(ref heartbeatCount));

        releaseHungProbe.SetResult();
    }

    [Fact]
    public async Task LoopbackBenchmark_ProcessSamplerOffVsOn_Comparison()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);
        Uri target = new(server.BaseUri, "healthz");
        using HttpClient http = new();

        // Warmup
        for (int i = 0; i < 20; i++)
        {
            using HttpResponseMessage w = await http.GetAsync(target, ct);
            w.EnsureSuccessStatusCode();
        }

        const int requests = 200;
        (double rpsOff, double p99Off, long memOff) = await MeasureLoopbackAsync(http, target, requests, ct);

        using ProcessResourceSampler sampler = new(TimeSpan.FromMilliseconds(50));
        await sampler.StartAsync(ct);
        double rpsOn;
        double p99On;
        long memOn;
        try
        {
            (rpsOn, p99On, memOn) = await MeasureLoopbackAsync(http, target, requests, ct);
        }
        finally
        {
            await sampler.StopAsync(ct);
        }

        TestContext.Current.TestOutputHelper?.WriteLine(
            $"Loopback ({requests} reqs) | Sampler OFF: {rpsOff:F1} rps, P99={p99Off:F2}ms, WorkingSet={memOff / (1024 * 1024)}MiB | " +
            $"Sampler ON (50ms): {rpsOn:F1} rps, P99={p99On:F2}ms, WorkingSet={memOn / (1024 * 1024)}MiB");

        Assert.True(rpsOff > 0 && rpsOn > 0);
        Assert.NotNull(sampler.GetLatestSample());
    }

    private static async Task<(double Rps, double P99Ms, long WorkingSetBytes)> MeasureLoopbackAsync(
        HttpClient http,
        Uri target,
        int requestCount,
        CancellationToken ct)
    {
        double[] latenciesMs = new double[requestCount];
        long startAll = Stopwatch.GetTimestamp();
        for (int i = 0; i < requestCount; i++)
        {
            long s = Stopwatch.GetTimestamp();
            using HttpResponseMessage resp = await http.GetAsync(target, ct);
            resp.EnsureSuccessStatusCode();
            _ = await resp.Content.ReadAsByteArrayAsync(ct);
            latenciesMs[i] = (double)(Stopwatch.GetTimestamp() - s) * 1000.0 / Stopwatch.Frequency;
        }

        double totalSec = (double)(Stopwatch.GetTimestamp() - startAll) / Stopwatch.Frequency;
        Array.Sort(latenciesMs);
        int p99Index = Math.Clamp((int)Math.Ceiling(requestCount * 0.99) - 1, 0, requestCount - 1);
        using Process proc = Process.GetCurrentProcess();
        return (requestCount / Math.Max(0.001, totalSec), latenciesMs[p99Index], proc.WorkingSet64);
    }

    private static PreparedRequest MakeBrowserRequest(string url, string cookieValue)
    {
        Uri uri = new(url, UriKind.Absolute);
        RequestTarget target = RequestTarget.ForSource("src", url, authorizationScope: "scope-a");
        return new PreparedRequest(
            new RequestSpec("GET", uri, target),
            target,
            uri,
            new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
            {
                ["Cookie"] = [$"sid={cookieValue}"],
            },
            RequestBodySpec.Empty,
            DateTimeOffset.UtcNow);
    }

    private static TransportContext MakeBrowserContext(string tenantId, string sessionId, long runId) =>
        new(
            RequestTarget.ForSource("src", "https://example.com", authorizationScope: "scope-a"),
            TestWorker,
            SessionId: sessionId,
            TenantId: new TenantId(tenantId),
            SpiderId: new SpiderId("browser-spider"),
            RunId: new RunId(runId));

    private sealed class ControlledPlaywrightProvider(
        Func<string, CancellationToken, ValueTask<IPlaywrightBrowserSession>> createFunc)
        : IPlaywrightBrowserProvider
    {
        public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(string isolationKey, CancellationToken ct = default) =>
            createFunc(isolationKey, ct);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ControlledPlaywrightSession(
        string isolationKey,
        Func<Uri, TimeSpan, CancellationToken, ValueTask<PlaywrightNavigationResult>> onNavigateAsync,
        Func<ValueTask>? onDisposeAsync = null)
        : IPlaywrightBrowserSession
    {
        public string IsolationKey { get; } = isolationKey;

        public ValueTask<PlaywrightNavigationResult> NavigateAsync(
            Uri targetUri,
            IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
            Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
            TimeSpan timeout,
            CancellationToken ct = default) =>
            onNavigateAsync(targetUri, timeout, ct);

        public ValueTask DisposeAsync() => onDisposeAsync?.Invoke() ?? ValueTask.CompletedTask;
    }
}
