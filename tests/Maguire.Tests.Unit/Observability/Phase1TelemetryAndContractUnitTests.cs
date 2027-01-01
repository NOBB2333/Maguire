using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Observability;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Sdk.Client;
using Maguire.Transport.Playwright;
using Xunit;

namespace Maguire.Tests.Unit.Observability;

public sealed class Phase1TelemetryAndContractUnitTests
{
    [Fact]
    public void PrometheusCollector_EmitsHistogramBucketsAndCumulativeCounts_ForDurationAndAdmissionWait()
    {
        using MaguirePrometheusMetricsCollector collector = new();

        string initialText = collector.RenderPrometheusText();
        Assert.Contains("# TYPE maguire_executions_duration_ms histogram", initialText, StringComparison.Ordinal);
        Assert.Contains("# TYPE maguire_admission_wait_ms histogram", initialText, StringComparison.Ordinal);
        Assert.Contains("maguire_executions_duration_ms_bucket{le=\"1\"} 0", initialText, StringComparison.Ordinal);
        Assert.Contains("maguire_executions_duration_ms_bucket{le=\"+Inf\"} 0", initialText, StringComparison.Ordinal);
        Assert.Contains("maguire_admission_wait_ms_bucket{le=\"1\"} 0", initialText, StringComparison.Ordinal);
        Assert.Contains("maguire_admission_wait_ms_bucket{le=\"+Inf\"} 0", initialText, StringComparison.Ordinal);

        using RuntimeTelemetry telemetry = new();
        FaultIsolatedExecutionObserver observer = new([], telemetry);

        (double DurationMs, double WaitMs)[] samples =
        [
            (12.5, 3.0),
            (120.0, 75.0),
            (90_000.0, 0.5),
        ];

        foreach ((double dur, double wait) in samples)
        {
            ExecutionOutcome outcome = new(
                ExecutionStage.TaskAttempt,
                ExecutionOutcomeKind.Succeeded,
                durationMs: dur,
                waitDurationMs: wait,
                waitReason: ResourceWaitReason.SpiderLimit,
                tenantId: new TenantId("tenant-prom"),
                spiderId: new SpiderId("spider-prom"),
                runId: new RunId(101),
                taskId: new GlobalTaskId(202),
                attempt: new AttemptEpoch(1));
            observer.OnCompleted(in outcome);
        }

        string rendered = collector.RenderPrometheusText();
        string durLabels = "outcome=\"succeeded\",stage=\"task_attempt\",wait_reason=\"spider_limit\"";
        string waitLabels = "stage=\"task_attempt\",wait_reason=\"spider_limit\"";

        long durLe25 = ParsePromBucketCount(rendered, "maguire_executions_duration_ms_bucket", $"{durLabels},le=\"25\"");
        long durLe250 = ParsePromBucketCount(rendered, "maguire_executions_duration_ms_bucket", $"{durLabels},le=\"250\"");
        long durLe60000 = ParsePromBucketCount(rendered, "maguire_executions_duration_ms_bucket", $"{durLabels},le=\"60000\"");
        long durLeInf = ParsePromBucketCount(rendered, "maguire_executions_duration_ms_bucket", $"{durLabels},le=\"+Inf\"");
        long durCount = ParsePromCount(rendered, "maguire_executions_duration_ms_count", durLabels);

        Assert.True(durLe25 >= 1, rendered);
        Assert.True(durLe250 >= durLe25 + 1, rendered);
        Assert.True(durLe60000 >= durLe250, rendered);
        Assert.True(durLeInf >= durLe60000 + 1, rendered);
        Assert.Equal(durCount, durLeInf);

        long waitLe1 = ParsePromBucketCount(rendered, "maguire_admission_wait_ms_bucket", $"{waitLabels},le=\"1\"");
        long waitLe5 = ParsePromBucketCount(rendered, "maguire_admission_wait_ms_bucket", $"{waitLabels},le=\"5\"");
        long waitLe100 = ParsePromBucketCount(rendered, "maguire_admission_wait_ms_bucket", $"{waitLabels},le=\"100\"");
        long waitLeInf = ParsePromBucketCount(rendered, "maguire_admission_wait_ms_bucket", $"{waitLabels},le=\"+Inf\"");
        long waitCount = ParsePromCount(rendered, "maguire_admission_wait_ms_count", waitLabels);

        Assert.True(waitLe1 >= 1, rendered);
        Assert.True(waitLe5 >= waitLe1 + 1, rendered);
        Assert.True(waitLe100 >= waitLe5 + 1, rendered);
        Assert.Equal(waitCount, waitLeInf);
    }

    [Fact]
    public async Task ProcessResourceSampler_ParsesLinuxCgroupV2_V1_AndChildProcessTreeRss_Safely()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_cgroup_u_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        try
        {
            // Cgroup v2 bounded
            string cgV2 = Path.Combine(tempRoot, "cgv2");
            Directory.CreateDirectory(cgV2);
            await File.WriteAllTextAsync(Path.Combine(cgV2, "memory.current"), "524288000\n", ct);
            await File.WriteAllTextAsync(Path.Combine(cgV2, "memory.max"), "1073741824\n", ct);
            (long? v2Cur, long? v2Lim) = ProcessResourceSampler.TryReadLinuxCgroupMemory(cgV2);
            Assert.Equal(524_288_000L, v2Cur);
            Assert.Equal(1_073_741_824L, v2Lim);

            // Cgroup v2 unbounded ("max")
            await File.WriteAllTextAsync(Path.Combine(cgV2, "memory.max"), "max\n", ct);
            (long? v2CurMax, long? v2LimMax) = ProcessResourceSampler.TryReadLinuxCgroupMemory(cgV2);
            Assert.Equal(524_288_000L, v2CurMax);
            Assert.Null(v2LimMax);

            // Cgroup v1 unbounded sentinel (> 1<<60) vs bounded
            string cgV1 = Path.Combine(tempRoot, "cgv1");
            Directory.CreateDirectory(Path.Combine(cgV1, "memory"));
            await File.WriteAllTextAsync(Path.Combine(cgV1, "memory", "memory.usage_in_bytes"), "268435456\n", ct);
            await File.WriteAllTextAsync(Path.Combine(cgV1, "memory", "memory.limit_in_bytes"), "9223372036854771712\n", ct);
            (long? v1Cur, long? v1LimUnbounded) = ProcessResourceSampler.TryReadLinuxCgroupMemory(cgV1);
            Assert.Equal(268_435_456L, v1Cur);
            Assert.Null(v1LimUnbounded);

            await File.WriteAllTextAsync(Path.Combine(cgV1, "memory", "memory.limit_in_bytes"), "2147483648\n", ct);
            (_, long? v1LimBounded) = ProcessResourceSampler.TryReadLinuxCgroupMemory(cgV1);
            Assert.Equal(2_147_483_648L, v1LimBounded);

            // /proc/<pid>/stat child process tree RSS (including spaces/parens in comm name)
            string procRoot = Path.Combine(tempRoot, "proc");
            Directory.CreateDirectory(Path.Combine(procRoot, "100"));
            Directory.CreateDirectory(Path.Combine(procRoot, "200"));
            Directory.CreateDirectory(Path.Combine(procRoot, "300"));
            Directory.CreateDirectory(Path.Combine(procRoot, "400"));

            await File.WriteAllTextAsync(Path.Combine(procRoot, "100", "stat"), BuildProcStat(100, "Maguire.Host", ppid: 1, rssPages: 500), ct);
            await File.WriteAllTextAsync(Path.Combine(procRoot, "200", "stat"), BuildProcStat(200, "chrome (renderer)", ppid: 100, rssPages: 100), ct);
            await File.WriteAllTextAsync(Path.Combine(procRoot, "300", "stat"), BuildProcStat(300, "chrome-gpu", ppid: 200, rssPages: 250), ct);
            await File.WriteAllTextAsync(Path.Combine(procRoot, "400", "stat"), BuildProcStat(400, "unrelated", ppid: 1, rssPages: 999), ct);

            long? childRss = ProcessResourceSampler.TrySampleLinuxChildProcessTreeRss(procRoot, rootPid: 100, pageSize: 4096);
            Assert.Equal((100L + 250L) * 4096L, childRss);

            // ProcessResourceSampler propagates custom container memory probe into ProcessResourceSample
            using ProcessResourceSampler sampler = new(
                interval: TimeSpan.FromMinutes(10),
                customProbe: _ => ValueTask.FromResult((128L * 1024 * 1024, TimeSpan.FromSeconds(1), 64L * 1024 * 1024, 256L * 1024 * 1024, 1, 0, 0)),
                customContainerMemoryProbe: () => (512L * 1024 * 1024, 1024L * 1024 * 1024, 150L * 1024 * 1024));

            Assert.True(await sampler.SampleOnceAsync(ct));
            ProcessResourceSample? sample = sampler.GetLatestSample();
            Assert.NotNull(sample);
            Assert.Equal(512L * 1024 * 1024, sample.CgroupMemoryBytes);
            Assert.Equal(1024L * 1024 * 1024, sample.CgroupMemoryLimitBytes);
            Assert.Equal(150L * 1024 * 1024, sample.ChildProcessTreeRssBytes);
        }
        finally
        {
            try
            {
                Directory.Delete(tempRoot, recursive: true);
            }
            catch
            {
            }
        }
    }

    [Fact]
    public async Task ExecutionEngine_CapturesAttemptPhaseTimings_ForHandlerAndOperation()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        InMemorySessionManager sessions = new();
        byte[] bodyBytes = Encoding.UTF8.GetBytes("{\"items\":[1,2,3],\"padding\":\"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\"}");

        FakeTimedTransport transport = new(bodyBytes, httpStatusCode: 201, simulatedResponseMs: 18.5);
        RequestExecutor reqExecutor = new(governor, sessions, transport);
        TimedPackageExecutor packageExecutor = new(reqExecutor);
        ExecutionEngine engine = new(packageExecutor, reqExecutor, sessions, governor);

        SpiderVersionId version = new("phase.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000001");
        TenantId tenant = new("tenant-phase");
        SolutionId sol = new("sol-phase");
        SpiderId spider = new("phase-spider");
        RunId runId = new(701);

        // 1. Declarative Handler task
        TaskSpec handlerSpec = new(
            TaskKind.Handler,
            spider,
            version,
            "parse_listing",
            "schema-v1",
            "{}"u8.ToArray(),
            null,
            new RequestSpec("GET", new Uri("https://example.invalid/listing"), new RequestTarget("src-1", new Uri("https://example.invalid"), "scope-1")),
            "bk-handler-1",
            tenant,
            sol,
            "src-1",
            "scope-1");
        LeasedTask leasedHandler = new(
            new GlobalTaskId(801),
            new AttemptEpoch(1),
            handlerSpec,
            DateTimeOffset.UtcNow.AddMinutes(1),
            runId,
            RunGeneration.Initial);

        AttemptOutcome? capturedHandlerOutcome = null;
        AttemptOutcome handlerOutcome = await engine.ExecuteWithCommitAsync(
            runId,
            leasedHandler,
            RunGeneration.Initial,
            async (commitItem, token) =>
            {
                await Task.Delay(5, token);
                capturedHandlerOutcome = commitItem.Outcome;
                return new CommitItemResult(commitItem.TaskId, commitItem.AttemptEpoch, true);
            },
            ct);

        Assert.Equal(AttemptOutcomeKind.Succeeded, handlerOutcome.Kind);
        Assert.NotNull(handlerOutcome.PhaseTimings);
        Assert.Equal(201, handlerOutcome.PhaseTimings.HttpStatusCode);
        Assert.Equal(bodyBytes.Length, handlerOutcome.PhaseTimings.ResponseBytes);
        Assert.True(handlerOutcome.PhaseTimings.HttpMs >= 10.0, $"HttpMs={handlerOutcome.PhaseTimings.HttpMs}");
        Assert.True(handlerOutcome.PhaseTimings.ParseMs >= 4.0, $"ParseMs={handlerOutcome.PhaseTimings.ParseMs}");
        Assert.True(handlerOutcome.PhaseTimings.CommitMs >= 3.0, $"CommitMs={handlerOutcome.PhaseTimings.CommitMs}");
        Assert.NotNull(handlerOutcome.PhaseTimings.QuotaWaitMs);
        Assert.NotNull(capturedHandlerOutcome?.PhaseTimings);

        // 2. Imperative Operation task executing an HTTP request inside the operation
        TaskSpec opSpec = new(
            TaskKind.Operation,
            spider,
            version,
            "op.fetch",
            "schema-v1",
            "{}"u8.ToArray(),
            null,
            null,
            "bk-op-1",
            tenant,
            sol,
            "src-1",
            "scope-1");
        LeasedTask leasedOp = new(
            new GlobalTaskId(802),
            new AttemptEpoch(1),
            opSpec,
            DateTimeOffset.UtcNow.AddMinutes(1),
            runId,
            RunGeneration.Initial);

        AttemptOutcome opOutcome = await engine.ExecuteAttemptAsync(runId, leasedOp, ct);
        Assert.Equal(AttemptOutcomeKind.Succeeded, opOutcome.Kind);
        Assert.NotNull(opOutcome.PhaseTimings);
        Assert.Equal(201, opOutcome.PhaseTimings.HttpStatusCode);
        Assert.Equal(bodyBytes.Length, opOutcome.PhaseTimings.ResponseBytes);
        Assert.True(opOutcome.PhaseTimings.HttpMs >= 10.0);
        Assert.True(opOutcome.PhaseTimings.ParseMs >= 0.0);
    }

    [Fact]
    public async Task PlaywrightBrowserTransport_ExposesIBrowserRuntimeMetricsSource_FromProvider()
    {
        using LocalResourceGovernor governor = new();
        MockMetricsBrowserProvider provider = new(processCount: 2, crashRestartCount: 5);
        await using PlaywrightBrowserTransport transport = new(governor, browserProvider: provider);

        IBrowserRuntimeMetricsSource metrics = transport;
        Assert.Equal(2, metrics.BrowserProcessCount);
        Assert.Equal(5, metrics.BrowserCrashRestartCount);
    }

    [Fact]
    public async Task InMemoryTriggerStore_DeletePlan_AndManualTrigger_PreserveScheduleCursor()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryTriggerStore store = new();
        TenantId tenant = new("tenant-trig");
        SpiderId spider = new("trig-spider");
        SpiderVersionId version = new("trig.pkg", "1.1.0", "sha256:0000000000000000000000000000000000000000000000000000000000000002");

        DateTimeOffset scheduledNext = new(2030, 1, 1, 12, 0, 0, TimeSpan.Zero);
        TriggerPlanSpec spec = new(
            "plan-manual-1",
            tenant,
            spider,
            "0 * * * *",
            Interval: null,
            Enabled: false,
            SpiderVersion: version);

        await store.UpsertPlanAsync(spec, scheduledNext, ct);
        TriggerPlanStateRecord created = (await store.GetPlanAsync("plan-manual-1", ct))!;
        Assert.False(created.Plan.Enabled);
        Assert.Equal(scheduledNext, created.NextFireAtUtc);
        Assert.Null(created.LastFireAtUtc);

        DateTimeOffset manualNow = DateTimeOffset.UtcNow;
        TriggeredOccurrenceRecord? manualOutcome = await store.TryFireOccurrenceAsync(
            new TriggerFireRequest(
                "plan-manual-1",
                created.Plan.ScheduleRevision,
                manualNow,
                NextFireAtUtc: created.NextFireAtUtc,
                FiredAtUtc: manualNow,
                RunRequest: new CreateRunRequest(tenant, new SolutionId("default"), spider, version, SourceKind: "ManualPlan", PlanId: "plan-manual-1"),
                OverlapPolicy: OverlapPolicy.Allow,
                MarkPlanCompleted: false,
                SkipStatus: null,
                Reason: "ManualTrigger",
                AdvancePlanCursor: false,
                AllowDisabledPlan: true),
            ct);

        Assert.NotNull(manualOutcome);
        Assert.Equal("Fired", manualOutcome.Status);
        Assert.Equal("ManualTrigger", manualOutcome.Reason);
        Assert.NotNull(manualOutcome.CreatedRunId);

        TriggerPlanStateRecord? afterManual = await store.GetPlanAsync("plan-manual-1", ct);
        Assert.NotNull(afterManual);
        Assert.Equal(scheduledNext, afterManual.NextFireAtUtc);
        Assert.Null(afterManual.LastFireAtUtc);
        Assert.Equal(manualOutcome.CreatedRunId, afterManual.ActiveRunId);

        Assert.True(await store.DeletePlanAsync("plan-manual-1", tenant, ct));
        Assert.Null(await store.GetPlanAsync("plan-manual-1", ct));
        Assert.False(await store.DeletePlanAsync("plan-manual-1", tenant, ct));

        // Permanent ownership prevents another tenant from recreating the deleted plan ID.
        TriggerPlanSpec hijack = spec with { TenantId = new TenantId("tenant-evil") };
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => store.UpsertPlanAsync(hijack, scheduledNext, ct).AsTask());
        Assert.Equal(tenant, await store.GetPlanOwnerTenantAsync("plan-manual-1", ct));

        // Owning tenant can recreate its own deleted plan ID cleanly.
        await store.UpsertPlanAsync(spec, scheduledNext, ct);
        Assert.NotNull(await store.GetPlanAsync("plan-manual-1", ct));
    }

    [Fact]
    public void SdkVersion_Is1_2_0_AndCompatibilityPolicyAcceptsUpTo1_2()
    {
        Version? abstractionsVer = typeof(Maguire.Abstractions.MaguireFrameworkVersion).Assembly.GetName().Version;
        Version? sdkVer = typeof(RemoteMaguireClient).Assembly.GetName().Version;

        Assert.NotNull(abstractionsVer);
        Assert.NotNull(sdkVer);
        Assert.Equal(new Version(1, 2, 0, 0), abstractionsVer);
        Assert.Equal(new Version(1, 2, 0, 0), sdkVer);

        SdkCompatibilityPolicy policy = new();
        Assert.Equal(new Version(1, 2, 0), policy.HostSdkVersion);
        Assert.True(policy.IsCompatible("1.0.0", out _));
        Assert.True(policy.IsCompatible("1.0.9", out _));
        Assert.True(policy.IsCompatible("1.1.0", out _));
        Assert.True(policy.IsCompatible("1.1.1", out _));
        Assert.True(policy.IsCompatible("1.2.0", out _));
        Assert.False(policy.IsCompatible("1.3.0", out _));
        Assert.False(policy.IsCompatible("2.0.0", out _));
    }

    private static string BuildProcStat(int pid, string comm, int ppid, long rssPages)
    {
        // Fields after ')': [0]=state, [1]=ppid, [2..20]=zeros, [21]=rssPages
        string[] tail = new string[22];
        tail[0] = "S";
        tail[1] = ppid.ToString(CultureInfo.InvariantCulture);
        for (int i = 2; i < 21; i++)
        {
            tail[i] = "0";
        }

        tail[21] = rssPages.ToString(CultureInfo.InvariantCulture);
        return $"{pid.ToString(CultureInfo.InvariantCulture)} ({comm}) {string.Join(' ', tail)}";
    }

    private static long ParsePromBucketCount(string text, string metricName, string labels)
    {
        string prefix = $"{metricName}{{{labels}}} ";
        foreach (string line in text.Split('\n'))
        {
            string trimmed = line.Trim();
            if (trimmed.StartsWith(prefix, StringComparison.Ordinal))
            {
                return long.Parse(trimmed[prefix.Length..], CultureInfo.InvariantCulture);
            }
        }

        throw new Xunit.Sdk.XunitException($"Missing Prometheus bucket line starting with '{prefix}'.\n{text}");
    }

    private static long ParsePromCount(string text, string metricName, string labels)
    {
        string prefix = $"{metricName}{{{labels}}} ";
        foreach (string line in text.Split('\n'))
        {
            string trimmed = line.Trim();
            if (trimmed.StartsWith(prefix, StringComparison.Ordinal))
            {
                return long.Parse(trimmed[prefix.Length..], CultureInfo.InvariantCulture);
            }
        }

        throw new Xunit.Sdk.XunitException($"Missing Prometheus count line starting with '{prefix}'.\n{text}");
    }

    private sealed class FakeTimedTransport(byte[] body, int httpStatusCode, double simulatedResponseMs) : ITransport
    {
        public async ValueTask<TransportResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(simulatedResponseMs), ct);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            TransportTimings timings = new(
                TimeSpan.FromMilliseconds(2),
                TimeSpan.FromMilliseconds(4),
                TimeSpan.FromMilliseconds(6),
                TimeSpan.FromMilliseconds(simulatedResponseMs),
                now.AddMilliseconds(-simulatedResponseMs),
                now);
            TransportMetadata meta = new(
                httpStatusCode,
                request.ResolvedUri,
                new ReadOnlyDictionary<string, IReadOnlyList<string>>(new Dictionary<string, IReadOnlyList<string>>()),
                "application/json",
                body.Length,
                "HTTP/1.1",
                timings);
            return new TransportResponse(meta, ResponseBody.FromMemory(body));
        }
    }

    private sealed class TimedPackageExecutor(RequestExecutor requestExecutor) : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<RequestSpec> SeedAsync(
            SpiderSeedExecutionRequest request,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }

        public bool IsOperationRetryable(SpiderVersionId version, SpiderId spiderId, string operationId) => true;

        public async ValueTask<TaskEffects> ExecuteHandlerAsync(
            SpiderExecutionRequest request,
            TransportResponse response,
            CancellationToken ct = default)
        {
            await Task.Delay(8, ct);
            return new TaskEffects([new ResultEffect("schema-v1", "{\"ok\":true}"u8.ToArray())], [], [], [], [], []);
        }

        public async ValueTask<SpiderExecutionResult> ExecuteOperationAsync(
            SpiderExecutionRequest request,
            CancellationToken ct = default)
        {
            RequestExecutionContext reqCtx = new(
                request.TenantId,
                request.SolutionId,
                request.SpiderId,
                request.SpiderVersion,
                request.RunId,
                request.TaskId,
                request.AttemptEpoch,
                request.WorkerIdentity,
                request.Session,
                ct);
            await using TransportResponse response = await requestExecutor.ExecuteAsync(
                reqCtx,
                new RequestSpec("GET", new Uri("https://example.invalid/op"), new RequestTarget(request.DefaultSourceId, new Uri("https://example.invalid"), request.DefaultAuthorizationScope)),
                ct);
            await Task.Delay(5, ct);
            return new SpiderExecutionResult(new TaskEffects([new ResultEffect("schema-v1", "{\"op\":true}"u8.ToArray())], [], [], [], [], []));
        }
    }

    private sealed class MockMetricsBrowserProvider(int processCount, long crashRestartCount)
        : IPlaywrightBrowserProvider, IBrowserRuntimeMetricsSource
    {
        public int BrowserProcessCount => processCount;
        public long BrowserCrashRestartCount => crashRestartCount;

        public ValueTask<BrowserAvailabilityProbeResult> ProbeBrowserAvailabilityAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new BrowserAvailabilityProbeResult(true, "mock", "ok"));

        public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(
            string isolationKey,
            CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
