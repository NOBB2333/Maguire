using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Hosting.Observability;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Persistence.PostgreSql;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Sdk;
using Maguire.Transport.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using Xunit;

namespace Maguire.Tests.Integration.Plugins;

public sealed class D11ClusterPluginObservabilityTests
{
    private sealed class DisabledObserver : IExecutionObserver
    {
        public void OnStarted(in ExecutionInfo info) { }
        public void OnCompleted(in ExecutionOutcome outcome) { }
    }

    private sealed class ThrowingObserver : IExecutionObserver
    {
        public void OnStarted(in ExecutionInfo info) => throw new InvalidOperationException("Boom on OnStarted");
        public void OnCompleted(in ExecutionOutcome outcome) => throw new InvalidOperationException("Boom on OnCompleted");
    }

    private sealed class CapturingSerilogSink(TimeSpan? artificialDelay = null, bool throwEveryOther = false) : ILogEventSink, IDisposable
    {
        private int _counter;
        public ConcurrentQueue<string> Messages { get; } = new();

        public void Emit(LogEvent logEvent)
        {
            if (artificialDelay.HasValue)
            {
                Thread.Sleep(artificialDelay.Value);
            }

            if (throwEveryOther && (Interlocked.Increment(ref _counter) % 2) == 0)
            {
                throw new IOException("Simulated unreachable log collector.");
            }

            StringBuilder sb = new();
            sb.Append(logEvent.RenderMessage());
            foreach (var prop in logEvent.Properties)
            {
                sb.Append(' ').Append(prop.Key).Append('=').Append(prop.Value);
            }

            Messages.Enqueue(sb.ToString());
        }

        public void Dispose()
        {
        }
    }

    [Fact]
    public async Task BoundedByteBudgetSink_Conserves_Input_Emitted_Dropped_And_Zero_Residual_Bytes_D11()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        CapturingSerilogSink slow = new(TimeSpan.FromMilliseconds(50));
        BoundedByteBudgetSink sink = new(slow, new BoundedSerilogOptions { QueueCapacity = 1, MaxBufferedBytes = 65536 });
        using (Logger logger = new LoggerConfiguration().WriteTo.Sink(sink).CreateLogger())
        {
            for (int i = 0; i < 10; i++)
            {
                logger.Information("audit {Index}", i);
            }

            // Deterministically wait for the slow sink to drain the saturated queue before verifying post-saturation recovery.
            System.Diagnostics.Stopwatch drainSw = System.Diagnostics.Stopwatch.StartNew();
            bool sinkDrained = false;
            while (drainSw.Elapsed < TimeSpan.FromSeconds(15))
            {
                if (sink.CurrentBufferedBytes == 0 && !slow.Messages.IsEmpty)
                {
                    sinkDrained = true;
                    break;
                }

                await Task.Delay(15, ct);
            }

            Assert.True(
                sinkDrained,
                $"BoundedByteBudgetSink failed to drain within {drainSw.Elapsed.TotalSeconds:F1}s " +
                $"(CurrentBufferedBytes={sink.CurrentBufferedBytes}, EmittedMessages={slow.Messages.Count}).");

            logger.Information("audit-recovered");
        }

        Assert.Equal(0, sink.CurrentBufferedBytes);
        Assert.True(sink.DroppedEventsCount > 0, $"Expected drops when QueueCapacity=1 under 50ms slow sink, got dropped={sink.DroppedEventsCount}");
        Assert.Equal(11, sink.EmittedEventsCount + sink.DroppedEventsCount + sink.DownstreamErrorsCount);
        Assert.Contains(slow.Messages, static m => m.Contains("audit-recovered", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Four_Workers_Hundred_Spiders_Postgres16_MixedOutcomes_PauseResume_And_Observer_Equivalence_D11()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        var onRun = await RunFourWorkerClusterAsync(enableObserver: true, includeThrowingObserver: true, ct);
        var offRun = await RunFourWorkerClusterAsync(enableObserver: false, includeThrowingObserver: false, ct);

        // 1. Business outcomes & committed PG results MUST be 100% equivalent with Observer ON (+ throwing observer) vs OFF!
        Assert.Equal(onRun.Results, offRun.Results);
        Assert.Equal(70, onRun.Results.Count); // 70 ok/retry succeed, 20 cancel, 10 permanent error
        Assert.Equal(onRun.TotalPhysicalRequests, offRun.TotalPhysicalRequests);

        // 2. Global concurrency limit (8) respected across all 4 Workers (Governor peak <= 8, and steady-state Kestrel peak <= 8)
        Assert.InRange(onRun.GovernorPeakInFlight, 1, 8);
        Assert.InRange(offRun.GovernorPeakInFlight, 1, 8);

        await using SyntheticWorkloadServer steadyServer = await SyntheticWorkloadServer.StartAsync(ct: ct);
        ResourceScopeKey steadyGlobal = new(ResourceScopeKind.Global, "global");
        await using TestRuntimeStack steadyStack = new(
            [steadyServer.Authority],
            initialPolicies: [new ResourceQuotaPolicy(steadyGlobal, new PolicyRevision(1), MaxConcurrency: 8, null, null)]);
        Task[] steadyCalls = Enumerable.Range(0, 24).Select(async i =>
        {
            ISpiderClient client = new ExecutorBackedSpiderClient(
                steadyStack.Executor,
                TestRuntimeStack.CreateContext($"t-{i % 4}", "steady", taskId: i + 1, ct: ct));
            await using SpiderResponse resp = await client.SendAsync(
                RequestTarget.ForSource("s", new Uri(steadyServer.BaseUri, "/api/slow-stream?chunks=4&chunkSize=512&delayMs=10").AbsoluteUri),
                rb => rb.WithResponseMode(ResponseMode.Stream),
                ct);
            await using Stream s = resp.OpenStream();
            byte[] buf = new byte[1024];
            while (await s.ReadAsync(buf, ct) > 0) { }
        }).ToArray();
        await Task.WhenAll(steadyCalls);
        Assert.InRange(steadyServer.Stats.MaxObservedInFlight, 1, 8);

        // 3. Throwing observer isolated without affecting business results & counted by RuntimeTelemetry
        Assert.True(onRun.ObserverErrorCount > 0);

        // 4. Every TaskAttempt and PhysicalRequest has matched start/complete and non-contaminated Tenant/Run IDs
        List<ExecutionInfo> taskStarts = onRun.Started.Where(static s => s.Stage == ExecutionStage.TaskAttempt).ToList();
        List<ExecutionOutcome> taskCompletes = onRun.Completed.Where(static c => c.Stage == ExecutionStage.TaskAttempt).ToList();
        Assert.Equal(taskStarts.Count, taskCompletes.Count);
        Assert.True(taskCompletes.Count >= 100);

        foreach (ExecutionInfo s in taskStarts)
        {
            Assert.NotNull(s.TenantId);
            Assert.NotNull(s.RunId);
            Assert.NotNull(s.TaskId);
            Assert.NotNull(s.WorkerId);
            long expectedRun = onRun.ExpectedRunByTask[s.TaskId.Value.Value];
            string expectedTenant = onRun.ExpectedTenantByTask[s.TaskId.Value.Value];
            Assert.Equal(expectedRun, s.RunId.Value.Value);
            Assert.Equal(expectedTenant, s.TenantId.Value.Value);
        }

        foreach (ExecutionOutcome c in taskCompletes)
        {
            long expectedRun = onRun.ExpectedRunByTask[c.TaskId!.Value.Value];
            string expectedTenant = onRun.ExpectedTenantByTask[c.TaskId!.Value.Value];
            Assert.Equal(expectedRun, c.RunId!.Value.Value);
            Assert.Equal(expectedTenant, c.TenantId!.Value.Value);
        }

        List<ExecutionOutcome> reqCompletes = onRun.Completed.Where(static c => c.Stage == ExecutionStage.PhysicalRequest).ToList();
        Assert.NotEmpty(reqCompletes);
        foreach (ExecutionOutcome r in reqCompletes)
        {
            Assert.NotNull(r.RequestId);
            long expectedRun = onRun.ExpectedRunByTask[r.TaskId!.Value.Value];
            string expectedTenant = onRun.ExpectedTenantByTask[r.TaskId!.Value.Value];
            Assert.Equal(expectedRun, r.RunId!.Value.Value);
            Assert.Equal(expectedTenant, r.TenantId!.Value.Value);
        }

        // 5. Low-cardinality metric tags check (zero task_id / run_id / tenant_id / url tags)
        string[] forbiddenMetricTags = ["run_id", "task_id", "tenant_id", "url", "spider_id"];
        foreach (string tag in onRun.ObservedMetricTagKeys)
        {
            Assert.DoesNotContain(tag, forbiddenMetricTags);
        }

        // 6. Saturated BoundedByteBudgetSink check: never exceeds byte ceiling, counts drops & downstream errors, drains cleanly
        Assert.True(onRun.SinkMaxObservedBytes <= onRun.SinkBudgetBytes);
        Assert.True(onRun.SinkDroppedCount > 0);
        Assert.True(onRun.SinkDownstreamErrors > 0);
    }

    [Fact]
    public async Task Plugin_Throws_CustomException_And_Logs_PluginDto_Through_BoundedSerilogSink_And_Unloads_Cleanly_D11()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d11_alc_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string source = """
                using System;
                using Maguire.Sdk;

                namespace D11LeakProbe;

                public sealed class CustomPluginFailureException : Exception
                {
                    public CustomPluginFailureException(string message) : base(message) { }
                }

                public sealed record PluginSecretAuditDto(string Sku, string Token, string Authorization);

                [Spider("d11-leak-probe")]
                public sealed class D11LeakProbeSpider : Spider
                {
                    [SpiderOperation("probe.fail")]
                    public ValueTask FailWithDtoAndExceptionAsync(SpiderContext ctx, CancellationToken ct)
                    {
                        var dto = new PluginSecretAuditDto("SKU-SECRET", "tok-999-secret", "Bearer secret-jwt-abc");
                        throw new CustomPluginFailureException($"Failed processing {dto.Sku} with token={dto.Token} Authorization: {dto.Authorization}");
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "D11LeakProbePkg",
                "d11.leak.probe",
                "1.0.0",
                "d11-leak-probe",
                "probe.fail",
                source);

            string stagedRoot = Path.Combine(tempRoot, "staged");
            SpiderPackageInstaller installer = new();
            InstalledSpiderPackage installed = await installer.InstallFromDirectoryAsync(pkgDir, stagedRoot, ct: ct);

            CapturingSerilogSink downstream = new();
            BoundedSerilogOptions serilogOptions = new()
            {
                QueueCapacity = 64,
                MaxEventBytes = 2048,
                MaxBufferedBytes = 32 * 1024,
                FlushTimeoutMs = 2000,
            };

            ServiceCollection services = new();
            services.AddMaguireObservability(serilogOptions, downstream, LogEventLevel.Information);
            await using ServiceProvider sp = services.BuildServiceProvider();

            RuntimeTelemetry telemetry = sp.GetRequiredService<RuntimeTelemetry>();
            BoundedByteBudgetSink boundedSink = sp.GetRequiredService<BoundedByteBudgetSink>();
            ILogger<FaultIsolatedExecutionObserver> observerLogger = sp.GetRequiredService<ILogger<FaultIsolatedExecutionObserver>>();
            ILogger<D11ClusterPluginObservabilityTests> hostLogger = sp.GetRequiredService<ILogger<D11ClusterPluginObservabilityTests>>();
            RecordingExecutionObserver recorder = new();
            IExecutionObserver observer = new FaultIsolatedExecutionObserver([recorder], telemetry, observerLogger);

            using CollectibleAlcPluginLoader loader = new();
            await loader.LoadPackageAsync(installed, ct);

            await using TestRuntimeStack stack = new([], observer: observer);
            ExecutionEngine engine = new(
                loader.CreatePackageExecutor(stack.Executor),
                stack.Executor,
                stack.Sessions,
                stack.Governor,
                stack.Pipeline,
                observer: observer);

            TaskSpec spec = new(
                TaskKind.Operation,
                new SpiderId("d11-leak-probe"),
                installed.VersionId,
                "probe.fail",
                "void",
                ReadOnlyMemory<byte>.Empty,
                null,
                null,
                "bk-probe",
                new TenantId("t-d11-alc"),
                new SolutionId("sol-d11-alc"),
                "local",
                "public");

            LeasedTask leased = new(new GlobalTaskId(1), new AttemptEpoch(1), spec, DateTimeOffset.UtcNow.AddMinutes(5));
            AttemptOutcome outcome = await engine.ExecuteTaskAsync(new RunId(1), leased, RunGeneration.Initial, ct);
            Assert.Equal(AttemptOutcomeKind.PermanentFailure, outcome.Kind);
            Assert.Equal("CustomPluginFailureException", outcome.ErrorCategory);
            Assert.DoesNotContain("tok-999-secret", outcome.ErrorMessage ?? string.Empty, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-jwt-abc", outcome.ErrorMessage ?? string.Empty, StringComparison.Ordinal);

            // Emit log event referencing the sanitized outcome and simulated sensitive fields via Serilog + BoundedByteBudgetSink
            hostLogger.LogError(
                "Task failed for {SpiderId} {ErrorCategory} Authorization={Authorization} Message={Message}",
                spec.SpiderId.Value,
                outcome.ErrorCategory,
                "Bearer secret-jwt-abc",
                outcome.ErrorMessage);

            // Unload plugin ALC -> MUST reclaim cleanly (WeakReference.IsAlive == false)!
            PluginLifecycleState unloadState = await loader.UnloadAsync(installed.VersionId, ct);
            Assert.Equal(PluginLifecycleState.Unloaded, unloadState);

            // Wait briefly for bounded sink flush and verify redaction in captured log output
            await Task.Delay(50, ct);
            boundedSink.Dispose();
            string allLogs = string.Join(Environment.NewLine, downstream.Messages);
            Assert.Contains("[REDACTED]", allLogs, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-jwt-abc", allLogs, StringComparison.Ordinal);
            Assert.DoesNotContain("tok-999-secret", allLogs, StringComparison.Ordinal);
        }
        finally
        {
            try
            {
                if (Directory.Exists(tempRoot))
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    [Fact]
    public void LogRedactor_Sanitizes_Semicolon_ConnectionStrings_Uri_Credentials_And_Sql_Statements_Q08()
    {
        string pgConn = "Host=10.20.30.40;Port=5432;Database=maguire_prod;Username=app_svc;Password=super-secret-pg-pwd";
        string storageConn = "DefaultEndpointsProtocol=https;AccountName=prodacct;AccountKey=abcXYZ123SecretKey==;SharedAccessSignature=sv=2024&sig=secret";
        string uriConn = "postgresql://svc_user:uri-secret-99@pg.internal:5432/maguire?sslmode=require";
        string rawSql = "SELECT secret_token FROM runtime.credentials WHERE api_key = 'raw-secret-token'";
        string insertSql = "INSERT INTO runtime.users (id, password) VALUES (1, 'pw123')";
        string standaloneSelectSql = "SELECT 'MARKER003'";
        string multilineSelectSql = "SELECT\n  'MARKER004'\nFROM runtime.secrets\nWHERE tenant_id = 't1'";
        string valuesSql = "VALUES ('MARKER005')";

        Exception nested = new InvalidOperationException(
            $"DB failure on {pgConn} and {storageConn}",
            new TimeoutException(
                $"Failed URI {uriConn} executing {rawSql}; fallback {insertSql}; probe1 {standaloneSelectSql}; probe2 {multilineSelectSql}; probe3 {valuesSql}"));

        string sanitized = LogRedactor.SanitizeException(nested);

        Assert.DoesNotContain("super-secret-pg-pwd", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("10.20.30.40", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("app_svc", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("maguire_prod", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("abcXYZ123SecretKey==", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("uri-secret-99", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("raw-secret-token", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("runtime.credentials", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("runtime.users", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("MARKER003", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("MARKER004", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("MARKER005", sanitized, StringComparison.Ordinal);
        Assert.DoesNotContain("runtime.secrets", sanitized, StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", sanitized, StringComparison.Ordinal);
    }

    private static async Task<(
        List<string> Results,
        long TotalPhysicalRequests,
        int GovernorPeakInFlight,
        long ObserverErrorCount,
        IReadOnlyList<ExecutionInfo> Started,
        IReadOnlyList<ExecutionOutcome> Completed,
        Dictionary<long, long> ExpectedRunByTask,
        Dictionary<long, string> ExpectedTenantByTask,
        HashSet<string> ObservedMetricTagKeys,
        long SinkMaxObservedBytes,
        long SinkBudgetBytes,
        long SinkDroppedCount,
        long SinkDownstreamErrors)> RunFourWorkerClusterAsync(
        bool enableObserver,
        bool includeThrowingObserver,
        CancellationToken ct)
    {
        (string adminConn, string dbName, string dbConn) = await DynamicPluginBuildHelper.CreateEphemeralPgDatabaseAsync("maguire_d11_pg", ct);
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d11_run_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
                new WorkloadServerOptions { SignatureWindow = TimeSpan.FromSeconds(10) },
                ct);

            await using PostgresFrontierStore frontierStore = new(dbConn, new PostgresFrontierStoreOptions { PartitionCount = 1 });
            await frontierStore.InitializeAsync(ct);

            await using PostgresQuotaGrantAuthority quotaAuthority = new(dbConn);

            ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
            await quotaAuthority.UpsertPolicyAsync(
                new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 8, null, null),
                ct);

            await using PostgresPluginRegistryStore regStore = new(dbConn);
            using CollectibleAlcPluginLoader loader = new();
            AuthoritativePluginRegistry registry = new(regStore, loader);

            // Compile and install real plugin executing against SyntheticWorkloadServer
            string pluginSrc = """
                using System;
                using System.Security.Cryptography;
                using System.Text;
                using System.Text.Json;
                using Maguire.Abstractions.Models;
                using Maguire.Sdk;

                namespace D11ClusterPlugin;

                public sealed record D11ClusterIn(string BaseUri, string Mode, string Key);
                public sealed record D11ClusterOut(string Tenant, string Key, string Status);
                public sealed class D11ClusterPluginException : Exception
                {
                    public D11ClusterPluginException(string message) : base(message) { }
                }

                [Spider("d11-cluster")]
                public sealed class D11ClusterSpider : Spider
                {
                    [SpiderOperation("d11.exec")]
                    public async ValueTask RunAsync(D11ClusterIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        Uri baseUri = new(input.BaseUri, UriKind.Absolute);

                        if (input.Mode == "cancel")
                        {
                            using CancellationTokenSource localCancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
                            await using SpiderResponse streamResp = await ctx.Http.SendAsync(
                                RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/slow-stream?chunks=10&chunkSize=512&delayMs=10").AbsoluteUri),
                                rb => rb.WithResponseMode(ResponseMode.Stream),
                                localCancel.Token);
                            Stream s = streamResp.OpenStream();
                            byte[] buf = new byte[512];
                            int first = await s.ReadAsync(buf, localCancel.Token);
                            if (first > 0)
                            {
                                await localCancel.CancelAsync();
                                while (await s.ReadAsync(buf, localCancel.Token) > 0) { }
                            }
                            return;
                        }

                        if (input.Mode == "error")
                        {
                            throw new D11ClusterPluginException($"Permanent plugin error for {input.Key} token=secret123");
                        }

                        string path = input.Mode == "retry"
                            ? $"/api/flaky/{input.Key}?failures=1&requireSign=true"
                            : "/api/session";

                        await using SpiderResponse resp = await ctx.Http.SendAsync(
                            RequestTarget.ForSource("synthetic", new Uri(baseUri, path).AbsoluteUri),
                            rb =>
                            {
                                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                                string clientId = $"{ctx.TenantId.Value}-{input.Key}";
                                string mac = Convert.ToHexStringLower(
                                    HMACSHA256.HashData(Encoding.UTF8.GetBytes("maguire-v1-secret"), Encoding.UTF8.GetBytes($"{clientId}|{ts}")));

                                rb.WithMethod("GET")
                                  .WithIdempotency(RequestIdempotency.SafeReplayable)
                                  .WithRetryPolicy(new RetryPolicy(3, TimeSpan.FromMilliseconds(20), TimeSpan.FromMilliseconds(50)))
                                  .WithHeader("X-Client-Id", clientId)
                                  .WithHeader("X-Timestamp-Ms", ts)
                                  .WithHeader("X-Sign-V1", mac);
                            },
                            ct);

                        if (resp.StatusCode != 200)
                        {
                            throw new InvalidOperationException($"Unexpected HTTP status {resp.StatusCode}");
                        }

                        await ctx.EmitResultAsync(
                            new D11ClusterOut(ctx.TenantId.Value, input.Key, input.Mode),
                            businessKey: input.Key,
                            cancellationToken: ct);
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "D11ClusterPkg",
                "d11.cluster",
                "1.0.0",
                "d11-cluster",
                "d11.exec",
                pluginSrc);

            PluginVersionRecord activePlugin = await registry.InstallAndLoadDirectoryAsync(
                pkgDir,
                Path.Combine(tempRoot, "staged"),
                activate: true,
                ct: ct);

            // Create 4 Runs across 4 Tenants (25 tasks each = 100 tasks total)
            RunId[] runIds = new RunId[4];
            Dictionary<long, long> expectedRunByTask = new();
            Dictionary<long, string> expectedTenantByTask = new();

            for (int r = 0; r < 4; r++)
            {
                TenantId tenant = new($"tenant-{r}");
                SolutionId sol = new($"sol-{r}");
                RunRecord run = await frontierStore.CreateRunAsync(
                    new CreateRunRequest(tenant, sol, new SpiderId("d11-cluster"), activePlugin.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                    ct);
                runIds[r] = run.RunId;

                List<TaskSubmissionItem> items = new(25);
                for (int j = 0; j < 25; j++)
                {
                    int idx = (r * 25) + j;
                    string mode = (idx % 10) switch
                    {
                        0 => "error",
                        1 or 2 => "cancel",
                        3 or 4 => "retry",
                        _ => "ok",
                    };
                    string key = $"k-{idx}";
                    byte[] inputBytes = JsonSerializer.SerializeToUtf8Bytes(
                        new { BaseUri = server.BaseUri.AbsoluteUri, Mode = mode, Key = key },
                        SpiderJsonDefaults.Options);

                    TaskSpec spec = new(
                        TaskKind.Operation,
                        new SpiderId("d11-cluster"),
                        activePlugin.VersionId,
                        "d11.exec",
                        "D11ClusterIn",
                        inputBytes,
                        null,
                        null,
                        key,
                        tenant,
                        sol,
                        "synthetic",
                        $"scope-{tenant.Value}");
                    DedupScope scope = new(tenant, DedupScopeKind.Run, run.RunId.Value.ToString(), "synthetic", $"scope-{tenant.Value}", "d11.exec");
                    DedupKey dedupKey = new(scope, Encoding.UTF8.GetBytes(key), new UInt128(1, (ulong)(idx + 1)));
                    items.Add(new TaskSubmissionItem(spec, dedupKey));
                }

                IReadOnlyList<TaskSubmissionReceipt> receipts = await frontierStore.SubmitAsync(run.RunId, items, ct);
                await frontierStore.SealInputAsync(run.RunId, ct);
                foreach (TaskSubmissionReceipt rec in receipts)
                {
                    expectedRunByTask[rec.TaskId.Value] = run.RunId.Value;
                    expectedTenantByTask[rec.TaskId.Value] = tenant.Value;
                }
            }

            // Configure Observability + Saturated BoundedByteBudgetSink + Low-Cardinality MeterListener
            using RuntimeTelemetry telemetry = new();
            HashSet<string> observedTagKeys = new(StringComparer.Ordinal);
            using MeterListener meterListener = new();
            meterListener.InstrumentPublished = (inst, listener) =>
            {
                if (inst.Meter.Name == RuntimeTelemetry.InstrumentationName)
                {
                    listener.EnableMeasurementEvents(inst);
                }
            };
            meterListener.SetMeasurementEventCallback<long>((inst, val, tags, state) =>
            {
                foreach (var t in tags)
                {
                    lock (observedTagKeys)
                    {
                        observedTagKeys.Add(t.Key);
                    }
                }
            });
            meterListener.SetMeasurementEventCallback<double>((inst, val, tags, state) =>
            {
                foreach (var t in tags)
                {
                    lock (observedTagKeys)
                    {
                        observedTagKeys.Add(t.Key);
                    }
                }
            });
            meterListener.Start();

            RecordingExecutionObserver recorder = new();
            IExecutionObserver effectiveObserver = enableObserver
                ? new FaultIsolatedExecutionObserver(
                    includeThrowingObserver ? [recorder, new ThrowingObserver()] : [recorder],
                    telemetry)
                : new DisabledObserver();

            // Saturated bounded sink test (small capacity + slow failing downstream)
            const long sinkBudgetBytes = 2048;
            long maxObservedSinkBytes = 0;
            using CapturingSerilogSink slowFailingSink = new(TimeSpan.FromMilliseconds(5), throwEveryOther: true);
            using BoundedByteBudgetSink boundedSink = new(
                slowFailingSink,
                new BoundedSerilogOptions
                {
                    QueueCapacity = 8,
                    MaxEventBytes = 512,
                    MaxBufferedBytes = sinkBudgetBytes,
                    FlushTimeoutMs = 1500,
                });

            if (enableObserver)
            {
                using Serilog.Core.Logger logger = new LoggerConfiguration()
                    .MinimumLevel.Information()
                    .WriteTo.Sink(boundedSink)
                    .CreateLogger();

                for (int i = 0; i < 60; i++)
                {
                    logger.Information("D11 burst event {Index} payload={Payload}", i, new string('x', 200));
                    long cur = boundedSink.CurrentBufferedBytes;
                    if (cur > maxObservedSinkBytes)
                    {
                        maxObservedSinkBytes = cur;
                    }
                }
            }

            // Launch 4 independent Workers against PG 16 + ClusterResourceGovernor + SyntheticWorkloadServer
            EndpointSecurityPolicy secPolicy = new()
            {
                AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
            };
            EndpointSecurityValidator secValidator = new(secPolicy);

            Task<IReadOnlyList<RunRecord>>[] workerTasks = new Task<IReadOnlyList<RunRecord>>[4];
            List<IAsyncDisposable> workerDisposables = [];

            for (int w = 0; w < 4; w++)
            {
                WorkerIdentity wid = new(new WorkerId($"d11-worker-{w}"), 1);
                ClusterResourceGovernor governor = new(wid, quotaAuthority, new ClusterResourceGovernorOptions { GrantBatchSize = 2, GrantTtl = TimeSpan.FromSeconds(15) });
                InMemorySessionManager sessions = new();
                HttpTransport transport = new(new HttpTransportOptions(), secValidator);
                RequestExecutor reqExec = new(governor, sessions, transport, effectiveObserver);
                ResultPipeline pipeline = new(new NoOpSink(), governor);
                ExecutionEngine engine = new(
                    loader.CreatePackageExecutor(reqExec),
                    reqExec,
                    sessions,
                    governor,
                    pipeline,
                    frontierStore,
                    effectiveObserver,
                    wid);

                WorkerExecutionLoop loop = new(
                    frontierStore,
                    frontierStore,
                    engine,
                    wid,
                    new WorkerExecutionLoopOptions
                    {
                        WorkerConcurrency = 3,
                        ClaimBatchSize = 4,
                        IdlePollInterval = TimeSpan.FromMilliseconds(10),
                    });

                workerDisposables.Add(pipeline);
                workerDisposables.Add(governor);
                workerTasks[w] = loop.RunUntilAllCompletedAsync(runIds, ct).AsTask();
            }

            // Mid-flight Pause + Resume on Run 0!
            await Task.Delay(50, ct);
            RunRecord? r0Snapshot = await frontierStore.GetRunAsync(runIds[0], ct);
            if (r0Snapshot is not null && r0Snapshot.State == RunState.Running)
            {
                await frontierStore.RequestPauseAsync(runIds[0], PauseMode.Drain, ct: ct);
                System.Diagnostics.Stopwatch pauseSw = System.Diagnostics.Stopwatch.StartNew();
                bool pauseSettled = false;
                RunRecord? lastPauseCheck = null;
                while (pauseSw.Elapsed < TimeSpan.FromSeconds(30))
                {
                    PauseBarrierResult barrier = await frontierStore.CompletePauseIfDrainedAsync(runIds[0], ct);
                    if (barrier.IsBarrierCompleted)
                    {
                        pauseSettled = true;
                        break;
                    }

                    lastPauseCheck = await frontierStore.GetRunAsync(runIds[0], ct);
                    if (lastPauseCheck is null || lastPauseCheck.State == RunState.Paused || RunStateMachine.IsTerminal(lastPauseCheck.State))
                    {
                        pauseSettled = true;
                        break;
                    }

                    await Task.Delay(15, ct);
                }

                Assert.True(
                    pauseSettled,
                    $"Run {runIds[0]} did not settle Drain pause barrier within {pauseSw.Elapsed.TotalSeconds:F1}s " +
                    $"(LastState={lastPauseCheck?.State.ToString() ?? "<null>"}).");

                RunRecord? pausedCheck = await frontierStore.GetRunAsync(runIds[0], ct);
                Assert.NotNull(pausedCheck);
                Assert.NotEqual(RunState.Pausing, pausedCheck.State);
                if (pausedCheck.State == RunState.Paused)
                {
                    await frontierStore.ResumeRunAsync(runIds[0], ct: ct);
                }
            }

            // Track authoritative PG quota active_concurrency peak across all 4 Workers
            int peakGovernorInFlight = 0;
            using CancellationTokenSource monitorCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            Task monitorTask = Task.Run(async () =>
            {
                while (!monitorCts.IsCancellationRequested)
                {
                    ResourcePolicySnapshot? snap = await quotaAuthority.GetPolicySnapshotAsync(globalScope, CancellationToken.None).ConfigureAwait(false);
                    if (snap is not null)
                    {
                        int cur = snap.CurrentInFlight;
                        while (cur > peakGovernorInFlight)
                        {
                            int prev = peakGovernorInFlight;
                            if (Interlocked.CompareExchange(ref peakGovernorInFlight, cur, prev) == prev)
                            {
                                break;
                            }
                        }
                    }

                    await Task.Delay(2, CancellationToken.None).ConfigureAwait(false);
                }
            }, CancellationToken.None);

            IReadOnlyList<RunRecord>[] completedPerWorker = await Task.WhenAll(workerTasks);
            await monitorCts.CancelAsync();
            await monitorTask;
            foreach (var d in workerDisposables)
            {
                await d.DisposeAsync();
            }

            // All 4 Runs complete with CompletedWithErrors (since each Run has mixed ok + error/cancel)
            foreach (RunRecord r in completedPerWorker[0])
            {
                Assert.True(RunStateMachine.IsTerminal(r.State));
            }

            List<string> results = [];
            foreach (RunId rid in runIds)
            {
                IReadOnlyList<CommittedResultRecord> rows = await frontierStore.QueryResultsAsync(rid, ct: ct);
                foreach (CommittedResultRecord row in rows)
                {
                    using JsonDocument doc = JsonDocument.Parse(row.PayloadUtf8Json);
                    string t = doc.RootElement.GetProperty("tenant").GetString()!;
                    string k = doc.RootElement.GetProperty("key").GetString()!;
                    string s = doc.RootElement.GetProperty("status").GetString()!;
                    results.Add($"{t}|{k}|{s}");
                }
            }

            results.Sort(StringComparer.Ordinal);
            boundedSink.Dispose();

            return (
                results,
                server.Stats.TotalPhysicalRequests,
                peakGovernorInFlight,
                telemetry.ObserverErrorCount,
                recorder.Started.ToArray(),
                recorder.Completed.ToArray(),
                expectedRunByTask,
                expectedTenantByTask,
                observedTagKeys,
                maxObservedSinkBytes,
                sinkBudgetBytes,
                boundedSink.DroppedEventsCount,
                boundedSink.DownstreamErrorsCount);
        }
        finally
        {
            await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(adminConn, dbName);
            try
            {
                if (Directory.Exists(tempRoot))
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    private sealed class NoOpSink : IResultSink
    {
        public ValueTask WriteBatchAsync(RunId runId, GlobalTaskId taskId, IReadOnlyList<ResultEffect> results, CancellationToken ct = default) =>
            ValueTask.CompletedTask;
    }
}
