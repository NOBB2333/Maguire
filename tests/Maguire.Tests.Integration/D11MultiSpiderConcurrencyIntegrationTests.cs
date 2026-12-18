using System.Collections.Concurrent;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Observability;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Integration;

public sealed record D11WorkloadInput(string BaseUri, string Mode, string Key);
public sealed record D11OutcomeRecord(string Tenant, string Key, string Status);

/// <summary>
/// Multi-tenant concurrent test spider exercising mixed success, retry, cancellation, and error outcomes (D11).
/// </summary>
[Spider("d11-concurrent")]
public sealed class ConcurrentWorkloadSpider : Spider
{
    [SpiderOperation("d11.exec")]
    public async ValueTask RunAsync(D11WorkloadInput input, SpiderContext ctx, CancellationToken ct)
    {
        Uri baseUri = new(input.BaseUri, UriKind.Absolute);

        if (input.Mode == "cancel")
        {
            using CancellationTokenSource localCancel = CancellationTokenSource.CreateLinkedTokenSource(ct);
            await using SpiderResponse streamResp = await ctx.Http.SendAsync(
                RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/slow-stream?chunks=20&chunkSize=512&delayMs=20").AbsoluteUri),
                rb => rb.WithResponseMode(ResponseMode.Stream),
                localCancel.Token);
            Stream s = streamResp.OpenStream();
            byte[] buf = new byte[512];
            int firstRead = await s.ReadAsync(buf, localCancel.Token);
            Assert.True(firstRead > 0);
            await localCancel.CancelAsync();
            while (await s.ReadAsync(buf, localCancel.Token) > 0)
            {
            }

            return;
        }

        if (input.Mode == "error")
        {
            await using SpiderResponse failResp = await ctx.Http.SendAsync(
                Request.Post(new Uri(baseUri, "/api/detail").AbsoluteUri, body: RequestBodySpec.FromJsonString("{\"sku\":\"ERR\"}")),
                ct);
            throw new InvalidOperationException($"Permanent failure status {failResp.StatusCode}");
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
            throw new InvalidOperationException($"Unexpected status {resp.StatusCode}");
        }

        await ctx.EmitResultAsync(
            new D11OutcomeRecord(ctx.TenantId.Value, input.Key, input.Mode),
            businessKey: input.Key,
            cancellationToken: ct);
    }
}

public sealed class D11MultiSpiderConcurrencyIntegrationTests
{
    private static readonly SpiderVersionId VersionId = new("D11.Spiders", "1.0.0", "sha256:d11");

    private sealed class DisabledObserver : IExecutionObserver
    {
        public void OnStarted(in ExecutionInfo info) { }
        public void OnCompleted(in ExecutionOutcome outcome) { }
    }

    private static ISpiderPackageRegistration GetRegistration()
    {
        SpiderPackageRegistrationAttribute attr = typeof(ConcurrentWorkloadSpider).Assembly
            .GetCustomAttributes<SpiderPackageRegistrationAttribute>()
            .First();
        return (ISpiderPackageRegistration)Activator.CreateInstance(attr.RegistrationType)!;
    }

    [Fact]
    public async Task Hundred_Concurrent_MultiTenant_Spiders_Preserve_Correlation_And_Identical_Outcomes_Observer_On_Vs_Off_D11()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        (List<string> resultsOn, int peakGovernorInFlightOn, long totalReqsOn, IReadOnlyList<ExecutionInfo> started, IReadOnlyList<ExecutionOutcome> completed) =
            await RunHundredSpidersAsync(enableObserver: true, ct);

        (List<string> resultsOff, int peakGovernorInFlightOff, long totalReqsOff, _, _) =
            await RunHundredSpidersAsync(enableObserver: false, ct);

        // Observer ON vs OFF must produce identical business result sets and respect MaxConcurrency == 8
        Assert.Equal(resultsOn, resultsOff);
        Assert.Equal(70, resultsOn.Count); // 70 success/retry tasks out of 100 (20 cancel + 10 permanent error)
        Assert.InRange(peakGovernorInFlightOn, 1, 8);
        Assert.InRange(peakGovernorInFlightOff, 1, 8);
        Assert.Equal(totalReqsOn, totalReqsOff);

        // Verify steady-state Kestrel MaxObservedInFlight never exceeds MaxConcurrency == 8 when streams complete normally
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);
        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        await using TestRuntimeStack steadyStack = new(
            [server.Authority],
            initialPolicies: [new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 8, null, null)]);

        Task[] steadyCalls = Enumerable.Range(0, 32).Select(async i =>
        {
            ISpiderClient client = new ExecutorBackedSpiderClient(
                steadyStack.Executor,
                TestRuntimeStack.CreateContext($"t-{i % 4}", "steady", taskId: i + 1, ct: ct));
            await using SpiderResponse resp = await client.SendAsync(
                RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/slow-stream?chunks=4&chunkSize=512&delayMs=10").AbsoluteUri),
                rb => rb.WithResponseMode(ResponseMode.Stream),
                ct);
            await using Stream s = resp.OpenStream();
            byte[] buf = new byte[1024];
            while (await s.ReadAsync(buf, ct) > 0)
            {
            }
        }).ToArray();

        await Task.WhenAll(steadyCalls);
        Assert.InRange(server.Stats.MaxObservedInFlight, 1, 8);

        // Verify correlation IDs (TenantId, RunId, TaskId, Attempt) never cross-contaminate across the 100 concurrent tasks!
        Dictionary<long, (string Tenant, long Run)> expectedIdentityByTask = [];
        for (int i = 0; i < 100; i++)
        {
            long taskId = i + 1;
            string expectedTenant = $"tenant-{i % 4}";
            long expectedRun = 1000 + (i % 4);
            expectedIdentityByTask[taskId] = (expectedTenant, expectedRun);
        }

        List<ExecutionInfo> taskStarts = started.Where(s => s.Stage == ExecutionStage.TaskAttempt).ToList();
        List<ExecutionOutcome> taskCompletes = completed.Where(c => c.Stage == ExecutionStage.TaskAttempt).ToList();
        Assert.Equal(100, taskStarts.Count);
        Assert.Equal(100, taskCompletes.Count);

        foreach (ExecutionInfo info in taskStarts)
        {
            (string expectedTenant, long expectedRun) = expectedIdentityByTask[info.TaskId!.Value.Value];
            Assert.Equal(expectedTenant, info.TenantId!.Value.Value);
            Assert.Equal(expectedRun, info.RunId!.Value.Value);
        }

        foreach (ExecutionOutcome outcome in taskCompletes)
        {
            (string expectedTenant, long expectedRun) = expectedIdentityByTask[outcome.TaskId!.Value.Value];
            Assert.Equal(expectedTenant, outcome.TenantId!.Value.Value);
            Assert.Equal(expectedRun, outcome.RunId!.Value.Value);
        }

        foreach (ExecutionOutcome reqOutcome in completed.Where(c => c.Stage == ExecutionStage.PhysicalRequest))
        {
            (string expectedTenant, long expectedRun) = expectedIdentityByTask[reqOutcome.TaskId!.Value.Value];
            Assert.Equal(expectedTenant, reqOutcome.TenantId!.Value.Value);
            Assert.Equal(expectedRun, reqOutcome.RunId!.Value.Value);
            Assert.NotNull(reqOutcome.RequestId);
        }
    }

    private static async Task<(List<string> Results, int PeakGovernorInFlight, long TotalRequests, IReadOnlyList<ExecutionInfo> Started, IReadOnlyList<ExecutionOutcome> Completed)> RunHundredSpidersAsync(
        bool enableObserver,
        CancellationToken ct)
    {
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { SignatureWindow = TimeSpan.FromSeconds(5) },
            ct);

        ResourceScopeKey globalScope = new(ResourceScopeKind.Global, "global");
        IExecutionObserver rawObserver = enableObserver ? new RecordingExecutionObserver() : new DisabledObserver();
        RecordingExecutionObserver? recorder = rawObserver as RecordingExecutionObserver;

        await using TestRuntimeStack stack = new(
            [server.Authority],
            initialPolicies:
            [
                new ResourceQuotaPolicy(globalScope, new PolicyRevision(1), MaxConcurrency: 8, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
            ],
            observer: enableObserver ? new FaultIsolatedExecutionObserver([rawObserver]) : rawObserver);

        SdkSpiderPackageExecutor packageExecutor = new(stack.Executor, VersionId, GetRegistration());
        ExecutionEngine engine = new(
            packageExecutor,
            stack.Executor,
            stack.Sessions,
            stack.Governor,
            stack.Pipeline,
            observer: enableObserver ? new FaultIsolatedExecutionObserver([rawObserver]) : rawObserver);

        int peakGovernorInFlight = 0;
        using CancellationTokenSource monitorCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task monitorTask = Task.Run(async () =>
        {
            while (!monitorCts.IsCancellationRequested)
            {
                ResourcePolicySnapshot? snap = await stack.Governor.GetPolicySnapshotAsync(globalScope, CancellationToken.None).ConfigureAwait(false);
                if (snap is not null)
                {
                    int current = snap.CurrentInFlight;
                    while (current > peakGovernorInFlight)
                    {
                        int prev = peakGovernorInFlight;
                        if (Interlocked.CompareExchange(ref peakGovernorInFlight, current, prev) == prev)
                        {
                            break;
                        }
                    }
                }

                await Task.Delay(2, CancellationToken.None).ConfigureAwait(false);
            }
        }, CancellationToken.None);

        Task<AttemptOutcome>[] tasks = new Task<AttemptOutcome>[100];
        for (int i = 0; i < 100; i++)
        {
            int idx = i;
            string mode = (idx % 10) switch
            {
                0 => "error",
                1 or 2 => "cancel",
                3 or 4 => "retry",
                _ => "ok",
            };

            string tenant = $"tenant-{idx % 4}";
            RunId runId = new(1000 + (idx % 4));
            GlobalTaskId taskId = new(idx + 1);
            string key = $"k-{idx}";

            byte[] inputBytes = JsonSerializer.SerializeToUtf8Bytes(
                new D11WorkloadInput(server.BaseUri.AbsoluteUri, mode, key),
                SpiderJsonDefaults.Options);

            TaskSpec spec = new(
                TaskKind.Operation,
                new SpiderId("d11-concurrent"),
                VersionId,
                "d11.exec",
                typeof(D11WorkloadInput).FullName!,
                inputBytes,
                null,
                null,
                key,
                new TenantId(tenant),
                new SolutionId("sol-d11"),
                "synthetic",
                $"scope-{tenant}");

            LeasedTask leased = new(taskId, new AttemptEpoch(1), spec, DateTimeOffset.UtcNow.AddMinutes(5));
            tasks[idx] = engine.ExecuteTaskAsync(runId, leased, RunGeneration.Initial, ct).AsTask();
        }

        AttemptOutcome[] outcomes = await Task.WhenAll(tasks);
        await monitorCts.CancelAsync();
        await monitorTask;

        ResourcePolicySnapshot finalSnap = (await stack.Governor.GetPolicySnapshotAsync(globalScope, ct))!;
        Assert.Equal(0, finalSnap.CurrentInFlight);

        Assert.Equal(70, outcomes.Count(o => o.Kind == AttemptOutcomeKind.Succeeded));
        Assert.Equal(20, outcomes.Count(o => o.Kind == AttemptOutcomeKind.Cancelled));
        Assert.Equal(10, outcomes.Count(o => o.Kind == AttemptOutcomeKind.PermanentFailure));

        List<string> results = stack.ResultSink.Results
            .Select(r =>
            {
                D11OutcomeRecord dto = JsonSerializer.Deserialize<D11OutcomeRecord>(r.Result.PayloadUtf8Json.Span, SpiderJsonDefaults.Options)!;
                return $"{dto.Tenant}|{dto.Key}|{dto.Status}";
            })
            .OrderBy(static s => s, StringComparer.Ordinal)
            .ToList();

        return (
            results,
            peakGovernorInFlight,
            server.Stats.TotalPhysicalRequests,
            recorder?.Started.ToArray() ?? Array.Empty<ExecutionInfo>(),
            recorder?.Completed.ToArray() ?? Array.Empty<ExecutionOutcome>());
    }
}
