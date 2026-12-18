using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Transport.Http;

namespace Maguire.Tests.Integration;

internal sealed class RecordingExecutionObserver : IExecutionObserver
{
    public ConcurrentQueue<ExecutionInfo> Started { get; } = new();
    public ConcurrentQueue<ExecutionOutcome> Completed { get; } = new();

    public void OnStarted(in ExecutionInfo info) => Started.Enqueue(info);

    public void OnCompleted(in ExecutionOutcome outcome) => Completed.Enqueue(outcome);

    public int PhysicalRequestStartedCount =>
        Started.Count(static s => s.Stage == ExecutionStage.PhysicalRequest);

    public int PhysicalRequestCompletedCount =>
        Completed.Count(static c => c.Stage == ExecutionStage.PhysicalRequest);
}

internal sealed class InMemoryResultSink : IResultSink
{
    public ConcurrentQueue<(RunId RunId, GlobalTaskId TaskId, ResultEffect Result)> Results { get; } = new();

    public ValueTask WriteBatchAsync(
        RunId runId,
        GlobalTaskId taskId,
        IReadOnlyList<ResultEffect> results,
        CancellationToken ct = default)
    {
        foreach (ResultEffect item in results)
        {
            Results.Enqueue((runId, taskId, item));
        }

        return ValueTask.CompletedTask;
    }
}

internal sealed class TestRuntimeStack : IAsyncDisposable
{
    public TestRuntimeStack(
        IEnumerable<string> allowedLoopbackAuthorities,
        IEnumerable<ResourceQuotaPolicy>? initialPolicies = null,
        IExecutionObserver? observer = null,
        RequestExecutorOptions? executorOptions = null,
        HttpTransportOptions? transportOptions = null)
    {
        EndpointSecurityPolicy securityPolicy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>(allowedLoopbackAuthorities, StringComparer.OrdinalIgnoreCase),
        };

        SecurityValidator = new EndpointSecurityValidator(securityPolicy);
        Transport = new HttpTransport(transportOptions, SecurityValidator);
        Governor = new LocalResourceGovernor(initialPolicies);
        Sessions = new InMemorySessionManager();
        Recorder = new RecordingExecutionObserver();
        IExecutionObserver effectiveObserver = observer ?? new FaultIsolatedExecutionObserver([Recorder]);
        Executor = new RequestExecutor(Governor, Sessions, Transport, effectiveObserver, executorOptions);
        ResultSink = new InMemoryResultSink();
        Pipeline = new ResultPipeline(ResultSink, Governor);
    }

    public EndpointSecurityValidator SecurityValidator { get; }
    public HttpTransport Transport { get; }
    public LocalResourceGovernor Governor { get; }
    public InMemorySessionManager Sessions { get; }
    public RecordingExecutionObserver Recorder { get; }
    public RequestExecutor Executor { get; }
    public InMemoryResultSink ResultSink { get; }
    public ResultPipeline Pipeline { get; }

    public static RequestExecutionContext CreateContext(
        string tenantId = "tenant-a",
        string spiderId = "spider-1",
        long runId = 1,
        long taskId = 1,
        long attempt = 1,
        ISessionHandle? session = null,
        CancellationToken ct = default) =>
        new(
            new TenantId(tenantId),
            new SolutionId("sol-1"),
            new SpiderId(spiderId),
            new SpiderVersionId("Test.Pkg", "1.0.0", "sha256:test"),
            new RunId(runId),
            new GlobalTaskId(taskId),
            new AttemptEpoch(attempt),
            new WorkerIdentity(new WorkerId("worker-1"), 1),
            session,
            ct);

    public static string ComputeHmacHex(string secret, string message) =>
        Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes(message)));

    public static string ComputeSha256Hex(ReadOnlySpan<byte> bytes) =>
        Convert.ToHexStringLower(SHA256.HashData(bytes));

    public async ValueTask DisposeAsync()
    {
        await Pipeline.DisposeAsync().ConfigureAwait(false);
        Transport.Dispose();
        Governor.Dispose();
    }
}
