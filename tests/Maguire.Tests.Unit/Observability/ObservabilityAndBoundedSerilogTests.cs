using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Observability;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using Xunit;

namespace Maguire.Tests.Unit.Observability;

public sealed class ObservabilityAndBoundedSerilogTests
{
    private sealed class PluginPayloadDto
    {
        public string Secret { get; init; } = "secret";
    }

    private sealed class PluginCustomException(string msg) : Exception(msg);

    private sealed class ThrowingExecutionObserver : IExecutionObserver
    {
        public void OnStarted(in ExecutionInfo info) => throw new InvalidOperationException("observer start boom");
        public void OnCompleted(in ExecutionOutcome outcome) => throw new InvalidOperationException("observer complete boom");
    }

    private sealed class BlockingDownstreamSink : ILogEventSink
    {
        private readonly ManualResetEventSlim _gate = new(false);
        private readonly TaskCompletionSource _firstEmitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public List<LogEvent> Received { get; } = [];
        public Task FirstEmitted => _firstEmitted.Task;

        public void ReleaseGate() => _gate.Set();

        public void Emit(LogEvent logEvent)
        {
            _gate.Wait();
            lock (Received)
            {
                Received.Add(logEvent);
            }

            _firstEmitted.TrySetResult();
        }
    }

    private sealed class GatedResultSink : IResultSink
    {
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int WrittenCount { get; private set; }

        public void Release() => _gate.TrySetResult();

        public async ValueTask WriteBatchAsync(RunId runId, GlobalTaskId taskId, IReadOnlyList<ResultEffect> results, CancellationToken ct = default)
        {
            await _gate.Task.WaitAsync(ct).ConfigureAwait(false);
            WrittenCount += results.Count;
        }
    }

    [Fact]
    public void FaultIsolatedExecutionObserver_Catches_Observer_Exceptions_And_Emits_Only_LowCardinality_Metric_Tags()
    {
        using RuntimeTelemetry telemetry = new();
        List<KeyValuePair<string, object?>> capturedTags = [];

        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == RuntimeTelemetry.InstrumentationName)
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                capturedTags.Add(tag);
            }
        });
        listener.SetMeasurementEventCallback<double>((_, _, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                capturedTags.Add(tag);
            }
        });
        listener.Start();

        FaultIsolatedExecutionObserver observer = new([new ThrowingExecutionObserver()], telemetry);

        ExecutionInfo startInfo = new(
            ExecutionStage.PhysicalRequest,
            DateTimeOffset.UtcNow,
            new TenantId("tenant-secret"),
            new SolutionId("sol-1"),
            new SpiderId("spider-secret"),
            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
            new RunId(999),
            new GlobalTaskId(888),
            new AttemptEpoch(1),
            requestId: 777);

        ExecutionOutcome outcome = new(
            ExecutionStage.PhysicalRequest,
            ExecutionOutcomeKind.Succeeded,
            durationMs: 12.5,
            waitDurationMs: 3.0,
            waitReason: ResourceWaitReason.SpiderLimit,
            tenantId: new TenantId("tenant-secret"),
            spiderId: new SpiderId("spider-secret"),
            runId: new RunId(999),
            taskId: new GlobalTaskId(888),
            attempt: new AttemptEpoch(1),
            requestId: 777);

        // Must NOT throw even though inner observer throws on both calls
        observer.OnStarted(in startInfo);
        observer.OnCompleted(in outcome);

        Assert.Equal(2, telemetry.ObserverErrorCount);

        HashSet<string> allowedTagKeys = ["stage", "outcome", "wait_reason"];
        Assert.NotEmpty(capturedTags);
        foreach (KeyValuePair<string, object?> tag in capturedTags)
        {
            Assert.Contains(tag.Key, allowedTagKeys);
        }
    }

    [Fact]
    public async Task BoundedByteBudgetSink_Drops_On_Saturation_Scrubs_Secrets_And_Releases_Plugin_Object_References_D11()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        BlockingDownstreamSink downstream = new();
        BoundedSerilogOptions options = new()
        {
            QueueCapacity = 4,
            MaxEventBytes = 512,
            MaxBufferedBytes = 1024,
            FlushTimeoutMs = 200,
        };

        using BoundedByteBudgetSink boundedSink = new(downstream, options);
        using Logger logger = new LoggerConfiguration()
            .MinimumLevel.Information()
            .WriteTo.Sink(boundedSink)
            .CreateLogger();

        WeakReference dtoRef = EmitSensitiveObjectAndReturnWeakRef(logger);
        Assert.True(boundedSink.CurrentBufferedBytes <= options.MaxBufferedBytes);

        // Saturate queue + byte budget without blocking caller thread
        Stopwatch sw = Stopwatch.StartNew();
        for (int i = 0; i < 50; i++)
        {
            logger.Information(
                "Call Authorization: Bearer top-secret-{Index} url=https://example.com?token=abc123&ok=1",
                i);
            Assert.True(boundedSink.CurrentBufferedBytes <= options.MaxBufferedBytes);
        }
        sw.Stop();

        Assert.True(sw.Elapsed < TimeSpan.FromSeconds(1), $"Hot-path Emit blocked unexpectedly ({sw.Elapsed}).");
        Assert.True(boundedSink.DroppedEventsCount > 0, "Expected excess events to be dropped under saturation.");

        // Verify GC can collect the DTO and Exception immediately while downstream sink is still blocked!
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.False(dtoRef.IsAlive, "Async log queue must not retain strong references to plugin DTOs or Exceptions.");

        // Unblock downstream and wait deterministically for at least one emitted event.
        downstream.ReleaseGate();
        await downstream.FirstEmitted.WaitAsync(TimeSpan.FromSeconds(15), ct);

        lock (downstream.Received)
        {
            Assert.True(
                downstream.Received.Count > 0,
                $"Expected emitted events after gate release (emitted={boundedSink.EmittedEventsCount}, dropped={boundedSink.DroppedEventsCount}, bufferedBytes={boundedSink.CurrentBufferedBytes}, downstreamErrors={boundedSink.DownstreamErrorsCount}).");
            foreach (LogEvent emitted in downstream.Received)
            {
                string rendered = emitted.RenderMessage();
                Assert.DoesNotContain("top-secret", rendered, StringComparison.Ordinal);
                Assert.DoesNotContain("abc123", rendered, StringComparison.Ordinal);
                Assert.DoesNotContain("RawSecretValue", rendered, StringComparison.Ordinal);
                Assert.Null(emitted.Exception);
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference EmitSensitiveObjectAndReturnWeakRef(ILogger logger)
    {
        PluginPayloadDto dto = new() { Secret = "RawSecretValue" };
        PluginCustomException ex = new("boom Authorization: Bearer RawSecretValue");
        logger.Error(ex, "Failed processing {Payload} with Authorization: Bearer RawSecretValue", dto);
        return new WeakReference(dto);
    }

    [Fact]
    public async Task LocalResourceGovernor_Enforces_Zero_Concurrency_And_Drains_On_Policy_Reduction()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        ResourceScopeKey spiderScope = new(ResourceScopeKind.Spider, "spider-zero");
        using LocalResourceGovernor governor = new([
            new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 0, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
        ]);

        HttpAdmissionRequest request = new(
            new TenantId("t1"),
            new SolutionId("s1"),
            new SpiderId("spider-zero"),
            new RunId(1),
            RequestTarget.ForSource("src", "https://example.com/a"),
            new WorkerIdentity(new WorkerId("w1"), 1));

        using CancellationTokenSource shortTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        shortTimeout.CancelAfter(60);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await governor.AcquireHttpPermitAsync(request, shortTimeout.Token));

        // Raise concurrency to 2, acquire both permits, then reduce to 1 -> Draining -> Satisfied
        await governor.UpdatePolicyAsync(
            new ResourceQuotaPolicy(spiderScope, new PolicyRevision(2), MaxConcurrency: 2, null, null),
            ct);

        IResourcePermit p1 = await governor.AcquireHttpPermitAsync(request, ct);
        IResourcePermit p2 = await governor.AcquireHttpPermitAsync(request, ct);

        ResourcePolicySnapshot draining = await governor.UpdatePolicyAsync(
            new ResourceQuotaPolicy(spiderScope, new PolicyRevision(3), MaxConcurrency: 1, null, null),
            ct);
        Assert.Equal(PolicyEnforcementState.Draining, draining.Policy.State);
        Assert.Equal(2, draining.CurrentInFlight);

        await p1.DisposeAsync();
        ResourcePolicySnapshot satisfied = (await governor.GetPolicySnapshotAsync(spiderScope, ct))!;
        Assert.Equal(PolicyEnforcementState.Satisfied, satisfied.Policy.State);
        Assert.Equal(1, satisfied.CurrentInFlight);

        await p2.DisposeAsync();
    }

    [Fact]
    public async Task ResultPipeline_Enforces_ByteBudget_Backpressure_And_Releases_On_Sink_Drain()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        GatedResultSink gatedSink = new();

        await using ResultPipeline pipeline = new(
            gatedSink,
            governor,
            new ResultPipelineOptions { MaxQueuedBatches = 8, MaxQueuedBytes = 300 });

        byte[] payload = new byte[200];
        ValueTask first = pipeline.SubmitAsync(new RunId(1), new GlobalTaskId(1), [new ResultEffect("s", payload)], ct);

        // Wait briefly until first batch is dequeued by consumer or queued in byte budget
        // Submit second batch of 200 bytes; total 400 > 300, so while consumer is blocked on first batch:
        // first already reserved 200 bytes until WriteBatchAsync completes -> second MUST wait on byte budget!
        await Task.Delay(30, ct);
        Task secondTask = pipeline.SubmitAsync(new RunId(1), new GlobalTaskId(2), [new ResultEffect("s", payload)], ct).AsTask();
        await Task.Delay(30, ct);
        Assert.False(secondTask.IsCompleted);

        gatedSink.Release();
        await first;
        await secondTask;
        Assert.Equal(2, gatedSink.WrittenCount);
        Assert.Equal(0, pipeline.CurrentQueuedBytes);
    }
}
