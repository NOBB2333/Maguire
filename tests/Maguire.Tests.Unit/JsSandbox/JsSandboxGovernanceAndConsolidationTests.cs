using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Unit.JsSandbox;

public sealed class JsSandboxGovernanceAndConsolidationTests
{
    [Fact]
    public void SpiderPackageManifest_Rejects_Null_Or_Whitespace_RequiredCapabilities()
    {
        string jsonNull = """
            {
              "manifestVersion": 2,
              "packageId": "demo.null-cap",
              "version": "1.0.0",
              "sdkVersion": "1.2.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["op"] }],
              "requiredCapabilities": ["js.node.v1", null]
            }
            """;
        Assert.Throws<SpiderPackageValidationException>(() =>
            SpiderPackageManifest.ParseAndValidate(Encoding.UTF8.GetBytes(jsonNull)));

        string jsonBlank = """
            {
              "manifestVersion": 2,
              "packageId": "demo.blank-cap",
              "version": "1.0.0",
              "sdkVersion": "1.2.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["op"] }],
              "requiredCapabilities": ["js.node.v1", "   "]
            }
            """;
        Assert.Throws<SpiderPackageValidationException>(() =>
            SpiderPackageManifest.ParseAndValidate(Encoding.UTF8.GetBytes(jsonBlank)));
    }

    [Fact]
    public async Task LocalResourceGovernor_Enforces_Spider_MaxConcurrency_For_JsSandbox()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new(
        [
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Spider, "js-pure-sign"),
                new PolicyRevision(1),
                MaxConcurrency: 2,
                MaxRequestsPerSecond: null,
                MaxBufferedBytes: null),
        ]);

        JsSandboxAdmissionRequest req = new(
            new TenantId("default"),
            new SolutionId("default"),
            new SpiderId("js-pure-sign"),
            new RunId(101),
            new WorkerIdentity(new WorkerId("w1"), 1),
            "sign");

        IResourcePermit p1 = await governor.AcquireJsSandboxPermitAsync(req, ct);
        IResourcePermit p2 = await governor.AcquireJsSandboxPermitAsync(req, ct);
        Assert.Equal(ResourceStageKind.JsSandbox, p1.Stage);

        ValueTask<IResourcePermit> p3Task = governor.AcquireJsSandboxPermitAsync(req, ct);
        await Task.Delay(60, ct);
        Assert.False(p3Task.IsCompleted);

        ResourceGovernorSnapshot snap = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot jsStage = Assert.Single(snap.Stages, s => s.Stage == ResourceStageKind.JsSandbox);
        Assert.Equal(2, jsStage.InUse);
        Assert.True(jsStage.Waiters.CurrentWaiting >= 1);

        await p1.DisposeAsync();
        IResourcePermit p3 = await p3Task.AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct);
        await p2.DisposeAsync();
        await p3.DisposeAsync();

        ResourceGovernorSnapshot after = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot afterJs = Assert.Single(after.Stages, s => s.Stage == ResourceStageKind.JsSandbox);
        Assert.Equal(0, afterJs.InUse);
    }

    [Fact]
    public async Task ClusterResourceGovernor_Caps_JsSandbox_By_Spider_Policy_Without_Starving_Other_Spiders()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryQuotaGrantAuthority authority = new();
        await authority.UpsertPolicyAsync(new ResourceQuotaPolicy(
            new ResourceScopeKey(ResourceScopeKind.Spider, "js-pure-sign"),
            new PolicyRevision(1),
            MaxConcurrency: 2,
            MaxRequestsPerSecond: null,
            MaxBufferedBytes: null), ct);

        WorkerIdentity worker = new(new WorkerId("w1"), 1);
        await using ClusterResourceGovernor governor = new(
            worker,
            authority,
            new ClusterResourceGovernorOptions
            {
                ConcurrencyOptions = new MaguireConcurrencyOptions
                {
                    Pipeline = new PipelineSlotOptions { JsSandboxSlots = 4 },
                },
            });

        JsSandboxAdmissionRequest constrainedReq = new(
            new TenantId("default"),
            new SolutionId("default"),
            new SpiderId("js-pure-sign"),
            new RunId(201),
            worker,
            "sign");

        IResourcePermit p1 = await governor.AcquireJsSandboxPermitAsync(constrainedReq, ct);
        IResourcePermit p2 = await governor.AcquireJsSandboxPermitAsync(constrainedReq, ct);

        // Third concurrent call for js-pure-sign MUST block on Spider policy (maxConcurrency=2),
        // while still releasing its local stage slot so js-other can proceed on this Host (capacity 4).
        Task<IResourcePermit> p3Task = governor.AcquireJsSandboxPermitAsync(constrainedReq, ct).AsTask();
        await Task.Delay(80, ct);
        Assert.False(p3Task.IsCompleted);

        JsSandboxAdmissionRequest otherReq = constrainedReq with { SpiderId = new SpiderId("js-other") };
        await using IResourcePermit otherPermit = await governor.AcquireJsSandboxPermitAsync(otherReq, ct);
        ResourceGovernorSnapshot mid = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot jsStage = Assert.Single(mid.Stages, s => s.Stage == ResourceStageKind.JsSandbox);
        Assert.Equal(4, jsStage.Limit);
        Assert.Equal(3, jsStage.InUse);
        Assert.Equal(1, jsStage.Available);

        await p1.DisposeAsync();
        IResourcePermit p3 = await p3Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
        await p2.DisposeAsync();
        await p3.DisposeAsync();
    }

    [Fact]
    public async Task SandboxBackedSpiderJsClient_Acquires_Governor_Permit_And_Caps_Peak_Concurrency()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new(
        [
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Spider, "js-pure-sign"),
                new PolicyRevision(1),
                MaxConcurrency: 2,
                MaxRequestsPerSecond: null,
                MaxBufferedBytes: null),
        ]);

        CountingFakeSandbox sandbox = new();
        SandboxBackedSpiderJsClient client = new(
            sandbox,
            new TenantId("default"),
            new SpiderVersionId("pkg", "1.0.2", "sha256:abc"),
            Guid.NewGuid(),
            ct,
            governor,
            new SolutionId("default"),
            new SpiderId("js-pure-sign"),
            new RunId(301),
            new WorkerIdentity(new WorkerId("w1"), 1));

        JsonElement[] results = await Task.WhenAll(
            Enumerable.Range(0, 6).Select(_ => client.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { ok = true }), ct).AsTask()));

        Assert.Equal(6, results.Length);
        Assert.True(sandbox.PeakConcurrency <= 2, $"Expected peak JS concurrency <= 2, observed {sandbox.PeakConcurrency}.");
    }

    [Fact]
    public async Task DeferredReleaseLease_Retains_Governor_Permit_Until_Process_Exit_Is_Confirmed()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new(
        [
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Spider, "js-zombie"),
                new PolicyRevision(1),
                MaxConcurrency: 1,
                MaxRequestsPerSecond: null,
                MaxBufferedBytes: null),
        ]);

        TaskCompletionSource releaseReap = new(TaskCreationOptions.RunContinuationsAsynchronously);
        DeferredExitFakeSandbox sandbox = new(releaseReap.Task);
        SandboxBackedSpiderJsClient client = new(
            sandbox,
            new TenantId("default"),
            new SpiderVersionId("pkg", "1.0.2", "sha256:def"),
            Guid.NewGuid(),
            ct,
            governor,
            new SolutionId("default"),
            new SpiderId("js-zombie"),
            new RunId(401),
            new WorkerIdentity(new WorkerId("w1"), 1));

        JsonElement first = await client.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { step = 1 }), ct);
        Assert.Equal(1, first.GetProperty("step").GetInt32());

        // Background reap has NOT completed yet => Spider:js-zombie permit MUST still be occupied!
        ResourceGovernorSnapshot mid = await governor.GetSnapshotAsync(ct);
        StageResourceSnapshot jsStage = Assert.Single(mid.Stages, s => s.Stage == ResourceStageKind.JsSandbox);
        Assert.Equal(1, jsStage.InUse);

        releaseReap.SetResult();
        for (int i = 0; i < 40; i++)
        {
            ResourceGovernorSnapshot polled = await governor.GetSnapshotAsync(ct);
            if (Assert.Single(polled.Stages, s => s.Stage == ResourceStageKind.JsSandbox).InUse == 0)
            {
                break;
            }

            await Task.Delay(25, ct);
        }

        ResourceGovernorSnapshot after = await governor.GetSnapshotAsync(ct);
        Assert.Equal(0, Assert.Single(after.Stages, s => s.Stage == ResourceStageKind.JsSandbox).InUse);
    }

    [Fact]
    public async Task MixedStreamingHttpAndJs_FailsClosed_WhileStreamingPermitActive_AndSucceedsAfterEof()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new(
        [
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Spider, "js-mixed"),
                new PolicyRevision(1),
                MaxConcurrency: 1,
                MaxRequestsPerSecond: null,
                MaxBufferedBytes: null),
        ]);

        // Simulate a real active streaming HTTP response permit on this Task attempt (mirrors RequestExecutor._activeStreamingByAttempt).
        StreamingProbeRequestExecutor requestExecutor = new(hasActiveStreamingPermit: true);
        CountingFakeSandbox sandbox = new();
        SdkSpiderPackageExecutor executor = new(
            requestExecutor,
            new SpiderVersionId("pkg", "1.0.2", "sha256:mix"),
            new MixedStreamingRegistration(),
            assetClient: null,
            jsSandbox: sandbox,
            resourceGovernor: governor);

        SpiderExecutionRequest execRequest = new(
            new TenantId("default"),
            new SolutionId("default"),
            new SpiderId("js-mixed"),
            new SpiderVersionId("pkg", "1.0.2", "sha256:mix"),
            new RunId(501),
            new GlobalTaskId(1),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            TargetName: "mix.handle",
            InputUtf8Json: ReadOnlyMemory<byte>.Empty,
            DefaultSourceId: "src",
            DefaultAuthorizationScope: "scope",
            Session: new FakeSessionHandle(),
            CancellationToken: ct);

        await using Maguire.Abstractions.Models.TransportResponse openStreamResponse = new(
            new Maguire.Abstractions.Models.TransportMetadata(
                200,
                new Uri("https://example.com/stream"),
                new Dictionary<string, IReadOnlyList<string>>(),
                "application/octet-stream",
                4,
                "1.1",
                new Maguire.Abstractions.Models.TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
            Maguire.Abstractions.Ownership.ResponseBody.FromStream(new MemoryStream([1, 2, 3, 4]), 4));

        // Single call while streaming HTTP permit is active => immediate fail-closed Unsupported (no deadlock, no over-commit).
        JsSandboxException singleEx = await Assert.ThrowsAsync<JsSandboxException>(() =>
            executor.ExecuteHandlerAsync(execRequest, openStreamResponse, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct));
        Assert.Equal(JsSandboxErrorKind.Unsupported, singleEx.ErrorKind);
        Assert.Equal(0, sandbox.PeakConcurrency);

        // Parallel Task.WhenAll calls while streaming HTTP permit is active => ALL fail closed immediately.
        await using Maguire.Abstractions.Models.TransportResponse parallelStreamResponse = new(
            openStreamResponse.Metadata,
            Maguire.Abstractions.Ownership.ResponseBody.FromStream(new MemoryStream([5, 6, 7, 8]), 4));
        SpiderExecutionRequest parallelRequest = execRequest with { TargetName = "mix.parallel" };
        JsSandboxException parallelEx = await Assert.ThrowsAsync<JsSandboxException>(() =>
            executor.ExecuteHandlerAsync(parallelRequest, parallelStreamResponse, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct));
        Assert.Equal(JsSandboxErrorKind.Unsupported, parallelEx.ErrorKind);
        Assert.Equal(0, sandbox.PeakConcurrency);

        // Once the streaming response hits EOF / is disposed, HasActiveStreamingHttpPermit flips to false => normal governor path succeeds.
        requestExecutor.SetActiveStreamingPermit(false);
        await using Maguire.Abstractions.Models.TransportResponse completedStreamResponse = new(
            openStreamResponse.Metadata,
            Maguire.Abstractions.Ownership.ResponseBody.FromStream(new MemoryStream([9, 10, 11, 12]), 4));
        Maguire.Abstractions.Models.TaskEffects effects = await executor.ExecuteHandlerAsync(execRequest, completedStreamResponse, ct)
            .AsTask().WaitAsync(TimeSpan.FromSeconds(2), ct);
        Assert.Single(effects.Results);
        Assert.True(sandbox.PeakConcurrency == 1, $"Expected peak JS concurrency 1 after EOF, observed {sandbox.PeakConcurrency}.");
    }

    [Fact]
    public async Task RealRequestExecutor_And_DevTracingExecutor_Enforce_True_StreamingPermit_Lifecycle_For_JsGuard()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new(
        [
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Spider, "js-real-stream"),
                new PolicyRevision(1),
                MaxConcurrency: 1,
                MaxRequestsPerSecond: null,
                MaxBufferedBytes: null),
        ]);

        InMemorySessionManager sessions = new();
        CapturingObserver observer = new();
        FaultableStreamTransport transport = new();
        RequestExecutor realExecutor = new(
            governor,
            sessions,
            new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase) { ["http"] = transport },
            observer);
        SpiderDevHost.DevTracingRequestExecutor devExecutor = new(realExecutor);

        CountingFakeSandbox sandbox = new();
        SpiderVersionId versionId = new("pkg", "1.0.2", "sha256:real");
        SdkSpiderPackageExecutor pkgExecutor = new(
            devExecutor,
            versionId,
            new RealStreamingLifecycleRegistration(governor),
            assetClient: null,
            jsSandbox: sandbox,
            resourceGovernor: governor);

        ISessionHandle session = await sessions.GetOrCreateAsync(new TenantId("default"), "scope", "s-real", ct: ct);

        // Case 1: Faulting stream (open -> single/parallel JS rejected -> ReadAsync throws IOException -> JS STILL rejected until DisposeAsync -> post-DisposeAsync JS succeeds + observer records Failed/IOException)
        transport.FailSecondRead = true;
        SpiderExecutionRequest errRequest = new(
            new TenantId("default"),
            new SolutionId("default"),
            new SpiderId("js-real-stream"),
            versionId,
            new RunId(601),
            new GlobalTaskId(11),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            TargetName: "real.error_stream",
            InputUtf8Json: ReadOnlyMemory<byte>.Empty,
            DefaultSourceId: "src",
            DefaultAuthorizationScope: "scope",
            Session: session,
            CancellationToken: ct);

        SpiderExecutionResult errResult = await pkgExecutor.ExecuteOperationAsync(errRequest, ct)
            .AsTask().WaitAsync(TimeSpan.FromSeconds(3), ct);
        Assert.Single(errResult.Effects.Results);
        Assert.False(realExecutor.HasActiveStreamingHttpPermit(errRequest.TaskId, errRequest.AttemptEpoch));
        Assert.False(devExecutor.HasActiveStreamingHttpPermit(errRequest.TaskId, errRequest.AttemptEpoch));
        ResourceGovernorSnapshot afterErr = await governor.GetSnapshotAsync(ct);
        Assert.Equal(0, afterErr.TotalHttpInUse);
        Assert.Contains(observer.Outcomes, o => o.Outcome == ExecutionOutcomeKind.Failed && o.ErrorCategory == nameof(IOException));

        // Case 2: Clean EOF stream (open -> ReadAsync returns 0 -> permit & probe released BEFORE DisposeAsync -> JS succeeds immediately)
        transport.FailSecondRead = false;
        SpiderExecutionRequest eofRequest = errRequest with
        {
            TaskId = new GlobalTaskId(12),
            TargetName = "real.eof_stream",
        };
        SpiderExecutionResult eofResult = await pkgExecutor.ExecuteOperationAsync(eofRequest, ct)
            .AsTask().WaitAsync(TimeSpan.FromSeconds(3), ct);
        Assert.Single(eofResult.Effects.Results);
        Assert.False(realExecutor.HasActiveStreamingHttpPermit(eofRequest.TaskId, eofRequest.AttemptEpoch));
        Assert.False(devExecutor.HasActiveStreamingHttpPermit(eofRequest.TaskId, eofRequest.AttemptEpoch));
        ResourceGovernorSnapshot afterEof = await governor.GetSnapshotAsync(ct);
        Assert.Equal(0, afterEof.TotalHttpInUse);
        Assert.True(sandbox.PeakConcurrency == 1, $"Expected peak JS concurrency 1, observed {sandbox.PeakConcurrency}.");
    }

    private sealed class RealStreamingLifecycleRegistration(LocalResourceGovernor governor) : ISpiderPackageRegistration
    {
        public IReadOnlyList<SpiderDefinition> Spiders { get; } =
        [
            new SpiderDefinition(
                "js-real-stream",
                typeof(DummySpider),
                static () => new DummySpider(),
                [
                    new OperationDescriptor(
                        "real.error_stream",
                        "ErrorStreamAsync",
                        "none",
                        "none",
                        HasTypedInput: false,
                        HasTypedOutput: false,
                        IsOpenApi: false,
                        IsRetryable: false,
                        Description: null,
                        async (_, _, ctx, token) =>
                        {
                            RequestTarget target = new("src", new Uri("https://example.com/err"), "scope");
                            RequestSpec spec = new("GET", new Uri("https://example.com/err"), target, responseMode: ResponseMode.Stream);
                            await using (SpiderResponse resp = await ctx.Http.SendAsync(spec, token).ConfigureAwait(false))
                            {
                                // While open: single and parallel JS calls MUST fail closed immediately.
                                JsSandboxException openEx = await Assert.ThrowsAsync<JsSandboxException>(() =>
                                    ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { step = "open" }), token).AsTask());
                                Assert.Equal(JsSandboxErrorKind.Unsupported, openEx.ErrorKind);

                                Task<JsonElement> p1 = ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { n = 1 }), token).AsTask();
                                Task<JsonElement> p2 = ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { n = 2 }), token).AsTask();
                                JsSandboxException parEx = await Assert.ThrowsAsync<JsSandboxException>(() => Task.WhenAll(p1, p2));
                                Assert.Equal(JsSandboxErrorKind.Unsupported, parEx.ErrorKind);

                                Stream s = resp.OpenStream();
                                byte[] buf = new byte[16];
                                int first = await s.ReadAsync(buf, token).ConfigureAwait(false);
                                Assert.Equal(4, first);

                                await Assert.ThrowsAsync<IOException>(() => s.ReadAsync(buf, token).AsTask()).ConfigureAwait(false);

                                // After read IOException but BEFORE DisposeAsync: real HTTP permit & probe MUST still be held!
                                Assert.Equal(1, (await governor.GetSnapshotAsync(token).ConfigureAwait(false)).TotalHttpInUse);
                                JsSandboxException errEx = await Assert.ThrowsAsync<JsSandboxException>(() =>
                                    ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { step = "after-io-error" }), token).AsTask());
                                Assert.Equal(JsSandboxErrorKind.Unsupported, errEx.ErrorKind);
                            }

                            // After DisposeAsync releases real HTTP permit: JS acquires normal MaxConcurrency=1 permit and succeeds!
                            Assert.Equal(0, (await governor.GetSnapshotAsync(token).ConfigureAwait(false)).TotalHttpInUse);
                            JsonElement ok = await ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { step = "after-dispose" }), token).ConfigureAwait(false);
                            Assert.Equal("after-dispose", ok.GetProperty("step").GetString());
                            await ctx.EmitResultAsync(new { ok = true }, businessKey: "err-1", cancellationToken: token).ConfigureAwait(false);
                            return null;
                        }),
                    new OperationDescriptor(
                        "real.eof_stream",
                        "EofStreamAsync",
                        "none",
                        "none",
                        HasTypedInput: false,
                        HasTypedOutput: false,
                        IsOpenApi: false,
                        IsRetryable: false,
                        Description: null,
                        async (_, _, ctx, token) =>
                        {
                            RequestTarget target = new("src", new Uri("https://example.com/eof"), "scope");
                            RequestSpec spec = new("GET", new Uri("https://example.com/eof"), target, responseMode: ResponseMode.Stream);
                            await using (SpiderResponse resp = await ctx.Http.SendAsync(spec, token).ConfigureAwait(false))
                            {
                                Stream s = resp.OpenStream();
                                byte[] buf = new byte[16];
                                Assert.Equal(4, await s.ReadAsync(buf, token).ConfigureAwait(false));
                                Assert.Equal(0, await s.ReadAsync(buf, token).ConfigureAwait(false));

                                // Even BEFORE DisposeAsync exits, EOF has disposed the real HTTP permit and cleared _activeStreamingByAttempt!
                                Assert.Equal(0, (await governor.GetSnapshotAsync(token).ConfigureAwait(false)).TotalHttpInUse);
                                JsonElement ok = await ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { step = "after-eof" }), token).ConfigureAwait(false);
                                Assert.Equal("after-eof", ok.GetProperty("step").GetString());
                                await ctx.EmitResultAsync(new { ok = true }, businessKey: "eof-1", cancellationToken: token).ConfigureAwait(false);
                            }

                            return null;
                        }),
                ],
                Array.Empty<HandlerDescriptor>(),
                new Dictionary<string, string>()),
        ];
    }

    private sealed class CapturingObserver : IExecutionObserver
    {
        public List<ExecutionOutcome> Outcomes { get; } = [];
        public void OnStarted(in ExecutionInfo info) { }
        public void OnCompleted(in ExecutionOutcome outcome) => Outcomes.Add(outcome);
    }

    private sealed class FaultableStreamTransport : ITransport
    {
        public bool FailSecondRead { get; set; }

        public ValueTask<TransportResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default)
        {
            Stream body = new FaultableStream(FailSecondRead);
            TransportMetadata meta = new(
                200,
                request.Spec.RequestUri,
                new Dictionary<string, IReadOnlyList<string>>(),
                "application/octet-stream",
                null,
                "1.1",
                new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow));
            return ValueTask.FromResult(new TransportResponse(meta, ResponseBody.FromStream(body, knownLength: null)));
        }

        private sealed class FaultableStream(bool failSecondRead) : Stream
        {
            private int _reads;
            public override bool CanRead => true;
            public override bool CanSeek => false;
            public override bool CanWrite => false;
            public override long Length => throw new NotSupportedException();
            public override long Position { get => 0; set => throw new NotSupportedException(); }
            public override void Flush() { }
            public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
            public override void SetLength(long value) => throw new NotSupportedException();
            public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
            public override int Read(byte[] buffer, int offset, int count) => ReadAsync(buffer.AsMemory(offset, count)).AsTask().GetAwaiter().GetResult();

            public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
            {
                int call = Interlocked.Increment(ref _reads);
                if (call == 1)
                {
                    new byte[] { 1, 2, 3, 4 }.CopyTo(buffer.Span);
                    return ValueTask.FromResult(4);
                }

                if (failSecondRead)
                {
                    throw new IOException("Simulated mid-stream read failure.");
                }

                return ValueTask.FromResult(0);
            }
        }
    }

    private sealed class MixedStreamingRegistration : ISpiderPackageRegistration
    {
        public IReadOnlyList<SpiderDefinition> Spiders { get; } =
        [
            new SpiderDefinition(
                "js-mixed",
                typeof(DummySpider),
                static () => new DummySpider(),
                Array.Empty<OperationDescriptor>(),
                [
                    new HandlerDescriptor(
                        "mix.handle",
                        "HandleAsync",
                        null,
                        static async (_, _, ctx, token) =>
                        {
                            JsonElement evaluated = await ctx.Js.EvaluateJsonAsync(
                                "sign",
                                JsonSerializer.SerializeToElement(new { mixed = true }),
                                token).ConfigureAwait(false);
                            Assert.True(evaluated.GetProperty("mixed").GetBoolean());
                            await ctx.EmitResultAsync(new { ok = true }, businessKey: "mix-1", cancellationToken: token).ConfigureAwait(false);
                        }),
                    new HandlerDescriptor(
                        "mix.parallel",
                        "HandleParallelAsync",
                        null,
                        static async (_, _, ctx, token) =>
                        {
                            Task<JsonElement> t1 = ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { n = 1 }), token).AsTask();
                            Task<JsonElement> t2 = ctx.Js.EvaluateJsonAsync("sign", JsonSerializer.SerializeToElement(new { n = 2 }), token).AsTask();
                            await Task.WhenAll(t1, t2).ConfigureAwait(false);
                        }),
                ],
                new Dictionary<string, string>()),
        ];
    }

    private sealed class DummySpider : Spider
    {
    }

    private sealed class StreamingProbeRequestExecutor(bool hasActiveStreamingPermit) : IRequestExecutor, IAttemptStreamingHttpProbe
    {
        private int _active = hasActiveStreamingPermit ? 1 : 0;

        public void SetActiveStreamingPermit(bool active) => Volatile.Write(ref _active, active ? 1 : 0);

        public bool HasActiveStreamingHttpPermit(GlobalTaskId taskId, AttemptEpoch attemptEpoch) =>
            Volatile.Read(ref _active) != 0;

        public ValueTask<Maguire.Abstractions.Models.TransportResponse> ExecuteAsync(
            RequestExecutionContext context,
            Maguire.Abstractions.Models.RequestSpec request,
            CancellationToken ct = default) => throw new NotSupportedException();

        public ValueTask<Maguire.Abstractions.Models.TransportResponse> ExecuteAsync(
            RequestExecutionContext context,
            Maguire.Abstractions.Models.RequestTarget target,
            Action<IPostAdmissionRequestBuilder> configureAfterAdmission,
            CancellationToken ct = default) => throw new NotSupportedException();
    }

    private sealed class FakeSessionHandle : ISessionHandle
    {
        public string SessionId => "sess-1";
        public TenantId TenantId => new("default");
        public string AuthorizationScope => "scope";
        public bool IsInvalidated => false;
        public DateTimeOffset ExpiresAtUtc => DateTimeOffset.UtcNow.AddHours(1);
        public IReadOnlyDictionary<string, string> Headers => new Dictionary<string, string>();
        public IReadOnlyDictionary<string, string> Cookies => new Dictionary<string, string>();
        public ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default) => ValueTask.FromResult<string?>(null);
        public ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask SetHeaderAsync(string name, string value, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ApplySetCookieHeadersAsync(IEnumerable<string> setCookieHeaders, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask InvalidateAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public void SdkSpiderPackageExecutor_Preserves_Legacy_Public_Constructor_Signatures()
    {
        Type t = typeof(SdkSpiderPackageExecutor);
        Assert.NotNull(t.GetConstructor([
            typeof(Maguire.Abstractions.Ports.IRequestExecutor),
            typeof(SpiderVersionId),
            typeof(ISpiderPackageRegistration),
            typeof(ISpiderAssetClient),
        ]));
        Assert.NotNull(t.GetConstructor([
            typeof(Maguire.Abstractions.Ports.IRequestExecutor),
            typeof(ISpiderAssetClient),
            typeof(Func<long>),
        ]));
    }

    private sealed class DeferredExitFakeSandbox(Task exitSignal) : IJsSandbox
    {
        public IReadOnlyCollection<string> SupportedProfiles => [JsSandboxCapabilities.NodeV1];
        public void RegisterBundles(SpiderVersionId versionId, IReadOnlyList<JsBundleDescriptor> bundles) { }
        public ValueTask EvictVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask<JsRentResult> TryRentAsync(JsBundleKey key, CancellationToken ct = default) =>
            ValueTask.FromResult(new JsRentResult(JsRentStatus.Ready, new DeferredLease(exitSignal)));
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class DeferredLease(Task exitSignal) : IDeferredReleaseJsLease
        {
            private IResourcePermit? _permit;
            public void AttachResourcePermit(IResourcePermit permit) => _permit = permit;

            public ValueTask<JsExecutionResult> EvaluateAsync(Guid invocationId, JsonElement input, CancellationToken ct = default) =>
                ValueTask.FromResult(new JsExecutionResult(input.Clone(), 1_000, WorkerRecycled: true));

            public ValueTask DisposeAsync()
            {
                IResourcePermit? p = Interlocked.Exchange(ref _permit, null);
                _ = Task.Run(async () =>
                {
                    await exitSignal.ConfigureAwait(false);
                    if (p is not null)
                    {
                        await p.DisposeAsync().ConfigureAwait(false);
                    }
                });
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class CountingFakeSandbox : IJsSandbox
    {
        private int _active;
        private int _peak;

        public int PeakConcurrency => Volatile.Read(ref _peak);
        public IReadOnlyCollection<string> SupportedProfiles => [JsSandboxCapabilities.NodeV1];

        public void RegisterBundles(SpiderVersionId versionId, IReadOnlyList<JsBundleDescriptor> bundles)
        {
        }

        public ValueTask EvictVersionAsync(SpiderVersionId versionId, CancellationToken ct = default) =>
            ValueTask.CompletedTask;

        public ValueTask<JsRentResult> TryRentAsync(JsBundleKey key, CancellationToken ct = default)
        {
            int cur = Interlocked.Increment(ref _active);
            while (true)
            {
                int prev = Volatile.Read(ref _peak);
                if (cur <= prev || Interlocked.CompareExchange(ref _peak, cur, prev) == prev)
                {
                    break;
                }
            }

            return ValueTask.FromResult(new JsRentResult(JsRentStatus.Ready, new FakeLease(this)));
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class FakeLease(CountingFakeSandbox owner) : IJsExecutionLease
        {
            public async ValueTask<JsExecutionResult> EvaluateAsync(Guid invocationId, JsonElement input, CancellationToken ct = default)
            {
                await Task.Delay(40, ct).ConfigureAwait(false);
                return new JsExecutionResult(input.Clone(), 40_000, WorkerRecycled: false);
            }

            public ValueTask DisposeAsync()
            {
                Interlocked.Decrement(ref owner._active);
                return ValueTask.CompletedTask;
            }
        }
    }
}
