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

public sealed record ChainedFetchInput(string BaseUri, string Sku);
public sealed record DownloadGrantInput(string BaseUri, string Sku, string FileId, string DownloadGrant);
public sealed record CatalogDetailResult(string Sku, string Title, decimal Price, string FileId);
public sealed record DownloadedAssetSummary(string Sku, string FileId, string Sha256, long ByteLength);

/// <summary>
/// Real plain-C# chained Spider exercising 3 distinct signature algorithms with zero Middleware registration (D04).
/// </summary>
[Spider("d04-chained")]
public sealed class ChainedCatalogSpider : Spider
{
    private sealed record SessionDto(string SessionId, string ResourceId);
    private sealed record DetailDto(string Sku, string Title, decimal Price, string FileId, string DownloadGrant);

    [SpiderOperation("chained.fetch")]
    public async ValueTask FetchAndSpawnAsync(ChainedFetchInput input, SpiderContext ctx, CancellationToken ct)
    {
        Uri baseUri = new(input.BaseUri, UriKind.Absolute);

        // Step 1: GET /api/session signed post-admission with HMAC-SHA256 (V1)
        SessionDto session = await ctx.Http.SendJsonAsync<SessionDto>(
            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/session").AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                string signV1 = ComputeHmacHex("maguire-v1-secret", $"chained-client|{ts}");
                rb.WithMethod("GET")
                  .WithHeader("X-Client-Id", "chained-client")
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V1", signV1);
            },
            ct) ?? throw new InvalidOperationException("Missing session response.");

        // Step 2: POST /api/detail signed post-admission with SHA-256 (V2) + session cookie
        DetailDto detail = await ctx.Http.SendJsonAsync<DetailDto>(
            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/detail").AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            rb =>
            {
                byte[] bodyBytes = JsonSerializer.SerializeToUtf8Bytes(new { sku = input.Sku }, SpiderJsonDefaults.Options);
                string bodyHash = Convert.ToHexStringLower(SHA256.HashData(bodyBytes));
                string nonce = Guid.NewGuid().ToString("N");
                string signV2 = Convert.ToHexStringLower(
                    SHA256.HashData(Encoding.UTF8.GetBytes($"{session.SessionId}|{bodyHash}|{nonce}")));

                rb.WithMethod("POST")
                  .WithBody(RequestBodySpec.FromUtf8Json(bodyBytes))
                  .WithHeader("X-Nonce", nonce)
                  .WithHeader("X-Sign-V2", signV2);
            },
            ct) ?? throw new InvalidOperationException("Missing detail response.");

        // Emit BOTH business result to Pipeline AND durable child task for step 3!
        await ctx.EmitResultAsync(
            new CatalogDetailResult(detail.Sku, detail.Title, detail.Price, detail.FileId),
            businessKey: detail.Sku,
            cancellationToken: ct);

        await ctx.EmitOperationAsync(
            "chained.download",
            new DownloadGrantInput(input.BaseUri, detail.Sku, detail.FileId, detail.DownloadGrant),
            businessKey: detail.FileId,
            sourceId: "synthetic",
            cancellationToken: ct);
    }

    [SpiderOperation("chained.download")]
    public async ValueTask DownloadBinaryAsync(DownloadGrantInput input, SpiderContext ctx, CancellationToken ct)
    {
        Uri baseUri = new(input.BaseUri, UriKind.Absolute);

        // Step 3: POST /api/download signed post-admission with HMAC-SHA256 (V3) streaming binary payload
        await using SpiderResponse response = await ctx.Http.SendAsync(
            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/download").AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                string signV3 = ComputeHmacHex("maguire-v3-secret", $"{input.DownloadGrant}|{input.FileId}|{ts}");
                rb.WithMethod("POST")
                  .WithResponseMode(ResponseMode.Stream)
                  .WithHeader("X-File-Id", input.FileId)
                  .WithHeader("X-Download-Grant", input.DownloadGrant)
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V3", signV3);
            },
            ct);

        string expectedSha256 = response.Headers["X-Content-Sha256"][0];
        await using Stream stream = response.OpenStream();
        AssetId actualAsset = await ctx.Assets.ComputeSha256Async(stream, ct);
        if (!string.Equals(expectedSha256, actualAsset.Value, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Checksum mismatch: expected {expectedSha256}, got {actualAsset.Value}.");
        }

        await ctx.EmitResultAsync(
            new DownloadedAssetSummary(input.Sku, input.FileId, actualAsset.Value, response.ContentLength ?? -1),
            businessKey: input.FileId,
            cancellationToken: ct);
    }

    private static string ComputeHmacHex(string secret, string message) =>
        Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes(message)));
}

public sealed class D04ChainedSpiderIntegrationTests
{
    private static readonly SpiderVersionId TestVersion = new("Integration.Spiders", "1.0.0", "sha256:integration");

    private static ISpiderPackageRegistration GetCurrentAssemblyRegistration()
    {
        SpiderPackageRegistrationAttribute attr = typeof(ChainedCatalogSpider).Assembly
            .GetCustomAttributes<SpiderPackageRegistrationAttribute>()
            .First();
        return (ISpiderPackageRegistration)Activator.CreateInstance(attr.RegistrationType)!;
    }

    [Fact]
    public async Task ThreeStep_Chained_Spider_Executes_Via_ExecutionEngine_With_Zero_Middleware_D04()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { DownloadPayloadBytes = 256 * 1024 },
            ct);

        await using TestRuntimeStack stack = new([server.Authority]);
        SdkSpiderPackageExecutor packageExecutor = new(stack.Executor, TestVersion, GetCurrentAssemblyRegistration());
        ExecutionEngine engine = new(
            packageExecutor,
            stack.Executor,
            stack.Sessions,
            stack.Governor,
            stack.Pipeline,
            observer: new FaultIsolatedExecutionObserver([stack.Recorder]));

        RunId runId = new(101);
        byte[] seedInput = JsonSerializer.SerializeToUtf8Bytes(
            new ChainedFetchInput(server.BaseUri.AbsoluteUri, "SKU-D04"),
            SpiderJsonDefaults.Options);

        TaskSpec parentSpec = new(
            TaskKind.Operation,
            new SpiderId("d04-chained"),
            TestVersion,
            "chained.fetch",
            typeof(ChainedFetchInput).FullName!,
            seedInput,
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: "SKU-D04",
            new TenantId("t-d04"),
            new SolutionId("sol-d04"),
            "synthetic",
            "scope-d04",
            sessionAffinityKey: "sess-d04");

        AttemptOutcome parentOutcome = await engine.ExecuteTaskAsync(
            runId,
            new LeasedTask(new GlobalTaskId(1), new AttemptEpoch(1), parentSpec, DateTimeOffset.UtcNow.AddMinutes(5)),
            RunGeneration.Initial,
            ct);

        Assert.Equal(AttemptOutcomeKind.Succeeded, parentOutcome.Kind);
        Assert.Single(parentOutcome.Effects.Results);
        Assert.Single(parentOutcome.Effects.ChildTasks);

        // Execute the atomically derived child download task
        TaskSpec childSpec = parentOutcome.Effects.ChildTasks[0].Task;
        AttemptOutcome childOutcome = await engine.ExecuteTaskAsync(
            runId,
            new LeasedTask(new GlobalTaskId(2), new AttemptEpoch(1), childSpec, DateTimeOffset.UtcNow.AddMinutes(5)),
            RunGeneration.Initial,
            ct);

        Assert.Equal(AttemptOutcomeKind.Succeeded, childOutcome.Kind);
        Assert.Single(childOutcome.Effects.Results);
        DownloadedAssetSummary? summary = JsonSerializer.Deserialize<DownloadedAssetSummary>(
            childOutcome.Effects.Results[0].PayloadUtf8Json.Span,
            SpiderJsonDefaults.Options);
        Assert.NotNull(summary);
        Assert.Equal(256 * 1024, summary.ByteLength);
        Assert.Equal(64, summary.Sha256.Length);

        // Both results delivered through ResultPipeline to ResultSink
        Assert.Equal(2, stack.ResultSink.Results.Count);
        Assert.Equal(3, server.Stats.TotalPhysicalRequests);
        Assert.Equal(0, server.Stats.SignatureRejections);
    }

    [Fact]
    public async Task Queue_Delay_Exceeding_Signature_Ttl_Still_Succeeds_Because_PostAdmission_Signs_After_Wait_D04()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { SignatureWindow = TimeSpan.FromMilliseconds(500) },
            ct);

        ResourceScopeKey spiderScope = new(ResourceScopeKind.Spider, "queue-delay-spider");
        await using TestRuntimeStack stack = new(
            [server.Authority],
            initialPolicies:
            [
                new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
            ]);

        ExecutorBackedSpiderClient client1 = new(stack.Executor, TestRuntimeStack.CreateContext("t1", "queue-delay-spider", taskId: 1, ct: ct));
        ExecutorBackedSpiderClient client2 = new(stack.Executor, TestRuntimeStack.CreateContext("t1", "queue-delay-spider", taskId: 2, ct: ct));

        // Request 1 holds the single concurrency slot for ~810ms (> 500ms signature TTL)
        Task holdSlotTask = Task.Run(async () =>
        {
            await using SpiderResponse slowResp = await client1.SendAsync(
                RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/slow-stream?chunks=18&chunkSize=512&delayMs=45").AbsoluteUri),
                rb => rb.WithResponseMode(ResponseMode.Stream),
                ct);
            await using Stream s = slowResp.OpenStream();
            byte[] buf = new byte[1024];
            while (await s.ReadAsync(buf, ct) > 0)
            {
            }
        }, ct);

        // Ensure Request 1 entered the slot before queuing Request 2
        SpinWait.SpinUntil(() => server.Stats.CurrentInFlight == 1, TimeSpan.FromSeconds(2));

        // Request 2 queues longer than the 500ms signature TTL -> signs AFTER admission and succeeds!
        DateTimeOffset request2EnqueuedAt = DateTimeOffset.UtcNow;
        DateTimeOffset signedAt = DateTimeOffset.MinValue;
        await using (SpiderResponse signedResp = await client2.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/session").AbsoluteUri),
            rb =>
            {
                signedAt = DateTimeOffset.UtcNow;
                string ts = signedAt.ToUnixTimeMilliseconds().ToString();
                rb.WithHeader("X-Client-Id", "delayed-client")
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V1", TestRuntimeStack.ComputeHmacHex("maguire-v1-secret", $"delayed-client|{ts}"));
            },
            ct))
        {
            Assert.Equal(200, signedResp.StatusCode);
        }

        await holdSlotTask;
        Assert.Equal(0, server.Stats.SignatureRejections);
        Assert.True(signedAt > request2EnqueuedAt, "Expected configureAfterAdmission to run after queuing.");
        Assert.True(
            signedAt - request2EnqueuedAt > TimeSpan.FromMilliseconds(500),
            $"Expected signing timestamp after >500ms admission wait beyond TTL, actual={(signedAt - request2EnqueuedAt).TotalMilliseconds:F1}ms.");

        ExecutionOutcome signedOutcome = stack.Recorder.Completed
            .Last(o => o.Stage == ExecutionStage.PhysicalRequest && o.WaitDurationMs > 500);
        Assert.Equal(ResourceWaitReason.SpiderLimit, signedOutcome.WaitReason);
    }

    [Fact]
    public async Task SafeRetry_Regenerates_Fresh_Signature_While_NonIdempotent_Post_Never_AutoRetries_D04()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { SignatureWindow = TimeSpan.FromMilliseconds(900) },
            ct);

        await using TestRuntimeStack stack = new([server.Authority]);
        ExecutorBackedSpiderClient client = new(stack.Executor, TestRuntimeStack.CreateContext("t1", "retry-spider", ct: ct));

        // 1. SafeReplayable GET /api/flaky/retry-sign?failures=2&requireSign=true with 1100ms retry delay (> 900ms TTL)
        await using (SpiderResponse flakyResp = await client.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/flaky/retry-sign?failures=2&requireSign=true").AbsoluteUri),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                rb.WithMethod("GET")
                  .WithIdempotency(RequestIdempotency.SafeReplayable)
                  .WithRetryPolicy(new RetryPolicy(MaxAttempts: 3, InitialDelay: TimeSpan.FromMilliseconds(1100), MaxDelay: TimeSpan.FromMilliseconds(1200), BackoffMultiplier: 1.0))
                  .WithHeader("X-Client-Id", "retry-client")
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V1", TestRuntimeStack.ComputeHmacHex("maguire-v1-secret", $"retry-client|{ts}"));
            },
            ct))
        {
            Assert.Equal(200, flakyResp.StatusCode);
            Assert.Equal(3, server.Stats.RequestsByPath["/api/flaky/retry-sign"]);
            Assert.Equal(0, server.Stats.SignatureRejections);
        }

        // 2. Non-idempotent POST failure (default for POST) MUST NOT auto-retry!
        long requestsBeforePost = server.Stats.TotalPhysicalRequests;
        await using SpiderResponse postFail = await client.SendAsync(
            Request.Post(new Uri(server.BaseUri, "/api/detail").AbsoluteUri, body: RequestBodySpec.FromJsonString("{\"sku\":\"X\"}")),
            ct);

        Assert.Equal(401, postFail.StatusCode);
        Assert.Equal(requestsBeforePost + 1, server.Stats.TotalPhysicalRequests);
    }

    [Fact]
    public async Task Malicious_PostAdmission_Origin_Mutation_Throws_Unauthorized_And_Sends_Zero_Wire_Bytes_D04()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);

        ResourceScopeKey spiderScope = new(ResourceScopeKind.Spider, "malicious-spider");
        await using TestRuntimeStack stack = new(
            [server.Authority],
            initialPolicies:
            [
                new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 1, null, null),
            ]);

        ExecutorBackedSpiderClient client = new(stack.Executor, TestRuntimeStack.CreateContext("t1", "malicious-spider", ct: ct));

        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
        {
            await client.SendAsync(
                RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/session").AbsoluteUri),
                rb => rb.WithUri("http://127.0.0.1:59999/steal-credentials"),
                ct);
        });

        Assert.Equal(0, server.Stats.TotalPhysicalRequests);
        Assert.Contains(stack.Recorder.Completed, o => o.Outcome == ExecutionOutcomeKind.Rejected);

        ResourcePolicySnapshot snapshot = (await stack.Governor.GetPolicySnapshotAsync(spiderScope, ct))!;
        Assert.Equal(0, snapshot.CurrentInFlight);
    }
}
