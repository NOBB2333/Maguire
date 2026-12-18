using System.Diagnostics;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Frontier;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Observability;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Integration.Persistence;

public sealed record Wp02SeedInput(string BaseUri, string Sku);
public sealed record Wp02DetailInput(string BaseUri, string Sku, string SessionId);
public sealed record Wp02DownloadInput(string BaseUri, string Sku, string FileId, string DownloadGrant);
public sealed record Wp02OfflineInput(string Sku, string SourceLabel);
public sealed record Wp02OfflineResult(string Sku, string SourceLabel, string Status);

/// <summary>
/// Imperative 3-stage Spider (A session -&gt; B detail+result+spawn C -&gt; C download) plus offline D (0 HTTP requests).
/// </summary>
[Spider("wp02-imperative")]
public sealed class Wp02ImperativeSpider : Spider
{
    private sealed record SessionDto(string SessionId, string ResourceId);
    private sealed record DetailDto(string Sku, string Title, decimal Price, string FileId, string DownloadGrant);

    [SpiderOperation("wp02.imp.session")]
    public async ValueTask FetchSessionAsync(Wp02SeedInput input, SpiderContext ctx, CancellationToken ct)
    {
        Uri baseUri = new(input.BaseUri, UriKind.Absolute);
        SessionDto session = await ctx.Http.SendJsonAsync<SessionDto>(
            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/session").AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                rb.WithMethod("GET")
                  .WithHeader("X-Client-Id", "wp02-imp")
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V1", ComputeHmacHex("maguire-v1-secret", $"wp02-imp|{ts}"));
            },
            ct) ?? throw new InvalidOperationException("Missing session DTO.");

        await ctx.EmitOperationAsync(
            "wp02.imp.detail",
            new Wp02DetailInput(input.BaseUri, input.Sku, session.SessionId),
            businessKey: input.Sku,
            sourceId: "synthetic",
            cancellationToken: ct);
    }

    [SpiderOperation("wp02.imp.detail")]
    public async ValueTask FetchDetailAsync(Wp02DetailInput input, SpiderContext ctx, CancellationToken ct)
    {
        Uri baseUri = new(input.BaseUri, UriKind.Absolute);
        DetailDto detail = await ctx.Http.SendJsonAsync<DetailDto>(
            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/detail").AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            rb =>
            {
                byte[] bodyBytes = JsonSerializer.SerializeToUtf8Bytes(new { sku = input.Sku }, SpiderJsonDefaults.Options);
                string bodyHash = Convert.ToHexStringLower(SHA256.HashData(bodyBytes));
                string nonce = Guid.NewGuid().ToString("N");
                string signV2 = Convert.ToHexStringLower(
                    SHA256.HashData(Encoding.UTF8.GetBytes($"{input.SessionId}|{bodyHash}|{nonce}")));

                rb.WithMethod("POST")
                  .WithBody(RequestBodySpec.FromUtf8Json(bodyBytes))
                  .WithHeader("X-Nonce", nonce)
                  .WithHeader("X-Sign-V2", signV2);
            },
            ct) ?? throw new InvalidOperationException("Missing detail DTO.");

        await ctx.EmitResultAsync(
            new CatalogDetailResult(detail.Sku, detail.Title, detail.Price, detail.FileId),
            businessKey: detail.Sku,
            idempotencyKey: $"detail:{detail.Sku}",
            cancellationToken: ct);

        await ctx.EmitOperationAsync(
            "wp02.imp.download",
            new Wp02DownloadInput(input.BaseUri, detail.Sku, detail.FileId, detail.DownloadGrant),
            businessKey: detail.FileId,
            sourceId: "synthetic",
            cancellationToken: ct);
    }

    [SpiderOperation("wp02.imp.download")]
    public async ValueTask DownloadAssetAsync(Wp02DownloadInput input, SpiderContext ctx, CancellationToken ct)
    {
        Uri baseUri = new(input.BaseUri, UriKind.Absolute);
        await using SpiderResponse response = await ctx.Http.SendAsync(
            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/download").AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                rb.WithMethod("POST")
                  .WithResponseMode(ResponseMode.Stream)
                  .WithHeader("X-File-Id", input.FileId)
                  .WithHeader("X-Download-Grant", input.DownloadGrant)
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V3", ComputeHmacHex("maguire-v3-secret", $"{input.DownloadGrant}|{input.FileId}|{ts}"));
            },
            ct);

        string expectedSha = response.Headers["X-Content-Sha256"][0];
        await using Stream stream = response.OpenStream();
        AssetId actualAsset = await ctx.Assets.ComputeSha256Async(stream, ct);
        if (!string.Equals(expectedSha, actualAsset.Value, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Checksum mismatch for {input.FileId}.");
        }

        await ctx.EmitResultAsync(
            new DownloadedAssetSummary(input.Sku, input.FileId, actualAsset.Value, response.ContentLength ?? -1),
            businessKey: input.FileId,
            idempotencyKey: $"download:{input.FileId}",
            cancellationToken: ct);
    }

    [SpiderOperation("wp02.offline")]
    public async ValueTask EmitOfflineFixtureAsync(Wp02OfflineInput input, SpiderContext ctx, CancellationToken ct)
    {
        await ctx.EmitResultAsync(
            new Wp02OfflineResult(input.Sku, input.SourceLabel, "offline-ok"),
            businessKey: input.Sku,
            idempotencyKey: $"offline:{input.Sku}",
            cancellationToken: ct);
    }

    private static string ComputeHmacHex(string secret, string message) =>
        Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), Encoding.UTF8.GetBytes(message)));
}

/// <summary>
/// Declarative 3-stage Spider (<c>[SpiderHandler]</c> + <c>EmitRequestAsync</c>) matching <see cref="Wp02ImperativeSpider"/>
/// golden outputs identically (D03, R02).
/// </summary>
[Spider("wp02-declarative")]
public sealed class Wp02DeclarativeSpider : Spider
{
    private sealed record SessionDto(string SessionId, string ResourceId);
    private sealed record DetailDto(string Sku, string Title, decimal Price, string FileId, string DownloadGrant);

    [SpiderHandler("wp02.decl.session")]
    public async ValueTask HandleSessionAsync(SpiderResponse response, SpiderContext ctx, CancellationToken ct)
    {
        SessionDto session = await response.ReadJsonAsync<SessionDto>(ct)
            ?? throw new InvalidOperationException("Missing session payload.");

        // Read target SKU encoded in query param of session request URI
        string sku = ExtractQueryParam(response.FinalUri, "sku")
            ?? throw new InvalidOperationException("Missing sku query param.");

        Uri detailUri = new(response.FinalUri, $"/api/detail?sku={Uri.EscapeDataString(sku)}");
        byte[] bodyBytes = JsonSerializer.SerializeToUtf8Bytes(new { sku }, SpiderJsonDefaults.Options);
        string bodyHash = Convert.ToHexStringLower(SHA256.HashData(bodyBytes));
        string nonce = Guid.NewGuid().ToString("N");
        string signV2 = Convert.ToHexStringLower(
            SHA256.HashData(Encoding.UTF8.GetBytes($"{session.SessionId}|{bodyHash}|{nonce}")));

        RequestSpec detailSpec = new(
            "POST",
            detailUri,
            RequestTarget.ForSource("synthetic", detailUri.AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
            {
                ["X-Nonce"] = [nonce],
                ["X-Sign-V2"] = [signV2],
            },
            body: RequestBodySpec.FromUtf8Json(bodyBytes),
            handlerId: "wp02.decl.detail",
            sessionAffinityKey: ctx.Session.Id);

        await ctx.EmitRequestAsync(detailSpec, businessKey: sku, cancellationToken: ct);
    }

    [SpiderHandler("wp02.decl.detail")]
    public async ValueTask HandleDetailAsync(SpiderResponse response, SpiderContext ctx, CancellationToken ct)
    {
        DetailDto detail = await response.ReadJsonAsync<DetailDto>(ct)
            ?? throw new InvalidOperationException("Missing detail payload.");

        await ctx.EmitResultAsync(
            new CatalogDetailResult(detail.Sku, detail.Title, detail.Price, detail.FileId),
            businessKey: detail.Sku,
            idempotencyKey: $"detail:{detail.Sku}",
            cancellationToken: ct);

        Uri downloadUri = new(response.FinalUri, $"/api/download?sku={Uri.EscapeDataString(detail.Sku)}");
        string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
        string signV3 = Convert.ToHexStringLower(HMACSHA256.HashData(
            Encoding.UTF8.GetBytes("maguire-v3-secret"),
            Encoding.UTF8.GetBytes($"{detail.DownloadGrant}|{detail.FileId}|{ts}")));

        RequestSpec downloadSpec = new(
            "POST",
            downloadUri,
            RequestTarget.ForSource("synthetic", downloadUri.AbsoluteUri, ctx.Session.Id, ctx.DefaultAuthorizationScope),
            headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
            {
                ["X-File-Id"] = [detail.FileId],
                ["X-Download-Grant"] = [detail.DownloadGrant],
                ["X-Timestamp-Ms"] = [ts],
                ["X-Sign-V3"] = [signV3],
            },
            responseMode: ResponseMode.Stream,
            handlerId: "wp02.decl.download",
            sessionAffinityKey: ctx.Session.Id);

        await ctx.EmitRequestAsync(downloadSpec, businessKey: detail.FileId, cancellationToken: ct);
    }

    [SpiderHandler("wp02.decl.download")]
    public async ValueTask HandleDownloadAsync(SpiderResponse response, SpiderContext ctx, CancellationToken ct)
    {
        string sku = ExtractQueryParam(response.FinalUri, "sku")
            ?? throw new InvalidOperationException("Missing sku query param.");
        string fileId = $"file-{sku}";
        string expectedSha = response.Headers["X-Content-Sha256"][0];

        await using Stream stream = response.OpenStream();
        AssetId actualAsset = await ctx.Assets.ComputeSha256Async(stream, ct);
        if (!string.Equals(expectedSha, actualAsset.Value, StringComparison.Ordinal))
        {
            throw new InvalidOperationException($"Checksum mismatch for {fileId}.");
        }

        await ctx.EmitResultAsync(
            new DownloadedAssetSummary(sku, fileId, actualAsset.Value, response.ContentLength ?? -1),
            businessKey: fileId,
            idempotencyKey: $"download:{fileId}",
            cancellationToken: ct);
    }

    [SpiderOperation("wp02.offline")]
    public async ValueTask EmitOfflineFixtureAsync(Wp02OfflineInput input, SpiderContext ctx, CancellationToken ct)
    {
        await ctx.EmitResultAsync(
            new Wp02OfflineResult(input.Sku, input.SourceLabel, "offline-ok"),
            businessKey: input.Sku,
            idempotencyKey: $"offline:{input.Sku}",
            cancellationToken: ct);
    }

    private static string? ExtractQueryParam(Uri uri, string name)
    {
        string query = uri.Query.TrimStart('?');
        foreach (string part in query.Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            int idx = part.IndexOf('=', StringComparison.Ordinal);
            if (idx > 0 && string.Equals(part[..idx], name, StringComparison.Ordinal))
            {
                return Uri.UnescapeDataString(part[(idx + 1)..]);
            }
        }

        return null;
    }
}

public sealed class FrontierPersistenceIntegrationTests
{
    private static readonly SpiderVersionId TestVersion = new("Integration.Wp02", "1.0.0", "sha256:wp02");

    private static ISpiderPackageRegistration GetCurrentRegistration()
    {
        SpiderPackageRegistrationAttribute attr = typeof(Wp02ImperativeSpider).Assembly
            .GetCustomAttributes<SpiderPackageRegistrationAttribute>()
            .First();
        return (ISpiderPackageRegistration)Activator.CreateInstance(attr.RegistrationType)!;
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task HundredSeed_MultiLevel_Dynamic_Discovery_Imperative_And_Declarative_Produce_Identical_Golden_Results_D03(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions
            {
                DownloadPayloadBytes = 8 * 1024,
                // Tolerate parallel GC/build contention (e.g. D06/D07) for pre-signed declarative seeds;
                // 401 signature expiry is independently covered in D02DownloaderIntegrationTests.
                SignatureWindow = TimeSpan.FromMinutes(2),
            },
            ct);

        // 1. Run IMPERATIVE mode with 100 seeds (A -> B -> C) + 10 offline fixture tasks (D)
        IReadOnlyList<CommittedResultRecord> impResults = await ExecuteHundredSeedRunAsync(
            backend,
            server,
            declarativeMode: false,
            ct);

        // 2. Run DECLARATIVE mode with 100 seeds (A -> B -> C) + 10 offline fixture tasks (D)
        IReadOnlyList<CommittedResultRecord> declResults = await ExecuteHundredSeedRunAsync(
            backend,
            server,
            declarativeMode: true,
            ct);

        // Verify 100 CatalogDetailResult + 100 DownloadedAssetSummary + 10 OfflineFixtureResult = 210 golden records
        Assert.Equal(210, impResults.Count);
        Assert.Equal(210, declResults.Count);

        var impGolden = impResults
            .Select(r => (r.BusinessKey, r.SchemaId, Payload: Encoding.UTF8.GetString(r.PayloadUtf8Json.Span)))
            .OrderBy(static x => x.SchemaId, StringComparer.Ordinal)
            .ThenBy(static x => x.BusinessKey, StringComparer.Ordinal)
            .ToArray();

        var declGolden = declResults
            .Select(r => (r.BusinessKey, r.SchemaId, Payload: Encoding.UTF8.GetString(r.PayloadUtf8Json.Span)))
            .OrderBy(static x => x.SchemaId, StringComparer.Ordinal)
            .ThenBy(static x => x.BusinessKey, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(impGolden, declGolden);
    }

    private static async ValueTask<IReadOnlyList<CommittedResultRecord>> ExecuteHundredSeedRunAsync(
        StoreBackend backend,
        SyntheticWorkloadServer server,
        bool declarativeMode,
        CancellationToken ct)
    {
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);
        await using TestRuntimeStack stack = new([server.Authority]);

        SdkSpiderPackageExecutor packageExecutor = new(stack.Executor, TestVersion, GetCurrentRegistration());
        ExecutionEngine engine = new(
            packageExecutor,
            stack.Executor,
            stack.Sessions,
            stack.Governor,
            stack.Pipeline,
            observer: new FaultIsolatedExecutionObserver([stack.Recorder]));

        SpiderId spiderId = new(declarativeMode ? "wp02-declarative" : "wp02-imperative");
        TenantId tenantId = new("t-wp02");
        SolutionId solutionId = new("sol-wp02");

        // Create Run with IsInputSealed = false!
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion, IsInputSealed: false, InitialState: RunState.Running),
            ct);

        // Step A (session) + Step B (detail) probe for SKU-000 BEFORE Step C runs, proving B results are queryable before C executes!
        TaskSubmissionItem seed0 = CreateSeedItem(run.RunId, spiderId, tenantId, solutionId, server, "SKU-000", declarativeMode);
        await fixture.FrontierStore.SubmitAsync(run.RunId, [seed0], ct);

        WorkerIdentity probeWorker = new(new WorkerId("probe-worker"), 1);
        IReadOnlyList<LeasedTask> claimedA = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), probeWorker, 1),
            TimeSpan.FromSeconds(30),
            ct);
        LeasedTask taskA = Assert.Single(claimedA);
        AttemptOutcome outA = await engine.ExecuteAttemptAsync(run.RunId, taskA, ct);
        Assert.Equal(AttemptOutcomeKind.Succeeded, outA.Kind);
        await fixture.FrontierStore.CommitBatchAsync([new CommitBatchItem(taskA.TaskId, taskA.AttemptEpoch, run.Generation, outA)], ct);

        IReadOnlyList<LeasedTask> claimedB = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), probeWorker, 1),
            TimeSpan.FromSeconds(30),
            ct);
        LeasedTask taskB = Assert.Single(claimedB);
        AttemptOutcome outB = await engine.ExecuteAttemptAsync(run.RunId, taskB, ct);
        Assert.Equal(AttemptOutcomeKind.Succeeded, outB.Kind);
        await fixture.FrontierStore.CommitBatchAsync([new CommitBatchItem(taskB.TaskId, taskB.AttemptEpoch, run.Generation, outB)], ct);

        // B's CatalogDetailResult MUST already be queryable while C is still Ready and unexecuted!
        IReadOnlyList<CommittedResultRecord> earlyResults = await fixture.RunStore.QueryResultsAsync(run.RunId, "SKU-000", ct);
        Assert.Single(earlyResults);
        RunProgressSnapshot? midProgress = await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct);
        Assert.NotNull(midProgress);
        Assert.Equal(1, midProgress.Ready); // C is waiting

        // Submit remaining 99 seeds (SKU-001..SKU-099) + 10 offline tasks (D)
        List<TaskSubmissionItem> remaining = [];
        for (int i = 1; i < 100; i++)
        {
            remaining.Add(CreateSeedItem(run.RunId, spiderId, tenantId, solutionId, server, $"SKU-{i:D3}", declarativeMode));
        }

        for (int i = 0; i < 10; i++)
        {
            string sku = $"OFFLINE-{i:D2}";
            byte[] offInput = JsonSerializer.SerializeToUtf8Bytes(new Wp02OfflineInput(sku, "fixture-local"), SpiderJsonDefaults.Options);
            TaskSpec offSpec = new(
                TaskKind.Operation,
                spiderId,
                TestVersion,
                "wp02.offline",
                typeof(Wp02OfflineInput).FullName!,
                offInput,
                null,
                null,
                sku,
                tenantId,
                solutionId,
                "offline",
                "scope-offline");
            remaining.Add(new TaskSubmissionItem(offSpec, DedupKeyFactory.CreateForTask(run.RunId, offSpec)));
        }

        await fixture.FrontierStore.SubmitAsync(run.RunId, remaining, ct);

        WorkerExecutionLoop loop = new(
            fixture.FrontierStore,
            fixture.RunStore,
            engine,
            new WorkerIdentity(new WorkerId("wp02-worker"), 1),
            new WorkerExecutionLoopOptions
            {
                WorkerConcurrency = 8,
                ClaimBatchSize = 16,
                LeaseDuration = TimeSpan.FromSeconds(30),
                LeaseRenewInterval = TimeSpan.FromSeconds(10),
                IdlePollInterval = TimeSpan.FromMilliseconds(15),
            });

        // Start loop while IsInputSealed == false; wait until all 310 dynamic tasks drain, verify Run does NOT auto-finalize!
        using CancellationTokenSource loopStopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<RunRecord> loopTask = loop.RunUntilCompletedAsync(run.RunId, loopStopCts.Token).AsTask();

        Stopwatch sw = Stopwatch.StartNew();
        bool drained = false;
        RunProgressSnapshot? lastProgress = null;
        while (sw.Elapsed < TimeSpan.FromSeconds(90))
        {
            lastProgress = await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct);
            if (lastProgress is { Succeeded: 310, Ready: 0, Leased: 0, Running: 0 } &&
                server.Stats.CurrentInFlight == 0)
            {
                drained = true;
                break;
            }

            await Task.Delay(25, ct);
        }

        Assert.True(
            drained,
            $"D03 failed to drain all 310 tasks within {sw.Elapsed.TotalSeconds:F1}s " +
            $"(Backend={backend}, Declarative={declarativeMode}, " +
            $"LastProgress={lastProgress?.ToString() ?? "<null>"}, ServerInFlight={server.Stats.CurrentInFlight}).");

        // Wait briefly to assert unsealed Run remains Running and does NOT auto-finalize!
        await Task.Delay(120, ct);
        RunRecord unsealedCheck = (await fixture.RunStore.GetRunAsync(run.RunId, ct))!;
        Assert.Equal(RunState.Running, unsealedCheck.State);
        Assert.False(unsealedCheck.IsInputSealed);
        Assert.False(loopTask.IsCompleted);

        // Verify offline task D triggers 0 HTTP requests!
        long requestsBeforeExtraOffline = server.Stats.TotalPhysicalRequests;
        byte[] extraOffInput = JsonSerializer.SerializeToUtf8Bytes(new Wp02OfflineInput("OFFLINE-EXTRA", "fixture-local"), SpiderJsonDefaults.Options);
        TaskSpec extraOffSpec = new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "wp02.offline",
            typeof(Wp02OfflineInput).FullName!,
            extraOffInput,
            null,
            null,
            "OFFLINE-EXTRA",
            tenantId,
            solutionId,
            "offline",
            "scope-offline");
        IReadOnlyList<TaskSubmissionReceipt> offReceipt = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(extraOffSpec, DedupKeyFactory.CreateForTask(run.RunId, extraOffSpec))],
            ct);
        Stopwatch extraSw = Stopwatch.StartNew();
        bool extraSucceeded = false;
        TaskQueryRecord? lastExtraQr = null;
        while (extraSw.Elapsed < TimeSpan.FromSeconds(60))
        {
            lastExtraQr = await fixture.FrontierStore.QueryTaskAsync(offReceipt[0].TaskId, ct);
            if (lastExtraQr?.State == TaskState.Succeeded)
            {
                extraSucceeded = true;
                break;
            }

            await Task.Delay(10, ct);
        }

        Assert.True(
            extraSucceeded,
            $"D03 OFFLINE-EXTRA task {offReceipt[0].TaskId} did not reach Succeeded within {extraSw.Elapsed.TotalSeconds:F1}s " +
            $"(Backend={backend}, Declarative={declarativeMode}, LastState={lastExtraQr?.State.ToString() ?? "<null>"}).");

        Assert.Equal(requestsBeforeExtraOffline, server.Stats.TotalPhysicalRequests);

        // Now seal input -> WorkerExecutionLoop must finalize Run to RunState.Succeeded!
        await fixture.RunStore.SealInputAsync(run.RunId, ct);
        RunRecord completedRun = await loopTask.WaitAsync(TimeSpan.FromSeconds(30), ct);
        Assert.Equal(RunState.Succeeded, completedRun.State);
        Assert.True(completedRun.IsInputSealed);

        RunProgressSnapshot finalProgress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(311, finalProgress.Succeeded);
        Assert.Equal(0, finalProgress.Dead);
        Assert.Equal(0, finalProgress.Ready);

        // Exclude OFFLINE-EXTRA so golden comparison covers exact 210 records (100 detail + 100 download + 10 offline)
        IReadOnlyList<CommittedResultRecord> allResults = await fixture.RunStore.QueryResultsAsync(run.RunId, null, ct);
        return allResults.Where(r => r.BusinessKey != "OFFLINE-EXTRA").ToArray();
    }

    private static TaskSubmissionItem CreateSeedItem(
        RunId runId,
        SpiderId spiderId,
        TenantId tenantId,
        SolutionId solutionId,
        SyntheticWorkloadServer server,
        string sku,
        bool declarativeMode)
    {
        string sessionAffinity = $"sess-{sku}";
        if (!declarativeMode)
        {
            byte[] seedInput = JsonSerializer.SerializeToUtf8Bytes(new Wp02SeedInput(server.BaseUri.AbsoluteUri, sku), SpiderJsonDefaults.Options);
            TaskSpec spec = new(
                TaskKind.Operation,
                spiderId,
                TestVersion,
                "wp02.imp.session",
                typeof(Wp02SeedInput).FullName!,
                seedInput,
                null,
                null,
                sku,
                tenantId,
                solutionId,
                "synthetic",
                "scope-wp02",
                sessionAffinity);
            return new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(runId, spec));
        }
        else
        {
            Uri sessionUri = new(server.BaseUri, $"/api/session?sku={Uri.EscapeDataString(sku)}");
            string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
            string signV1 = TestRuntimeStack.ComputeHmacHex("maguire-v1-secret", $"wp02-decl|{ts}");

            RequestSpec req = new(
                "GET",
                sessionUri,
                RequestTarget.ForSource("synthetic", sessionUri.AbsoluteUri, sessionAffinity, "scope-wp02"),
                headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                {
                    ["X-Client-Id"] = ["wp02-decl"],
                    ["X-Timestamp-Ms"] = [ts],
                    ["X-Sign-V1"] = [signV1],
                },
                handlerId: "wp02.decl.session",
                sessionAffinityKey: sessionAffinity);

            TaskSpec spec = new(
                TaskKind.Handler,
                spiderId,
                TestVersion,
                "wp02.decl.session",
                typeof(RequestSpec).FullName!,
                ReadOnlyMemory<byte>.Empty,
                null,
                req,
                sku,
                tenantId,
                solutionId,
                "synthetic",
                "scope-wp02",
                sessionAffinity);
            return new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(runId, spec));
        }
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task Concurrent_Deduplication_And_128Bit_Collision_Chain_R10(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-r10");
        SolutionId solutionId = new("sol-r10");
        SpiderId spiderId = new("wp02-imperative");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        // 24 concurrent writers submitting 10 overlapping keys each
        List<TaskSubmissionItem> templateBatch = [];
        for (int i = 0; i < 10; i++)
        {
            string sku = $"DUP-{i:D2}";
            byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new Wp02OfflineInput(sku, "s"), SpiderJsonDefaults.Options);
            TaskSpec spec = new(
                TaskKind.Operation,
                spiderId,
                TestVersion,
                "wp02.offline",
                typeof(Wp02OfflineInput).FullName!,
                payload,
                null,
                null,
                sku,
                tenantId,
                solutionId,
                "offline",
                "scope-r10");
            templateBatch.Add(new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec)));
        }

        Task<IReadOnlyList<TaskSubmissionReceipt>>[] writers = Enumerable.Range(0, 24)
            .Select(_ => Task.Run(async () => await fixture.FrontierStore.SubmitAsync(run.RunId, templateBatch, ct), ct))
            .ToArray();

        IReadOnlyList<TaskSubmissionReceipt>[] allReceipts = await Task.WhenAll(writers);

        for (int k = 0; k < 10; k++)
        {
            TaskSubmissionReceipt[] forKey = allReceipts.Select(r => r[k]).ToArray();
            Assert.Equal(1, forKey.Count(static r => r.AcceptedAsNew));
            Assert.Equal(23, forKey.Count(static r => !r.AcceptedAsNew));
            Assert.Single(forKey.Select(static r => r.TaskId).Distinct());
        }

        // Synthetic 128-bit collision with distinct canonical bytes MUST create 2 distinct tasks!
        DedupScope scope = new(tenantId, DedupScopeKind.Run, run.RunId.Value.ToString(), "offline", "scope-r10", "wp02.offline");
        UInt128 sameFp = new(0x1122334455667788UL, 0x99AABBCCDDEEFF00UL);
        DedupKey colA = new(scope, Encoding.UTF8.GetBytes("collision-canonical-A"), sameFp);
        DedupKey colB = new(scope, Encoding.UTF8.GetBytes("collision-canonical-B"), sameFp);

        TaskSpec specA = new(TaskKind.Operation, spiderId, TestVersion, "wp02.offline", "s", Encoding.UTF8.GetBytes("{\"a\":1}"), null, null, "CA", tenantId, solutionId, "offline", "scope-r10");
        TaskSpec specB = new(TaskKind.Operation, spiderId, TestVersion, "wp02.offline", "s", Encoding.UTF8.GetBytes("{\"b\":2}"), null, null, "CB", tenantId, solutionId, "offline", "scope-r10");

        IReadOnlyList<TaskSubmissionReceipt> colReceipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(specA, colA), new TaskSubmissionItem(specB, colB)],
            ct);

        Assert.True(colReceipts[0].AcceptedAsNew);
        Assert.True(colReceipts[1].AcceptedAsNew);
        Assert.NotEqual(colReceipts[0].TaskId, colReceipts[1].TaskId);

        // Large batch (>= 64) exercising PostgreSQL NpgsqlBinaryImporter COPY staging + merge
        List<TaskSubmissionItem> bulkBatch = [];
        for (int i = 0; i < 100; i++)
        {
            string sku = $"BULK-{i:D3}";
            byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new Wp02OfflineInput(sku, "bulk"), SpiderJsonDefaults.Options);
            TaskSpec spec = new(TaskKind.Operation, spiderId, TestVersion, "wp02.offline", typeof(Wp02OfflineInput).FullName!, payload, null, null, sku, tenantId, solutionId, "offline", "scope-r10");
            bulkBatch.Add(new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec)));
        }

        IReadOnlyList<TaskSubmissionReceipt> bulkReceipts = await fixture.FrontierStore.SubmitAsync(run.RunId, bulkBatch, ct);
        Assert.Equal(100, bulkReceipts.Count(static r => r.AcceptedAsNew));

        RunProgressSnapshot progress = (await fixture.FrontierStore.GetRunProgressAsync(run.RunId, ct))!;
        Assert.Equal(112, progress.Admitted);
        Assert.Equal(230, progress.Duplicate);
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task Pause_Drain_Allows_InFlight_Commit_While_HardPause_And_Stale_Generation_Are_Rejected_R05(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        TenantId tenantId = new("t-r05");
        SolutionId solutionId = new("sol-r05");
        SpiderId spiderId = new("wp02-imperative");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenantId, solutionId, spiderId, TestVersion),
            ct);

        TaskSpec MakeSpec(string key) => new(
            TaskKind.Operation,
            spiderId,
            TestVersion,
            "wp02.offline",
            typeof(Wp02OfflineInput).FullName!,
            JsonSerializer.SerializeToUtf8Bytes(new Wp02OfflineInput(key, "r05"), SpiderJsonDefaults.Options),
            null,
            null,
            key,
            tenantId,
            solutionId,
            "offline",
            "scope-r05");

        TaskSpec t1 = MakeSpec("R05-1");
        TaskSpec t2 = MakeSpec("R05-2");
        await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [
                new TaskSubmissionItem(t1, DedupKeyFactory.CreateForTask(run.RunId, t1)),
                new TaskSubmissionItem(t2, DedupKeyFactory.CreateForTask(run.RunId, t2)),
            ],
            ct);

        WorkerIdentity w1 = new(new WorkerId("worker-1"), 1);
        IReadOnlyList<LeasedTask> claimed1 = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), w1, 1),
            TimeSpan.FromSeconds(30),
            ct);
        LeasedTask lease1 = Assert.Single(claimed1);

        // RequestPauseAsync(Drain) latency < 200ms
        Stopwatch pauseSw = Stopwatch.StartNew();
        PauseBarrierResult drainReq = await fixture.RunStore.RequestPauseAsync(run.RunId, PauseMode.Drain, ct: ct);
        pauseSw.Stop();

        Assert.True(pauseSw.ElapsedMilliseconds < 200, $"RequestPauseAsync took {pauseSw.ElapsedMilliseconds}ms >= 200ms.");
        Assert.Equal(RunState.Pausing, drainReq.State);
        Assert.False(drainReq.IsBarrierCompleted);

        // ClaimAsync returns 0 immediately while Pausing
        IReadOnlyList<LeasedTask> pausedClaim = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), w1, 10),
            TimeSpan.FromSeconds(30),
            ct);
        Assert.Empty(pausedClaim);

        // In-flight lease under Drain succeeds and commits child task into Ready state!
        TaskSpec childSpec = MakeSpec("R05-CHILD-1");
        AttemptOutcome drainOutcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                [new ResultEffect("schema", Encoding.UTF8.GetBytes("{\"ok\":1}"), "R05-1", "res-1")],
                [new ChildTaskEffect(childSpec, DedupKeyFactory.CreateForTask(run.RunId, childSpec))],
                [],
                [],
                [],
                []));

        IReadOnlyList<CommitItemResult> drainCommits = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(lease1.TaskId, lease1.AttemptEpoch, run.Generation, drainOutcome)],
            ct);
        Assert.True(Assert.Single(drainCommits).Committed);

        PauseBarrierResult barrierDone = await fixture.RunStore.CompletePauseIfDrainedAsync(run.RunId, ct);
        Assert.Equal(RunState.Paused, barrierDone.State);
        Assert.True(barrierDone.IsBarrierCompleted);

        // Resume increments RunGeneration (1 -> 2)
        RunRecord resumed = await fixture.RunStore.ResumeRunAsync(run.RunId, ct: ct);
        Assert.Equal(RunState.Running, resumed.State);
        Assert.Equal(new RunGeneration(2), resumed.Generation);

        // Now test HardPause: claim T2 under generation 2, request HardPause, verify commit rejected!
        IReadOnlyList<LeasedTask> claimed2 = await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), w1, 1),
            TimeSpan.FromSeconds(30),
            ct);
        LeasedTask lease2 = Assert.Single(claimed2);

        PauseBarrierResult hardPauseReq = await fixture.RunStore.RequestPauseAsync(run.RunId, PauseMode.HardPause, ct: ct);
        Assert.Equal(RunState.Pausing, hardPauseReq.State);
        Assert.Equal(PauseMode.HardPause, hardPauseReq.Mode);

        AttemptOutcome hardOutcome = new(
            AttemptOutcomeKind.Succeeded,
            new TaskEffects(
                [new ResultEffect("schema", Encoding.UTF8.GetBytes("{\"shouldReject\":true}"), "R05-2", "res-2")],
                [],
                [],
                [],
                [],
                []));

        IReadOnlyList<CommitItemResult> hardCommits = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(lease2.TaskId, lease2.AttemptEpoch, resumed.Generation, hardOutcome)],
            ct);
        Assert.False(Assert.Single(hardCommits).Committed);

        // Complete HardPause -> Paused, Resume -> Generation 3, stale Gen 2 commit STILL rejected!
        PauseBarrierResult hardDone = await fixture.RunStore.CompletePauseIfDrainedAsync(run.RunId, ct);
        Assert.True(hardDone.IsBarrierCompleted);
        RunRecord gen3 = await fixture.RunStore.ResumeRunAsync(run.RunId, ct: ct);
        Assert.Equal(new RunGeneration(3), gen3.Generation);

        IReadOnlyList<CommitItemResult> staleGenCommits = await fixture.FrontierStore.CommitBatchAsync(
            [new CommitBatchItem(lease2.TaskId, lease2.AttemptEpoch, resumed.Generation, hardOutcome)],
            ct);
        Assert.False(Assert.Single(staleGenCommits).Committed);

        // Only 1 result (from Drain task 1) exists; rejected task 2 result was never written
        IReadOnlyList<CommittedResultRecord> persistedResults = await fixture.RunStore.QueryResultsAsync(run.RunId, null, ct);
        Assert.Single(persistedResults);
        Assert.Equal("R05-1", persistedResults[0].BusinessKey);
    }
}
