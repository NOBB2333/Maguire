using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Integration;

public sealed class D02DownloaderIntegrationTests
{
    private sealed record SessionResponseDto(string SessionId, string ResourceId);
    private sealed record DetailResponseDto(string Sku, string Title, decimal Price, string FileId, string DownloadGrant);
    private sealed record RedirectEchoDto(Dictionary<string, string> ReceivedHeaders);

    [Fact]
    public async Task GetJson_PostJson_And_StreamingBinaryDownload_Verify_Checksum_And_Exact_Metering_D02()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { DownloadPayloadBytes = 256 * 1024 },
            ct);

        await using TestRuntimeStack stack = new([server.Authority]);
        ISessionHandle session = await stack.Sessions.GetOrCreateAsync(new TenantId("t1"), "scope-1", "sess-1", ct: ct);
        RequestExecutionContext execCtx = TestRuntimeStack.CreateContext("t1", "d02-spider", session: session, ct: ct);
        ISpiderClient client = new ExecutorBackedSpiderClient(stack.Executor, execCtx);

        // 1. GET /api/session with X-Sign-V1
        await using SpiderResponse sessionResp = await client.SendAsync(
            RequestTarget.ForSource("synthetic", new Uri(server.BaseUri, "/api/session").AbsoluteUri, "sess-1", "scope-1"),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                rb.WithMethod("GET")
                  .WithHeader("X-Client-Id", "client-a")
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V1", TestRuntimeStack.ComputeHmacHex("maguire-v1-secret", $"client-a|{ts}"));
            },
            ct);

        ReadOnlyMemory<byte> sessionRawBytes = await sessionResp.ReadBytesAsync(cancellationToken: ct);
        string sessionRaw = Encoding.UTF8.GetString(sessionRawBytes.Span);
        Assert.True(
            sessionResp.StatusCode == 200,
            $"Session bootstrap failed: status={sessionResp.StatusCode}, sigRejections={server.Stats.SignatureRejections}, body={sessionRaw}");
        Assert.Equal(0, server.Stats.SignatureRejections);

        SessionResponseDto? sessionDto = JsonSerializer.Deserialize<SessionResponseDto>(sessionRawBytes.Span, SpiderJsonDefaults.Options);
        Assert.NotNull(sessionDto);
        Assert.False(string.IsNullOrWhiteSpace(sessionDto.SessionId), $"SessionId was empty. body={sessionRaw}");
        Assert.Equal(sessionDto.SessionId, await session.GetCookieAsync("maguire_sid", ct));

        // 2. POST /api/detail with Cookie (applied from isolated session) + X-Sign-V2
        await using SpiderResponse detailResp = await client.SendAsync(
            RequestTarget.ForSource("synthetic", new Uri(server.BaseUri, "/api/detail").AbsoluteUri, "sess-1", "scope-1"),
            rb =>
            {
                byte[] bodyBytes = JsonSerializer.SerializeToUtf8Bytes(new { sku = "SKU-D02" }, SpiderJsonDefaults.Options);
                string bodyHash = TestRuntimeStack.ComputeSha256Hex(bodyBytes);
                string nonce = "nonce-1";
                string signV2 = TestRuntimeStack.ComputeSha256Hex(
                    Encoding.UTF8.GetBytes($"{sessionDto.SessionId}|{bodyHash}|{nonce}"));

                rb.WithMethod("POST")
                  .WithBody(RequestBodySpec.FromUtf8Json(bodyBytes))
                  .WithHeader("X-Nonce", nonce)
                  .WithHeader("X-Sign-V2", signV2);
            },
            ct);

        ReadOnlyMemory<byte> detailRawBytes = await detailResp.ReadBytesAsync(cancellationToken: ct);
        string detailRaw = Encoding.UTF8.GetString(detailRawBytes.Span);
        Assert.True(
            detailResp.StatusCode == 200,
            $"POST /api/detail failed: status={detailResp.StatusCode}, sigRejections={server.Stats.SignatureRejections}, body={detailRaw}");
        Assert.Equal(0, server.Stats.SignatureRejections);

        DetailResponseDto? detailDto = JsonSerializer.Deserialize<DetailResponseDto>(detailRawBytes.Span, SpiderJsonDefaults.Options);
        Assert.NotNull(detailDto);
        Assert.Equal("SKU-D02", detailDto.Sku);

        // 3. POST /api/download streaming 256 KiB binary and verifying exact SHA-256 checksum
        await using SpiderResponse downloadResp = await client.SendAsync(
            RequestTarget.ForSource("synthetic", new Uri(server.BaseUri, "/api/download").AbsoluteUri, "sess-1", "scope-1"),
            rb =>
            {
                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                string signV3 = TestRuntimeStack.ComputeHmacHex(
                    "maguire-v3-secret",
                    $"{detailDto.DownloadGrant}|{detailDto.FileId}|{ts}");

                rb.WithMethod("POST")
                  .WithResponseMode(ResponseMode.Stream)
                  .WithHeader("X-File-Id", detailDto.FileId)
                  .WithHeader("X-Download-Grant", detailDto.DownloadGrant)
                  .WithHeader("X-Timestamp-Ms", ts)
                  .WithHeader("X-Sign-V3", signV3);
            },
            ct);

        Assert.Equal(200, downloadResp.StatusCode);
        Assert.Equal(Abstractions.Ownership.ResponseBodyKind.Streaming, downloadResp.Body.Kind);
        string expectedSha256 = downloadResp.Headers["X-Content-Sha256"][0];

        await using Stream stream = downloadResp.OpenStream();
        byte[] actualHashBytes = await SHA256.HashDataAsync(stream, ct);
        string actualSha256 = Convert.ToHexStringLower(actualHashBytes);
        Assert.Equal(expectedSha256, actualSha256);
        Assert.Equal(256 * 1024, downloadResp.ContentLength);

        // Dispose response before asserting completed PhysicalRequest count
        await downloadResp.DisposeAsync();

        Assert.Equal(3, server.Stats.TotalPhysicalRequests);
        Assert.Equal(3, stack.Recorder.PhysicalRequestStartedCount);
        Assert.Equal(3, stack.Recorder.PhysicalRequestCompletedCount);
        Assert.Equal(0, server.Stats.SignatureRejections);
    }

    [Fact]
    public async Task Cookie_Isolation_Prevents_CrossTenant_Cookie_Sharing_On_Same_Host_D02()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        // Use an explicit generous signature window so cold parallel test scheduling jitter
        // cannot produce a spurious 300ms clock-skew 401 on a Cookie-jar isolation test.
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { SignatureWindow = TimeSpan.FromSeconds(5) },
            ct);
        await using TestRuntimeStack stack = new([server.Authority]);

        ISessionHandle sessionA = await stack.Sessions.GetOrCreateAsync(new TenantId("tenant-A"), "scope", "shared-session-name", ct: ct);
        ISessionHandle sessionB = await stack.Sessions.GetOrCreateAsync(new TenantId("tenant-B"), "scope", "shared-session-name", ct: ct);

        ISpiderClient clientA = new ExecutorBackedSpiderClient(stack.Executor, TestRuntimeStack.CreateContext("tenant-A", session: sessionA, ct: ct));
        ISpiderClient clientB = new ExecutorBackedSpiderClient(stack.Executor, TestRuntimeStack.CreateContext("tenant-B", session: sessionB, ct: ct));

        Task<SpiderResponse> tA = clientA.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/session").AbsoluteUri, "shared-session-name", "scope"),
            rb => SignV1(rb, "client-A"), ct).AsTask();

        Task<SpiderResponse> tB = clientB.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/session").AbsoluteUri, "shared-session-name", "scope"),
            rb => SignV1(rb, "client-B"), ct).AsTask();

        SpiderResponse[] sessionResponses = await Task.WhenAll(tA, tB);
        await using SpiderResponse respA = sessionResponses[0];
        await using SpiderResponse respB = sessionResponses[1];

        ReadOnlyMemory<byte> rawBytesA = await respA.ReadBytesAsync(cancellationToken: ct);
        ReadOnlyMemory<byte> rawBytesB = await respB.ReadBytesAsync(cancellationToken: ct);
        string rawA = Encoding.UTF8.GetString(rawBytesA.Span);
        string rawB = Encoding.UTF8.GetString(rawBytesB.Span);

        Assert.True(
            respA.StatusCode == 200,
            $"Session bootstrap failed for tenant-A: status={respA.StatusCode}, sigRejections={server.Stats.SignatureRejections}, body={rawA}");
        Assert.True(
            respB.StatusCode == 200,
            $"Session bootstrap failed for tenant-B: status={respB.StatusCode}, sigRejections={server.Stats.SignatureRejections}, body={rawB}");
        Assert.Equal(0, server.Stats.SignatureRejections);

        SessionResponseDto? dtoA = JsonSerializer.Deserialize<SessionResponseDto>(rawBytesA.Span, SpiderJsonDefaults.Options);
        SessionResponseDto? dtoB = JsonSerializer.Deserialize<SessionResponseDto>(rawBytesB.Span, SpiderJsonDefaults.Options);
        Assert.NotNull(dtoA);
        Assert.NotNull(dtoB);
        Assert.False(string.IsNullOrWhiteSpace(dtoA.SessionId), $"Session bootstrap failed for tenant-A: empty SessionId, body={rawA}");
        Assert.False(string.IsNullOrWhiteSpace(dtoB.SessionId), $"Session bootstrap failed for tenant-B: empty SessionId, body={rawB}");
        string sidA = dtoA.SessionId;
        string sidB = dtoB.SessionId;
        Assert.NotEqual(sidA, sidB);

        // Tenant B sends /api/detail -> must ONLY carry Tenant B's cookie, NEVER Tenant A's cookie!
        await using SpiderResponse detailRespB = await clientB.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/detail").AbsoluteUri, "shared-session-name", "scope"),
            rb =>
            {
                byte[] body = "{\"sku\":\"B1\"}"u8.ToArray();
                string sign = TestRuntimeStack.ComputeSha256Hex(
                    Encoding.UTF8.GetBytes($"{sidB}|{TestRuntimeStack.ComputeSha256Hex(body)}|nB"));
                rb.WithMethod("POST").WithBody(RequestBodySpec.FromUtf8Json(body))
                  .WithHeader("X-Nonce", "nB").WithHeader("X-Sign-V2", sign);
            },
            ct);

        ReadOnlyMemory<byte> detailRawBytesB = await detailRespB.ReadBytesAsync(cancellationToken: ct);
        string detailRawB = Encoding.UTF8.GetString(detailRawBytesB.Span);
        Assert.True(
            detailRespB.StatusCode == 200,
            $"Tenant-B /api/detail failed: status={detailRespB.StatusCode}, sigRejections={server.Stats.SignatureRejections}, body={detailRawB}");
        DetailResponseDto? detailB = JsonSerializer.Deserialize<DetailResponseDto>(detailRawBytesB.Span, SpiderJsonDefaults.Options);
        Assert.NotNull(detailB);

        // Verify Tenant B's /api/detail physical request never contained Tenant A's cookie
        CapturedRequestRecord detailReq = server.Stats.CapturedRequests.Last(r => r.Path == "/api/detail");
        string cookieHeader = detailReq.Headers["Cookie"][0];
        Assert.Contains(sidB, cookieHeader, StringComparison.Ordinal);
        Assert.DoesNotContain(sidA, cookieHeader, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Stale_V1_Signature_Beyond_SignatureWindow_Is_Rejected_With_401_D02()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
            new WorkloadServerOptions { SignatureWindow = TimeSpan.FromMilliseconds(300) },
            ct);
        await using TestRuntimeStack stack = new([server.Authority]);

        ISessionHandle session = await stack.Sessions.GetOrCreateAsync(new TenantId("tenant-stale"), "scope", "stale-sess", ct: ct);
        ISpiderClient client = new ExecutorBackedSpiderClient(stack.Executor, TestRuntimeStack.CreateContext("tenant-stale", session: session, ct: ct));

        await using SpiderResponse resp = await client.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/session").AbsoluteUri, "stale-sess", "scope"),
            rb =>
            {
                string staleTs = DateTimeOffset.UtcNow.AddSeconds(-5).ToUnixTimeMilliseconds().ToString();
                rb.WithMethod("GET")
                  .WithHeader("X-Client-Id", "client-stale")
                  .WithHeader("X-Timestamp-Ms", staleTs)
                  .WithHeader("X-Sign-V1", TestRuntimeStack.ComputeHmacHex("maguire-v1-secret", $"client-stale|{staleTs}"));
            },
            ct);

        ReadOnlyMemory<byte> bodyBytes = await resp.ReadBytesAsync(cancellationToken: ct);
        string body = Encoding.UTF8.GetString(bodyBytes.Span);
        Assert.Equal(401, resp.StatusCode);
        Assert.Equal(1, server.Stats.SignatureRejections);
        Assert.Contains("invalid_or_expired_v1_signature", body, StringComparison.Ordinal);
    }

    [Fact]
    public async Task MidStream_Cancellation_Releases_Concurrency_Permit_And_ByteBudget_Back_To_Zero_D02()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(ct: ct);

        ResourceScopeKey spiderScope = new(ResourceScopeKind.Spider, "stream-spider");
        await using TestRuntimeStack stack = new(
            [server.Authority],
            initialPolicies:
            [
                new ResourceQuotaPolicy(spiderScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: 64 * 1024),
            ]);

        ExecutorBackedSpiderClient client = new(stack.Executor, TestRuntimeStack.CreateContext("t1", "stream-spider", ct: ct));

        using CancellationTokenSource midStreamCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await using (SpiderResponse resp = await client.SendAsync(
            RequestTarget.ForSource("s", new Uri(server.BaseUri, "/api/slow-stream?chunks=40&chunkSize=1024&delayMs=25").AbsoluteUri),
            rb => rb.WithResponseMode(ResponseMode.Stream),
            midStreamCts.Token))
        {
            // While stream is open, concurrency permit MUST be held (CurrentInFlight == 1)
            ResourcePolicySnapshot duringStream = (await stack.Governor.GetPolicySnapshotAsync(spiderScope, ct))!;
            Assert.Equal(1, duringStream.CurrentInFlight);

            Stream stream = resp.OpenStream();
            byte[] buf = new byte[1024];
            int firstRead = await stream.ReadAsync(buf, midStreamCts.Token);
            Assert.True(firstRead > 0);

            await midStreamCts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                while (await stream.ReadAsync(buf, midStreamCts.Token) > 0)
                {
                }
            });
        }

        // After cancellation + disposal, concurrency & byte credits MUST both return to 0
        ResourcePolicySnapshot afterCancel = (await stack.Governor.GetPolicySnapshotAsync(spiderScope, ct))!;
        Assert.Equal(0, afterCancel.CurrentInFlight);
        Assert.Equal(0, afterCancel.CurrentBufferedBytes);

        // Subsequent request succeeds immediately (no leaked concurrency slot)
        await using SpiderResponse okResp = await client.SendAsync(
            Request.Get(new Uri(server.BaseUri, "/healthz").AbsoluteUri),
            ct);
        Assert.Equal(200, okResp.StatusCode);
    }

    [Fact]
    public async Task Redirects_Are_Metered_Per_Hop_And_CrossOrigin_Strips_Sensitive_Headers_D02()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer serverA = await SyntheticWorkloadServer.StartAsync(ct: ct);
        await using SyntheticWorkloadServer serverB = await SyntheticWorkloadServer.StartAsync(ct: ct);

        await using TestRuntimeStack stack = new([serverA.Authority, serverB.Authority]);
        ISpiderClient client = new ExecutorBackedSpiderClient(stack.Executor, TestRuntimeStack.CreateContext("t1", "redirect-spider", ct: ct));

        Uri targetOnB = new(serverB.BaseUri, "/api/redirect/target");
        Uri crossOriginStart = new(serverA.BaseUri, $"/api/redirect/cross-origin?to={Uri.EscapeDataString(targetOnB.AbsoluteUri)}");

        RedirectEchoDto? crossEcho = await client.SendJsonAsync<RedirectEchoDto>(
            RequestTarget.ForSource("s", crossOriginStart.AbsoluteUri),
            rb => rb
                .WithHeader("Authorization", "Bearer top-secret")
                .WithHeader("Cookie", "maguire_sid=secret")
                .WithHeader("X-Sign-V1", "deadbeef")
                .WithHeader("X-Auth-Token", "secret-token")
                .WithHeader("X-Api-Key", "secret-key")
                .WithHeader("X-Safe-Trace", "keep-me"),
            ct);

        Assert.NotNull(crossEcho);
        Assert.False(crossEcho.ReceivedHeaders.ContainsKey("Authorization"));
        Assert.False(crossEcho.ReceivedHeaders.ContainsKey("Cookie"));
        Assert.False(crossEcho.ReceivedHeaders.ContainsKey("X-Sign-V1"));
        Assert.False(crossEcho.ReceivedHeaders.ContainsKey("X-Auth-Token"));
        Assert.False(crossEcho.ReceivedHeaders.ContainsKey("X-Api-Key"));
        Assert.Equal("keep-me", crossEcho.ReceivedHeaders["X-Safe-Trace"]);

        // Two physical hops (serverA + serverB) -> observer PhysicalRequest count == 2 == sum of servers' physical requests
        long totalServerRequests = serverA.Stats.TotalPhysicalRequests + serverB.Stats.TotalPhysicalRequests;
        Assert.Equal(2, totalServerRequests);
        Assert.Equal(totalServerRequests, stack.Recorder.PhysicalRequestStartedCount);
        Assert.Equal(totalServerRequests, stack.Recorder.PhysicalRequestCompletedCount);
    }

    private static void SignV1(RequestBuilder rb, string clientId)
    {
        string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
        rb.WithMethod("GET")
          .WithHeader("X-Client-Id", clientId)
          .WithHeader("X-Timestamp-Ms", ts)
          .WithHeader("X-Sign-V1", TestRuntimeStack.ComputeHmacHex("maguire-v1-secret", $"{clientId}|{ts}"));
    }
}
