using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Hosting.Api;
using Maguire.Hosting.Security;
using Maguire.Hosting.Server;
using Maguire.Parsing;
using Maguire.Runtime.Governance;
using Maguire.Sdk;
using Maguire.Storage.Local;
using Maguire.Transport.Playwright;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Playwright;
using Xunit;

namespace Maguire.Tests.Unit;

public sealed class SecurityAndStabilityRegressionTests
{
    private static readonly SpiderVersionId SampleVersion = new("reg.pkg", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000001");

    // -------------------------------------------------------------------------
    // 1. CanActAsWorker fail-closed when non-admin lacks BoundWorkerId
    // -------------------------------------------------------------------------

    [Fact]
    public void CanActAsWorker_FailsClosed_WhenNonAdminHasNoBoundWorkerId()
    {
        HashSet<string> clusterScopes = new(StringComparer.OrdinalIgnoreCase) { "cluster:write" };

        CallerPrincipal unboundNonAdmin = new(new TenantId("tenant-a"), IsOperatorAdmin: false, clusterScopes, BoundWorkerId: null);
        Assert.False(unboundNonAdmin.CanActAsWorker("worker-1"));
        Assert.False(unboundNonAdmin.CanActAsWorker("worker-2"));

        CallerPrincipal whitespaceBound = new(new TenantId("tenant-a"), IsOperatorAdmin: false, clusterScopes, BoundWorkerId: "   ");
        Assert.False(whitespaceBound.CanActAsWorker("worker-1"));

        CallerPrincipal boundNonAdmin = new(new TenantId("tenant-a"), IsOperatorAdmin: false, clusterScopes, BoundWorkerId: "worker-a");
        Assert.True(boundNonAdmin.CanActAsWorker("worker-a"));
        Assert.True(boundNonAdmin.CanActAsWorker(" worker-a "));
        Assert.False(boundNonAdmin.CanActAsWorker("worker-b"));
        Assert.False(boundNonAdmin.CanActAsWorker(""));

        CallerPrincipal admin = new(new TenantId("tenant-admin"), IsOperatorAdmin: true, clusterScopes, BoundWorkerId: null);
        Assert.True(admin.CanActAsWorker("worker-1"));
        Assert.True(admin.CanActAsWorker("worker-2"));
        Assert.False(admin.CanActAsWorker("   "));

        MaguireApiSecurityOptions sec = new();
        sec.AddApiKey("unbound-tok", "tenant-a", isOperatorAdmin: false, "cluster:write");
        sec.AddApiKey("bound-tok", "tenant-a", isOperatorAdmin: false, "cluster:write", "worker:worker-a");

        Assert.True(sec.TryAuthenticate("unbound-tok", out CallerPrincipal? unboundPrincipal));
        Assert.NotNull(unboundPrincipal);
        Assert.Null(unboundPrincipal!.BoundWorkerId);
        Assert.False(unboundPrincipal.CanActAsWorker("worker-a"));

        Assert.True(sec.TryAuthenticate("bound-tok", out CallerPrincipal? boundPrincipal));
        Assert.NotNull(boundPrincipal);
        Assert.Equal("worker-a", boundPrincipal!.BoundWorkerId);
        Assert.True(boundPrincipal.CanActAsWorker("worker-a"));
        Assert.False(boundPrincipal.CanActAsWorker("worker-b"));
    }

    // -------------------------------------------------------------------------
    // 4. RequirePersistentMasterKey fails fast with InMemoryTenantSecretStore
    // -------------------------------------------------------------------------

    [Fact]
    public void RequirePersistentMasterKey_FailsFast_WithInMemoryTenantSecretStore_InDiStartup()
    {
        string validMasterKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

        // 1. Default InMemoryTenantSecretStore + valid key + RequirePersistentMasterKey=true -> MUST fail fast!
        WebApplicationBuilder failingBuilder = WebApplication.CreateBuilder();
        failingBuilder.Services.AddMaguireOpenControlApi(
            new MaguireApiSecurityOptions(),
            new MaguireServerOptions
            {
                RequirePersistentMasterKey = true,
                SecretMasterKeyBase64 = validMasterKey,
            });
        using WebApplication failingApp = failingBuilder.Build();
        Assert.Throws<InvalidOperationException>(() => failingApp.MapMaguireOpenControlEndpoints());

        // 2. Durable ITenantSecretStore + valid key + RequirePersistentMasterKey=true -> succeeds!
        WebApplicationBuilder okBuilder = WebApplication.CreateBuilder();
        okBuilder.Services.AddSingleton<ITenantSecretStore>(new DurableTestSecretStore());
        okBuilder.Services.AddMaguireOpenControlApi(
            new MaguireApiSecurityOptions(),
            new MaguireServerOptions
            {
                RequirePersistentMasterKey = true,
                SecretMasterKeyBase64 = validMasterKey,
            });
        using WebApplication okApp = okBuilder.Build();
        okApp.MapMaguireOpenControlEndpoints();
        Assert.NotNull(okApp.Services.GetRequiredService<ITenantSecretVault>());
    }

    // -------------------------------------------------------------------------
    // 5. Playwright Chromium crash recovery & safe session disposal
    // -------------------------------------------------------------------------

    [Fact]
    public async Task ChromiumPlaywrightBrowserProvider_RelaunchesAfterCrash_And_SessionDisposeAlwaysDisposesContext()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        int launchCount = 0;
        FakeBrowserController? browser1Ctrl = null;
        FakeBrowserController? browser2Ctrl = null;

        await using ChromiumPlaywrightBrowserProvider provider = new(
            new PlaywrightTransportOptions(),
            async token =>
            {
                await Task.Delay(15, token);
                int n = Interlocked.Increment(ref launchCount);
                FakeBrowserController ctrl = new(throwOnDispose: n == 1);
                if (n == 1)
                {
                    browser1Ctrl = ctrl;
                }
                else
                {
                    browser2Ctrl = ctrl;
                }

                return ctrl.Proxy;
            });

        // 1. First two sessions reuse connected browser #1.
        await using (IPlaywrightBrowserSession s1 = await provider.CreateIsolatedSessionAsync("iso-1", ct))
        await using (IPlaywrightBrowserSession s2 = await provider.CreateIsolatedSessionAsync("iso-2", ct))
        {
            Assert.Equal("iso-1", s1.IsolationKey);
            Assert.Equal("iso-2", s2.IsolationKey);
        }

        Assert.Equal(1, Volatile.Read(ref launchCount));
        Assert.NotNull(browser1Ctrl);

        // 2. Simulate Chromium crash (IsConnected=false; DisposeAsync throws!) -> concurrent callers relaunch ONCE!
        browser1Ctrl!.IsConnected = false;

        Task<IPlaywrightBrowserSession>[] concurrentSessions = Enumerable.Range(0, 4)
            .Select(i => provider.CreateIsolatedSessionAsync($"iso-recovered-{i}", ct).AsTask())
            .ToArray();
        IPlaywrightBrowserSession[] recovered = await Task.WhenAll(concurrentSessions);
        foreach (IPlaywrightBrowserSession session in recovered)
        {
            await session.DisposeAsync();
        }

        Assert.Equal(2, Volatile.Read(ref launchCount));
        Assert.True(browser1Ctrl.DisposeAttempted);
        Assert.NotNull(browser2Ctrl);
        Assert.True(browser2Ctrl!.NewContextCount >= 4);

        // 3. ChromiumPlaywrightSession.DisposeAsync MUST still call context.DisposeAsync() when context.CloseAsync() throws!
        FakeContextController throwingCloseContext = new(throwOnClose: true);
        IPlaywrightBrowserSession crashedSession = ChromiumPlaywrightBrowserProvider.CreateSessionForTest("iso-crash", throwingCloseContext.Proxy);
        await Assert.ThrowsAsync<InvalidOperationException>(() => crashedSession.DisposeAsync().AsTask());
        Assert.True(throwingCloseContext.CloseCalled);
        Assert.True(throwingCloseContext.DisposeCalled);
    }

    // -------------------------------------------------------------------------
    // 6. PlaywrightEgressProxy: block http:// CONNECT, no duplicate Content-Length, bounded connections
    // -------------------------------------------------------------------------

    [Fact]
    public async Task PlaywrightEgressProxy_BlocksHttpConnectTunnel_AvoidsDuplicateContentLength_AndBoundsConnections()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        string[]? observedContentLengths = null;
        string? observedPostBody = null;
        TaskCompletionSource releaseSlowRequest = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int slowStarted = 0;

        await using WebApplication upstream = await StartLoopbackHttpAppAsync(async ctx =>
        {
            if (ctx.Request.Path == "/echo-post")
            {
                observedContentLengths = ctx.Request.Headers.ContentLength.HasValue
                    ? ctx.Request.Headers["Content-Length"].Select(static v => v ?? string.Empty).ToArray()
                    : [];
                using StreamReader sr = new(ctx.Request.Body, Encoding.UTF8);
                observedPostBody = await sr.ReadToEndAsync(ctx.RequestAborted);
                ctx.Response.StatusCode = 200;
                await ctx.Response.WriteAsync("posted-ok", ctx.RequestAborted);
                return;
            }

            if (ctx.Request.Path == "/slow")
            {
                Interlocked.Increment(ref slowStarted);
                await releaseSlowRequest.Task.WaitAsync(ctx.RequestAborted);
                ctx.Response.StatusCode = 200;
                await ctx.Response.WriteAsync("slow-ok", ctx.RequestAborted);
                return;
            }

            ctx.Response.StatusCode = 200;
            await ctx.Response.WriteAsync("ok", ctx.RequestAborted);
        });
        Uri upstreamUri = GetServerUri(upstream);

        using TcpListener rawSink = new(IPAddress.Loopback, 0);
        rawSink.Start();
        int sinkPort = ((IPEndPoint)rawSink.LocalEndpoint).Port;

        using LocalResourceGovernor governor = new();
        await using PlaywrightEgressProxy proxy = new(governor, dnsResolver: null, maxConcurrentConnections: 2);

        // 1. Policy restricted to http:// origin MUST block raw TCP CONNECT tunnel!
        HashSet<string> allowedLoopback = new(StringComparer.OrdinalIgnoreCase)
        {
            $"127.0.0.1:{upstreamUri.Port}",
            $"127.0.0.1:{sinkPort}",
        };

        PlaywrightProxySessionPolicy httpOnlyPolicy = new(
            new RequestTarget("pw-http", new Uri($"http://127.0.0.1:{upstreamUri.Port}"), "scope-a", transportId: "playwright"),
            new WorkerIdentity(new WorkerId("pw-w1"), 1),
            new TenantId("t-pw"),
            new SolutionId("s-pw"),
            new SpiderId("sp-pw"),
            new RunId(1),
            allowedLoopback,
            EnforceSsrfProtection: true,
            AllowedOrigins: [$"http://127.0.0.1:{upstreamUri.Port}"]);

        using PlaywrightProxySessionLease httpLease = proxy.RegisterSession(httpOnlyPolicy);
        string httpAuth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{httpLease.Username}:{httpLease.Password}"));

        string blockedConnect = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"CONNECT 127.0.0.1:{upstreamUri.Port} HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {httpAuth}\r\n\r\n",
            ct);
        Assert.StartsWith("HTTP/1.1 403", blockedConnect, StringComparison.Ordinal);

        // 2. Policy explicitly authorizing https:// origin allows CONNECT!
        PlaywrightProxySessionPolicy httpsPolicy = new(
            new RequestTarget("pw-https", new Uri($"https://127.0.0.1:{sinkPort}"), "scope-a", transportId: "playwright"),
            new WorkerIdentity(new WorkerId("pw-w1"), 1),
            new TenantId("t-pw"),
            new SolutionId("s-pw"),
            new SpiderId("sp-pw"),
            new RunId(1),
            allowedLoopback,
            EnforceSsrfProtection: true,
            AllowedOrigins: [$"https://127.0.0.1:{sinkPort}"]);

        using (PlaywrightProxySessionLease httpsLease = proxy.RegisterSession(httpsPolicy))
        {
            string httpsAuth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{httpsLease.Username}:{httpsLease.Password}"));
            Task<TcpClient> acceptSinkTask = rawSink.AcceptTcpClientAsync(ct).AsTask();

            using TcpClient connectClient = new();
            await connectClient.ConnectAsync(IPAddress.Loopback, proxy.ProxyUri.Port, ct);
            NetworkStream stream = connectClient.GetStream();
            byte[] reqBytes = Encoding.ASCII.GetBytes(
                $"CONNECT 127.0.0.1:{sinkPort} HTTP/1.1\r\nHost: 127.0.0.1:{sinkPort}\r\nProxy-Authorization: Basic {httpsAuth}\r\n\r\n");
            await stream.WriteAsync(reqBytes, ct);
            byte[] buf = new byte[128];
            int n = await stream.ReadAsync(buf, ct);
            string connectStatus = Encoding.ASCII.GetString(buf, 0, n);
            Assert.StartsWith("HTTP/1.1 200", connectStatus, StringComparison.Ordinal);
            using TcpClient accepted = await acceptSinkTask.WaitAsync(TimeSpan.FromSeconds(5), ct);
        }

        // 3. POST request with Content-Length forwards single clean Content-Length (zero duplication!)
        const string bodyText = "hello-world";
        string postResp = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{upstreamUri.Port}/echo-post HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {httpAuth}\r\nContent-Type: text/plain\r\nContent-Length: {bodyText.Length}\r\n\r\n{bodyText}",
            ct);
        Assert.StartsWith("HTTP/1.1 200", postResp, StringComparison.Ordinal);
        Assert.Equal(bodyText, observedPostBody);
        Assert.NotNull(observedContentLengths);
        Assert.Single(observedContentLengths!);
        Assert.Equal("11", observedContentLengths![0]);

        // 4. Bounded concurrent connection semaphore (limit=2) holds back 3rd request until a slot frees!
        Task<string> slow1 = SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{upstreamUri.Port}/slow HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {httpAuth}\r\n\r\n",
            ct);
        Task<string> slow2 = SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{upstreamUri.Port}/slow HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {httpAuth}\r\n\r\n",
            ct);

        DateTimeOffset waitDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (Volatile.Read(ref slowStarted) < 2 && DateTimeOffset.UtcNow < waitDeadline)
        {
            await Task.Delay(15, ct);
        }
        Assert.Equal(2, Volatile.Read(ref slowStarted));

        Task<string> queued3 = SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{upstreamUri.Port}/fast HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {httpAuth}\r\n\r\n",
            ct);

        await Task.Delay(120, ct);
        Assert.False(queued3.IsCompleted, "3rd concurrent connection should wait on bounded connection semaphore while 2 slots are occupied.");

        releaseSlowRequest.TrySetResult();
        string[] allRes = await Task.WhenAll(slow1, slow2, queued3).WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.All(allRes, static r => Assert.StartsWith("HTTP/1.1 200", r, StringComparison.Ordinal));
    }

    // -------------------------------------------------------------------------
    // 6b. PlaywrightEgressProxy: global buffered-byte budget enforcement & release
    // -------------------------------------------------------------------------

    [Fact]
    public async Task PlaywrightEgressProxy_EnforcesGlobalBufferedByteBudget_AndReleasesOnCompletionAndFailure()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Assert.Equal(PlaywrightEgressProxy.DefaultMaxTotalBufferedBytes, new PlaywrightTransportOptions().MaxTotalBufferedBytes);
        Assert.Equal(64L * 1024 * 1024, PlaywrightEgressProxy.DefaultMaxTotalBufferedBytes);

        TaskCompletionSource postEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releasePost = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource streamStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource releaseStream = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource abortStreamStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);

        await using WebApplication upstream = await StartLoopbackHttpAppAsync(async ctx =>
        {
            if (ctx.Request.Path == "/slow-post")
            {
                postEntered.TrySetResult();
                await releasePost.Task.WaitAsync(ctx.RequestAborted);
                using MemoryStream ms = new();
                await ctx.Request.Body.CopyToAsync(ms, ctx.RequestAborted);
                ctx.Response.StatusCode = 200;
                ctx.Response.ContentLength = 2;
                await ctx.Response.WriteAsync("ok", ctx.RequestAborted);
                return;
            }

            if (ctx.Request.Path == "/slow-stream")
            {
                ctx.Response.StatusCode = 200;
                // Intentionally omit Content-Length so proxy reserves CopyBufferBytes (32 KiB).
                byte[] chunk = new byte[1024];
                await ctx.Response.Body.WriteAsync(chunk, ctx.RequestAborted);
                await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
                streamStarted.TrySetResult();
                await releaseStream.Task.WaitAsync(ctx.RequestAborted);
                await ctx.Response.Body.WriteAsync(chunk, ctx.RequestAborted);
                await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
                return;
            }

            if (ctx.Request.Path == "/abort-stream")
            {
                ctx.Response.StatusCode = 200;
                byte[] chunk = new byte[1024];
                await ctx.Response.Body.WriteAsync(chunk, ctx.RequestAborted);
                await ctx.Response.Body.FlushAsync(ctx.RequestAborted);
                abortStreamStarted.TrySetResult();
                ctx.Abort();
                return;
            }

            ctx.Response.StatusCode = 200;
            await ctx.Response.WriteAsync("ok", ctx.RequestAborted);
        });
        Uri upstreamUri = GetServerUri(upstream);

        using LocalResourceGovernor governor = new();
        const long budgetBytes = 40_000;
        await using PlaywrightEgressProxy proxy = new(
            governor,
            dnsResolver: null,
            maxConcurrentConnections: 16,
            maxTotalBufferedBytes: budgetBytes);

        HashSet<string> allowedLoopback = new(StringComparer.OrdinalIgnoreCase)
        {
            $"127.0.0.1:{upstreamUri.Port}",
        };
        PlaywrightProxySessionPolicy policy = new(
            new RequestTarget("pw-budget", new Uri($"http://127.0.0.1:{upstreamUri.Port}"), "scope-b", transportId: "playwright"),
            new WorkerIdentity(new WorkerId("pw-w-b"), 1),
            new TenantId("t-pw-b"),
            new SolutionId("s-pw-b"),
            new SpiderId("sp-pw-b"),
            new RunId(2),
            allowedLoopback,
            EnforceSsrfProtection: true,
            AllowedOrigins: [$"http://127.0.0.1:{upstreamUri.Port}"]);

        using PlaywrightProxySessionLease lease = proxy.RegisterSession(policy);
        string auth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{lease.Username}:{lease.Password}"));

        // 1. Single request body exceeding global budget is rejected immediately with 413.
        string tooLarge = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{upstreamUri.Port}/slow-post HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\nContent-Length: 45000\r\n\r\n",
            ct);
        Assert.StartsWith("HTTP/1.1 413", tooLarge, StringComparison.Ordinal);
        Assert.Equal(0, proxy.CurrentBufferedBytes);

        // 2. Concurrent request bodies: 25,000 held + 20,000 rejected with 503, then restored cleanly.
        string body25k = new('a', 25_000);
        Task<string> post1 = SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{upstreamUri.Port}/slow-post HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\nContent-Length: 25000\r\n\r\n{body25k}",
            ct);

        await postEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(25_000, proxy.CurrentBufferedBytes);

        string body20k = new('b', 20_000);
        string rejectedPost = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{upstreamUri.Port}/slow-post HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\nContent-Length: 20000\r\n\r\n{body20k}",
            ct);
        Assert.StartsWith("HTTP/1.1 503", rejectedPost, StringComparison.Ordinal);
        Assert.Equal(25_000, proxy.CurrentBufferedBytes);

        releasePost.TrySetResult();
        string post1Resp = await post1.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.StartsWith("HTTP/1.1 200", post1Resp, StringComparison.Ordinal);
        Assert.Equal(0, proxy.CurrentBufferedBytes);

        // Subsequent 25,000-byte POST succeeds once budget is restored.
        string post3Resp = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{upstreamUri.Port}/slow-post HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\nContent-Length: 25000\r\n\r\n{body25k}",
            ct);
        Assert.StartsWith("HTTP/1.1 200", post3Resp, StringComparison.Ordinal);
        Assert.Equal(0, proxy.CurrentBufferedBytes);

        // 3. Concurrent response chunk buffering: first chunked response reserves 32 KiB, second fails with 503.
        Task<string> stream1 = SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{upstreamUri.Port}/slow-stream HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\n\r\n",
            ct);
        await streamStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

        DateTimeOffset waitBudgetDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (proxy.CurrentBufferedBytes < 32_768 && DateTimeOffset.UtcNow < waitBudgetDeadline)
        {
            await Task.Delay(10, ct);
        }
        Assert.Equal(32_768, proxy.CurrentBufferedBytes);

        string rejectedStream = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{upstreamUri.Port}/slow-stream HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\n\r\n",
            ct);
        Assert.StartsWith("HTTP/1.1 503", rejectedStream, StringComparison.Ordinal);
        Assert.Equal(32_768, proxy.CurrentBufferedBytes);

        releaseStream.TrySetResult();
        string stream1Resp = await stream1.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.StartsWith("HTTP/1.1 200", stream1Resp, StringComparison.Ordinal);
        Assert.Equal(0, proxy.CurrentBufferedBytes);

        // 4. Mid-stream upstream abort still restores global budget cleanly to zero.
        _ = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{upstreamUri.Port}/abort-stream HTTP/1.1\r\nHost: 127.0.0.1:{upstreamUri.Port}\r\nProxy-Authorization: Basic {auth}\r\n\r\n",
            ct);
        await abortStreamStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        DateTimeOffset drainDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (proxy.CurrentBufferedBytes != 0 && DateTimeOffset.UtcNow < drainDeadline)
        {
            await Task.Delay(10, ct);
        }
        Assert.Equal(0, proxy.CurrentBufferedBytes);
    }

    // -------------------------------------------------------------------------
    // 6c. AssetEngine & InMemoryAssetCatalogStore: version-guarded checkpoint deletion
    // -------------------------------------------------------------------------

    [Fact]
    public async Task AssetEngine_CheckpointDelete_UsesExpectedVersionGuard_AndLeavesNewerCheckpointIntact()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TenantId tenant = new("tenant-cp-guard");
        const string assetKey = "cp-guard-asset";
        Uri uri = new("https://assets.example.invalid/item.bin");

        // 1. Direct store verification on Maguire.Assets.InMemoryAssetCatalogStore.
        Maguire.Assets.InMemoryAssetCatalogStore storeCatalog = new();
        AssetDownloadCheckpoint v2 = new(
            assetKey,
            tenant,
            uri,
            "scope-g",
            "\"etag-v2\"",
            TotalLength: 8192,
            FlushedBytes: 4096,
            PartialChunkHashes: ["0:4096:" + new string('a', 64)],
            UpdatedAtUtc: DateTimeOffset.UtcNow,
            Version: 2);
        Assert.True(await storeCatalog.TrySaveCheckpointAsync(v2, ct));

        // Mismatched expectedVersion MUST return false and leave v2 intact.
        Assert.False(await storeCatalog.DeleteCheckpointAsync(tenant, assetKey, expectedVersion: 1, ct));
        AssetDownloadCheckpoint? stillV2 = await storeCatalog.GetCheckpointAsync(tenant, assetKey, ct);
        Assert.NotNull(stillV2);
        Assert.Equal(2, stillV2!.Version);

        // Matching expectedVersion deletes cleanly.
        Assert.True(await storeCatalog.DeleteCheckpointAsync(tenant, assetKey, expectedVersion: 2, ct));
        Assert.Null(await storeCatalog.GetCheckpointAsync(tenant, assetKey, ct));

        // 2. AssetEngine lagging attempt holding v1 receives HTTP 416 while concurrent attempt promoted checkpoint to v2.
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_cp_guard_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            LocalObjectStore objectStore = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "obj") });
            string stagingDir = Path.Combine(tempDir, "staging");
            Directory.CreateDirectory(stagingDir);
            using LocalResourceGovernor governor = new();

            byte[] payload = Encoding.UTF8.GetBytes("version-guarded-checkpoint-payload-0123456789abcdef");
            byte[] prefix = payload[..16];
            string tenantHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(tenant.Value)))[..16];
            string keyHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(assetKey)));
            string partDir = Path.Combine(stagingDir, tenantHash);
            Directory.CreateDirectory(partDir);
            await File.WriteAllBytesAsync(Path.Combine(partDir, $"{keyHash}.part"), prefix, ct);

            string prefixHash = $"0:{prefix.Length}:{Convert.ToHexStringLower(SHA256.HashData(prefix))}";
            AssetDownloadCheckpoint cpV1 = new(
                assetKey,
                tenant,
                uri,
                "scope-g",
                "\"etag-v1\"",
                TotalLength: payload.Length,
                FlushedBytes: prefix.Length,
                PartialChunkHashes: [prefixHash],
                UpdatedAtUtc: DateTimeOffset.UtcNow,
                Version: 1);

            Maguire.Assets.InMemoryAssetCatalogStore engineCatalog = new();
            await engineCatalog.TrySaveCheckpointAsync(cpV1, ct);
            List<long> guardedDeleteVersions = [];
            int unguardedDeletes = 0;
            VersionTrackingCatalogStore trackedCatalog = new(
                engineCatalog,
                onGuardedDelete: v => guardedDeleteVersions.Add(v),
                onUnguardedDelete: () => Interlocked.Increment(ref unguardedDeletes));

            int callCount = 0;
            StubRequestExecutor exec = new(async (spec, token) =>
            {
                int n = Interlocked.Increment(ref callCount);
                if (n == 1)
                {
                    // Simulate another attempt winning the race and advancing the checkpoint to v2 before 416 cleanup runs.
                    await engineCatalog.TrySaveCheckpointAsync(
                        cpV1 with { Version = 2, StrongETag = "\"etag-v2\"", UpdatedAtUtc = DateTimeOffset.UtcNow },
                        token);
                    return MakeResponse(416, spec.RequestUri, []);
                }

                return MakeResponse(200, spec.RequestUri, payload);
            });

            AssetEngine engine = new(
                exec,
                objectStore,
                trackedCatalog,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = stagingDir,
                    StreamChunkSizeBytes = 1024,
                    CheckpointFlushIntervalBytes = 1024,
                    EnforceSsrfProtection = false,
                });

            RequestTarget target = new("src-g", new Uri("https://assets.example.invalid"), "scope-g");
            RequestSpec reqSpec = new("GET", uri, target, responseMode: ResponseMode.Stream, retryPolicy: RetryPolicy.None);
            AssetDownloadRequest downloadReq = new(
                tenant,
                new SolutionId("sol-g"),
                new SpiderId("sp-g"),
                new SpiderVersionId("Pkg.G", "1.0.0", "sha256:g"),
                new RunId(1),
                new GlobalTaskId(1),
                new AttemptEpoch(1),
                new WorkerIdentity(new WorkerId("w-g"), 1),
                reqSpec,
                assetKey: assetKey,
                allowRangeResume: true);

            // Attempt 1 restarts from 0 after 416 (leaving v2 intact!) and hits version conflict trying to save v1 over v2.
            await Assert.ThrowsAsync<InvalidOperationException>(() => engine.DownloadAndCommitAsync(downloadReq, ct).AsTask());

            Assert.Equal(0, unguardedDeletes);
            Assert.Contains(1L, guardedDeleteVersions);
            AssetDownloadCheckpoint? surviving = await engineCatalog.GetCheckpointAsync(tenant, assetKey, ct);
            Assert.NotNull(surviving);
            Assert.Equal(2, surviving!.Version);
            Assert.Equal("\"etag-v2\"", surviving.StrongETag);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    // -------------------------------------------------------------------------
    // 7. AssetEngine: unified CAS layout, DNS fail-closed, concurrent staging isolation, multi-value headers, 304 flag
    // -------------------------------------------------------------------------

    [Fact]
    public async Task AssetEngine_UnifiesCasKey_FailsClosedOnDnsError_IsolatesConcurrentStaging_AndPreservesMultiValueHeaders()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_reg_asset_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);

        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "obj") });
            InMemoryAssetCatalogStore catalog = new();
            using LocalResourceGovernor governor = new();
            byte[] payload = Encoding.UTF8.GetBytes("canonical-cas-payload-for-unified-layout-and-concurrency");
            AssetId digest = AssetId.FromHashBytes(SHA256.HashData(payload));
            TenantId tenant = new("tenant-cas-uni");

            // 1. Verify FormatCasObjectKey and FormatTenantCasObjectKey are unified.
            Assert.Equal(AssetEngine.FormatTenantCasObjectKey(tenant, digest), AssetEngine.FormatCasObjectKey(tenant, digest));

            // 2. Verify DNS SocketException fails closed under SSRF protection!
            StubRequestExecutor noopExec = new((_, _) => ValueTask.FromResult(MakeResponse(200, new Uri("https://unresolvable.invalid/a"), payload)));
            AssetEngine dnsFailClosedEngine = new(
                noopExec,
                store,
                catalog,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(tempDir, "staging-dns"),
                    EnforceSsrfProtection = true,
                    DnsResolver = (_, _) => ValueTask.FromException<IPAddress[]>(new SocketException((int)SocketError.HostNotFound)),
                });

            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                dnsFailClosedEngine.DownloadAndCommitAsync(
                    BuildAssetDownloadRequest(tenant, "dns-fail", "https://unresolvable.invalid/a"),
                    ct).AsTask());

            // 3. Multi-value headers preserved + unified CAS deduplication between DownloadAndCommitAsync & DownloadAndStageAsync
            //    + 304 Not Modified propagates ReusedFromNotModified = true!
            IReadOnlyList<string>? capturedMultiHeader = null;
            int statusToReturn = 200;
            StubRequestExecutor headerCapturingExec = new(async (spec, token) =>
            {
                if (spec.Headers.TryGetValue("X-Multi-Tag", out IReadOnlyList<string>? vals))
                {
                    capturedMultiHeader = vals.ToArray();
                }

                await Task.Delay(15, token);
                int status = Volatile.Read(ref statusToReturn);
                return status == 304
                    ? MakeResponse(304, spec.RequestUri, [], new Dictionary<string, IReadOnlyList<string>> { ["ETag"] = ["\"v1\""] })
                    : MakeResponse(200, spec.RequestUri, payload, new Dictionary<string, IReadOnlyList<string>> { ["ETag"] = ["\"v1\""] });
            });

            string stagingDir = Path.Combine(tempDir, "staging-concurrent");
            AssetEngine engine = new(
                headerCapturingExec,
                store,
                catalog,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = stagingDir,
                    EnforceSsrfProtection = false,
                });

            Dictionary<string, IReadOnlyList<string>> multiHeaders = new(StringComparer.OrdinalIgnoreCase)
            {
                ["X-Multi-Tag"] = ["alpha", "beta", "gamma"],
            };

            AssetDownloadResult committed = await engine.DownloadAndCommitAsync(
                BuildAssetDownloadRequest(tenant, "shared-key", "https://cdn.example.invalid/item.bin", headers: multiHeaders),
                ct);
            Assert.Equal(AssetEngine.FormatTenantCasObjectKey(tenant, digest), committed.ObjectRecord.ObjectKey);
            Assert.NotNull(capturedMultiHeader);
            Assert.Equal(["alpha", "beta", "gamma"], capturedMultiHeader!);

            // DownloadAndStageAsync for identical content uses the EXACT SAME CAS key and deduplicates cleanly!
            StagedAssetCommitRecord stagedNormal = await engine.DownloadAndStageAsync(
                BuildAssetDownloadRequest(tenant, "shared-key-2", "https://cdn.example.invalid/item.bin"),
                idempotencyKey: "idem-stage-1",
                ct: ct);
            Assert.Equal(committed.ObjectRecord.ObjectKey, stagedNormal.StorageKey);
            Assert.False(stagedNormal.ReusedFromNotModified);

            // DownloadAndStageAsync receiving HTTP 304 propagates ReusedFromNotModified = true!
            Volatile.Write(ref statusToReturn, 304);
            StagedAssetCommitRecord staged304 = await engine.DownloadAndStageAsync(
                BuildAssetDownloadRequest(tenant, "shared-key-304", "https://cdn.example.invalid/item.bin", expectedDigest: digest),
                idempotencyKey: "idem-stage-304",
                ct: ct);
            Assert.True(staged304.ReusedFromNotModified);
            Assert.Equal(committed.ObjectRecord.ObjectKey, staged304.StorageKey);

            // 4. Concurrent downloads for the EXACT SAME (tenantId, assetKey) never collide on staging .part files!
            Volatile.Write(ref statusToReturn, 200);
            Task<AssetDownloadResult>[] concurrent = Enumerable.Range(0, 6)
                .Select(_ => engine.DownloadAndCommitAsync(
                    BuildAssetDownloadRequest(tenant, "same-concurrent-key", "https://cdn.example.invalid/item.bin", allowRangeResume: false),
                    ct).AsTask())
                .ToArray();
            AssetDownloadResult[] concurrentResults = await Task.WhenAll(concurrent);
            Assert.All(concurrentResults, r => Assert.Equal(digest, r.ObjectRecord.Digest));

            string[] leftoverParts = Directory.GetFiles(stagingDir, "*.part", SearchOption.AllDirectories);
            Assert.Empty(leftoverParts);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    // -------------------------------------------------------------------------
    // 8. STJ Evictor deduplication & diagnostic surface
    // -------------------------------------------------------------------------

    [Fact]
    public void StjCollectibleCacheEvictor_IsDeduplicated_InParsingAndSdk()
    {
        // Duplicate nested StjMemberAccessorEvictor class in JsonContentParser MUST NOT exist anymore!
        Assert.Null(typeof(JsonContentParser).GetNestedType("StjMemberAccessorEvictor", BindingFlags.NonPublic | BindingFlags.Public));

        // Both Sdk and Parsing compile the single shared Maguire.Sdk.Internal.StjCollectibleCacheEvictor source!
        Type? sdkEvictor = typeof(SpiderJsonDefaults).Assembly.GetType("Maguire.Sdk.Internal.StjCollectibleCacheEvictor", throwOnError: false);
        Type? parsingEvictor = typeof(JsonContentParser).Assembly.GetType("Maguire.Sdk.Internal.StjCollectibleCacheEvictor", throwOnError: false);
        Assert.NotNull(sdkEvictor);
        Assert.NotNull(parsingEvictor);
        Assert.NotNull(sdkEvictor!.GetProperty("IsUsingFallbackClear", BindingFlags.Static | BindingFlags.NonPublic));
        Assert.NotNull(sdkEvictor.GetProperty("FallbackClearCount", BindingFlags.Static | BindingFlags.NonPublic));
        Assert.NotNull(sdkEvictor.GetProperty("DiagnosticSink", BindingFlags.Static | BindingFlags.NonPublic));
    }

    // -------------------------------------------------------------------------
    // 9c. Activity stage classification for Playwright/Browser & Downloader handlers
    // -------------------------------------------------------------------------

    [Fact]
    public void WorkerHostedService_ClassifyActivityStage_IdentifiesBrowserAndDownloaderHandlers()
    {
        TaskSpec MakeHandler(string transportId) => new(
            TaskKind.Handler,
            new SpiderId("sp-1"),
            SampleVersion,
            "h-1",
            "v1",
            ReadOnlyMemory<byte>.Empty,
            null,
            new RequestSpec("GET", new Uri("https://example.com/"), new RequestTarget("src-1", new Uri("https://example.com"), "scope-1", transportId: transportId)),
            null,
            new TenantId("t-1"),
            new SolutionId("s-1"),
            "src-1",
            "scope-1");

        Assert.Equal("Browser", MaguireWorkerHostedService.ClassifyActivityStage(MakeHandler("playwright")));
        Assert.Equal("Browser", MaguireWorkerHostedService.ClassifyActivityStage(MakeHandler("browser")));
        Assert.Equal("Browser", MaguireWorkerHostedService.ClassifyActivityStage(MakeHandler("Playwright")));
        Assert.Equal("FileTransfer", MaguireWorkerHostedService.ClassifyActivityStage(MakeHandler("downloader")));
        Assert.Equal("Http", MaguireWorkerHostedService.ClassifyActivityStage(MakeHandler("http")));

        TaskSpec opSpec = new(TaskKind.Operation, new SpiderId("sp-1"), SampleVersion, "op-1", "v1", ReadOnlyMemory<byte>.Empty, null, null, null, new TenantId("t-1"), new SolutionId("s-1"), "src-1", "scope-1");
        Assert.Equal("Operation", MaguireWorkerHostedService.ClassifyActivityStage(opSpec));

        TaskSpec dlSpec = new(
            TaskKind.AssetDownload,
            new SpiderId("sp-1"),
            SampleVersion,
            "dl-1",
            "v1",
            ReadOnlyMemory<byte>.Empty,
            null,
            new RequestSpec("GET", new Uri("https://example.com/file.bin"), new RequestTarget("src-1", new Uri("https://example.com"), "scope-1")),
            null,
            new TenantId("t-1"),
            new SolutionId("s-1"),
            "src-1",
            "scope-1");
        Assert.Equal("FileTransfer", MaguireWorkerHostedService.ClassifyActivityStage(dlSpec));
    }

    // -------------------------------------------------------------------------
    // 9e. Coordinator hosted service uses leader sweep lock to skip overlapping sweeps
    // -------------------------------------------------------------------------

    [Fact]
    public async Task CoordinatorHostedService_UsesLeaderSweepLock_AndReleasesLeaseEachTick()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        int recoverCalls = 0;
        int lockAttempts = 0;
        int lockDisposals = 0;
        bool allowLock = false;

        CountingFrontierStub frontier = new(() => Interlocked.Increment(ref recoverCalls));
        NoopOpenControlStub openControl = new();
        RunCompletionNotifier notifier = new();
        TestSweepLock sweepLock = new(
            () =>
            {
                Interlocked.Increment(ref lockAttempts);
                return Volatile.Read(ref allowLock);
            },
            () => Interlocked.Increment(ref lockDisposals));

        using MaguireCoordinatorHostedService coordinator = new(
            frontier,
            frontier,
            openControl,
            notifier,
            new MaguireServerOptions { CoordinatorSweepInterval = TimeSpan.FromMilliseconds(20) },
            NullLogger<MaguireCoordinatorHostedService>.Instance,
            sweepLock: sweepLock);

        await coordinator.StartAsync(ct);
        try
        {
            await Task.Delay(90, ct);
            Assert.True(Volatile.Read(ref lockAttempts) >= 2);
            Assert.Equal(0, Volatile.Read(ref recoverCalls));

            Volatile.Write(ref allowLock, true);
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(3);
            while (Volatile.Read(ref recoverCalls) == 0 && DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(20, ct);
            }

            Assert.True(Volatile.Read(ref recoverCalls) >= 1);
        }
        finally
        {
            await coordinator.StopAsync(ct);
        }

        Assert.True(Volatile.Read(ref lockDisposals) >= 1);
    }

    // -------------------------------------------------------------------------
    // Helpers & Fakes
    // -------------------------------------------------------------------------

    private static AssetDownloadRequest BuildAssetDownloadRequest(
        TenantId tenant,
        string assetKey,
        string url,
        AssetId? expectedDigest = null,
        bool allowRangeResume = true,
        IReadOnlyDictionary<string, IReadOnlyList<string>>? headers = null)
    {
        Uri uri = new(url, UriKind.Absolute);
        RequestTarget target = new("src-reg", new Uri(uri.GetLeftPart(UriPartial.Authority)), "scope-reg");
        RequestSpec spec = new("GET", uri, target, headers: headers, responseMode: ResponseMode.Stream);
        return new AssetDownloadRequest(
            tenant,
            new SolutionId("sol-reg"),
            new SpiderId("sp-reg"),
            SampleVersion,
            new RunId(1),
            new GlobalTaskId(1),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w-reg"), 1),
            spec,
            assetKey,
            expectedDigest,
            allowRangeResume);
    }

    private static TransportResponse MakeResponse(
        int statusCode,
        Uri uri,
        byte[] body,
        IReadOnlyDictionary<string, IReadOnlyList<string>>? headers = null) =>
        new(
            new TransportMetadata(
                statusCode,
                uri,
                headers ?? new Dictionary<string, IReadOnlyList<string>>(),
                "application/octet-stream",
                body.Length,
                "HTTP/1.1",
                new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
            ResponseBody.FromMemory(body));

    private static async Task<WebApplication> StartLoopbackHttpAppAsync(RequestDelegate handler)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.ConfigureKestrel(k => k.Listen(IPAddress.Loopback, 0));
        WebApplication app = builder.Build();
        app.Run(handler);
        await app.StartAsync();
        return app;
    }

    private static Uri GetServerUri(WebApplication app)
    {
        IServerAddressesFeature feature = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!;
        return new Uri(feature.Addresses.Single(), UriKind.Absolute);
    }

    private static async Task<string> SendRawProxyRequestAsync(Uri proxyUri, string rawHttp, CancellationToken ct)
    {
        using TcpClient tcp = new();
        await tcp.ConnectAsync(proxyUri.Host, proxyUri.Port, ct);
        NetworkStream stream = tcp.GetStream();
        byte[] reqBytes = Encoding.ASCII.GetBytes(rawHttp);
        await stream.WriteAsync(reqBytes, ct);
        await stream.FlushAsync(ct);

        using MemoryStream ms = new();
        byte[] buf = new byte[4096];
        while (true)
        {
            int n = await stream.ReadAsync(buf, ct);
            if (n == 0)
            {
                break;
            }

            ms.Write(buf, 0, n);
        }

        return Encoding.UTF8.GetString(ms.ToArray());
    }

    private sealed class DurableTestSecretStore : ITenantSecretStore
    {
        private readonly ConcurrentDictionary<(string, string), EncryptedTenantSecretRecord> _map = new();

        public ValueTask UpsertEncryptedSecretAsync(EncryptedTenantSecretRecord record, CancellationToken ct = default)
        {
            _map[(record.TenantId.Value, record.SecretRef)] = record;
            return ValueTask.CompletedTask;
        }

        public ValueTask<EncryptedTenantSecretRecord?> GetEncryptedSecretAsync(TenantId tenantId, string secretRef, CancellationToken ct = default)
        {
            _map.TryGetValue((tenantId.Value, secretRef), out EncryptedTenantSecretRecord? rec);
            return ValueTask.FromResult(rec);
        }
    }

    private sealed class StubRequestExecutor(Func<RequestSpec, CancellationToken, ValueTask<TransportResponse>> onExecute) : IRequestExecutor
    {
        public ValueTask<TransportResponse> ExecuteAsync(RequestExecutionContext context, RequestSpec request, CancellationToken ct = default) =>
            onExecute(request, ct);

        public ValueTask<TransportResponse> ExecuteAsync(RequestExecutionContext context, RequestTarget target, Action<IPostAdmissionRequestBuilder> configureAfterAdmission, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }

    private sealed class InMemoryAssetCatalogStore : IAssetCatalogStore
    {
        private readonly ConcurrentDictionary<(string Tenant, string Digest), AssetObjectRecord> _objects = new();
        private readonly ConcurrentDictionary<(string Tenant, string Key), AssetDownloadCheckpoint> _checkpoints = new();

        public ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(TenantId tenantId, AssetId digest, CancellationToken ct = default)
        {
            _objects.TryGetValue((tenantId.Value, digest.Value), out AssetObjectRecord? obj);
            return ValueTask.FromResult(obj);
        }

        public ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(AssetCommitRequest request, CancellationToken ct = default)
        {
            AssetObjectRecord obj = _objects.GetOrAdd(
                (request.TenantId.Value, request.Digest.Value),
                _ => new AssetObjectRecord(request.TenantId, request.Digest, request.StoreId, request.Bucket, request.ObjectKey, request.LengthBytes, request.ContentType, DateTimeOffset.UtcNow));
            return ValueTask.FromResult(obj);
        }

        public ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(TenantId tenantId, GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<AssetReferenceRecord>>([]);

        public ValueTask<int> CountObjectReferencesAsync(TenantId tenantId, AssetId digest, CancellationToken ct = default) =>
            ValueTask.FromResult(0);

        public ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(TenantId tenantId, string assetKey, CancellationToken ct = default)
        {
            _checkpoints.TryGetValue((tenantId.Value, assetKey), out AssetDownloadCheckpoint? cp);
            return ValueTask.FromResult(cp);
        }

        public ValueTask SaveCheckpointAsync(AssetDownloadCheckpoint checkpoint, CancellationToken ct = default)
        {
            _checkpoints[(checkpoint.TenantId.Value, checkpoint.AssetKey)] = checkpoint;
            return ValueTask.CompletedTask;
        }

        public ValueTask<bool> DeleteCheckpointAsync(TenantId tenantId, string assetKey, CancellationToken ct = default) =>
            ValueTask.FromResult(_checkpoints.TryRemove((tenantId.Value, assetKey), out _));

        public ValueTask<RunAssetsPage> QueryRunAssetsPagedAsync(TenantId tenantId, RunId runId, long? cursorReferenceId = null, int limit = 50, CancellationToken ct = default) =>
            ValueTask.FromResult(new RunAssetsPage([], null, false, 0, 0));

        public ValueTask<ResolvedRunAssetReadDescriptor?> ResolveRunAssetForReadAsync(TenantId tenantId, RunId runId, long referenceId, CancellationToken ct = default) =>
            ValueTask.FromResult<ResolvedRunAssetReadDescriptor?>(null);
    }

    private sealed class VersionTrackingCatalogStore(
        IAssetCatalogStore inner,
        Action<long> onGuardedDelete,
        Action onUnguardedDelete) : IAssetCatalogStore
    {
        public ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(TenantId tenantId, AssetId digest, CancellationToken ct = default) =>
            inner.FindObjectByDigestAsync(tenantId, digest, ct);

        public ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(AssetCommitRequest request, CancellationToken ct = default) =>
            inner.CommitObjectAndReferenceAsync(request, ct);

        public ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(TenantId tenantId, GlobalTaskId taskId, CancellationToken ct = default) =>
            inner.GetReferencesByTaskAsync(tenantId, taskId, ct);

        public ValueTask<int> CountObjectReferencesAsync(TenantId tenantId, AssetId digest, CancellationToken ct = default) =>
            inner.CountObjectReferencesAsync(tenantId, digest, ct);

        public ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(TenantId tenantId, string assetKey, CancellationToken ct = default) =>
            inner.GetCheckpointAsync(tenantId, assetKey, ct);

        public ValueTask SaveCheckpointAsync(AssetDownloadCheckpoint checkpoint, CancellationToken ct = default) =>
            inner.SaveCheckpointAsync(checkpoint, ct);

        public ValueTask<bool> TrySaveCheckpointAsync(AssetDownloadCheckpoint checkpoint, CancellationToken ct = default) =>
            inner.TrySaveCheckpointAsync(checkpoint, ct);

        public ValueTask<bool> DeleteCheckpointAsync(TenantId tenantId, string assetKey, CancellationToken ct = default)
        {
            onUnguardedDelete();
            return inner.DeleteCheckpointAsync(tenantId, assetKey, ct);
        }

        public ValueTask<bool> DeleteCheckpointAsync(TenantId tenantId, string assetKey, long expectedVersion, CancellationToken ct = default)
        {
            onGuardedDelete(expectedVersion);
            return inner.DeleteCheckpointAsync(tenantId, assetKey, expectedVersion, ct);
        }

        public ValueTask<RunAssetsPage> QueryRunAssetsPagedAsync(TenantId tenantId, RunId runId, long? cursorReferenceId = null, int limit = 50, CancellationToken ct = default) =>
            inner.QueryRunAssetsPagedAsync(tenantId, runId, cursorReferenceId, limit, ct);

        public ValueTask<ResolvedRunAssetReadDescriptor?> ResolveRunAssetForReadAsync(TenantId tenantId, RunId runId, long referenceId, CancellationToken ct = default) =>
            inner.ResolveRunAssetForReadAsync(tenantId, runId, referenceId, ct);
    }

    private sealed class FakeBrowserController
    {
        private int _newContextCount;
        public bool IsConnected { get; set; } = true;
        public bool DisposeAttempted { get; private set; }
        public int NewContextCount => Volatile.Read(ref _newContextCount);
        public IBrowser Proxy { get; }

        public FakeBrowserController(bool throwOnDispose)
        {
            BrowserDispatchProxy proxy = DispatchProxy.Create<IBrowser, BrowserDispatchProxy>() as BrowserDispatchProxy
                ?? throw new InvalidOperationException();
            proxy.Init(
                () => IsConnected,
                () =>
                {
                    Interlocked.Increment(ref _newContextCount);
                    return Task.FromResult(new FakeContextController(throwOnClose: false).Proxy);
                },
                () =>
                {
                    DisposeAttempted = true;
                    return throwOnDispose
                        ? ValueTask.FromException(new PlaywrightException("Simulated crashed browser dispose error"))
                        : ValueTask.CompletedTask;
                });
            Proxy = (IBrowser)proxy;
        }
    }

    public class BrowserDispatchProxy : DispatchProxy
    {
        private Func<bool>? _isConnected;
        private Func<Task<IBrowserContext>>? _newContext;
        private Func<ValueTask>? _disposeAsync;

        internal void Init(Func<bool> isConnected, Func<Task<IBrowserContext>> newContext, Func<ValueTask> disposeAsync)
        {
            _isConnected = isConnected;
            _newContext = newContext;
            _disposeAsync = disposeAsync;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name switch
            {
                "get_IsConnected" => _isConnected!(),
                "NewContextAsync" => _newContext!(),
                "DisposeAsync" => _disposeAsync!(),
                _ => throw new NotImplementedException(targetMethod?.Name),
            };
    }

    private sealed class FakeContextController
    {
        public bool CloseCalled { get; private set; }
        public bool DisposeCalled { get; private set; }
        public IBrowserContext Proxy { get; }

        public FakeContextController(bool throwOnClose)
        {
            ContextDispatchProxy proxy = DispatchProxy.Create<IBrowserContext, ContextDispatchProxy>() as ContextDispatchProxy
                ?? throw new InvalidOperationException();
            proxy.Init(
                () =>
                {
                    CloseCalled = true;
                    return throwOnClose
                        ? Task.FromException(new InvalidOperationException("Simulated browser crash on context.CloseAsync"))
                        : Task.CompletedTask;
                },
                () =>
                {
                    DisposeCalled = true;
                    return ValueTask.CompletedTask;
                });
            Proxy = (IBrowserContext)proxy;
        }
    }

    public class ContextDispatchProxy : DispatchProxy
    {
        private Func<Task>? _closeAsync;
        private Func<ValueTask>? _disposeAsync;

        internal void Init(Func<Task> closeAsync, Func<ValueTask> disposeAsync)
        {
            _closeAsync = closeAsync;
            _disposeAsync = disposeAsync;
        }

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod?.Name switch
            {
                "RouteWebSocketAsync" => Task.CompletedTask,
                "CloseAsync" => _closeAsync!(),
                "DisposeAsync" => _disposeAsync!(),
                _ => throw new NotImplementedException(targetMethod?.Name),
            };
    }

    private sealed class TestSweepLock(Func<bool> canAcquire, Action onDisposed) : ICoordinatorSweepLock
    {
        public ValueTask<IAsyncDisposable?> TryAcquireAsync(CancellationToken ct = default) =>
            canAcquire()
                ? ValueTask.FromResult<IAsyncDisposable?>(new Lease(onDisposed))
                : ValueTask.FromResult<IAsyncDisposable?>(null);

        private sealed class Lease(Action onDisposed) : IAsyncDisposable
        {
            public ValueTask DisposeAsync()
            {
                onDisposed();
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class CountingFrontierStub(Action onRecover) : IFrontierStore, IRunStore
    {
        public ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(RunId runId, IReadOnlyList<TaskSubmissionItem> tasks, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<TaskSubmissionReceipt>>([]);
        public ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(TaskClaimRequest request, TimeSpan leaseDuration, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<LeasedTask>>([]);
        public ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(WorkerIdentity worker, IReadOnlyList<LeaseRenewItem> items, TimeSpan leaseExtension, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<LeaseRenewResult>>([]);
        public ValueTask<bool> ReleaseOrFailAsync(GlobalTaskId taskId, AttemptEpoch epoch, AttemptOutcome outcome, CancellationToken ct = default) =>
            ValueTask.FromResult(false);
        public ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(IReadOnlyList<CommitBatchItem> items, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<CommitItemResult>>([]);
        public ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<TaskQueryRecord?>(null);
        public ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default) =>
            ValueTask.FromResult<RunProgressSnapshot?>(null);
        public ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int batchSize = 100, CancellationToken ct = default)
        {
            onRecover();
            return ValueTask.FromResult(0);
        }
        public ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> StartRunAsync(RunId runId, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<RunRecord> SealInputAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PauseBarrierResult> RequestPauseAsync(RunId runId, PauseMode mode, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(RunId runId, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> ResumeRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord> CancelRunAsync(RunId runId, CommandRevision? expectedRevision = null, string? idempotencyKey = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunRecord?> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(RunId runId, string? businessKey = null, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<CommittedResultRecord>>([]);
        public ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(GlobalTaskId taskId, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TaskAttemptRecord>>([]);
    }

    private sealed class NoopOpenControlStub : IOpenControlStore
    {
        public ValueTask CheckConnectivityAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask<InvocationRecord> RecordInvocationAsync(InvocationRecord record, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<AtomicInvocationResult> GetOrCreateAtomicInvocationAsync(AtomicInvocationRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<InvocationRecord?> GetInvocationAsync(InvocationId invocationId, CancellationToken ct = default) => ValueTask.FromResult<InvocationRecord?>(null);
        public ValueTask<InvocationRecord?> GetInvocationByIdempotencyKeyAsync(TenantId tenantId, string idempotencyKey, CancellationToken ct = default) => ValueTask.FromResult<InvocationRecord?>(null);
        public ValueTask<RunRecord?> TryGetRunIdempotencyAsync(TenantId tenantId, string idempotencyKey, string requestBodySha256, CancellationToken ct = default) => ValueTask.FromResult<RunRecord?>(null);
        public ValueTask<AtomicRunResult> GetOrCreateAtomicRunAsync(AtomicRunRequest request, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<long> AppendRunEventAsync(RunId runId, TenantId tenantId, string eventType, ReadOnlyMemory<byte> payloadUtf8Json, CancellationToken ct = default) => ValueTask.FromResult(0L);
        public ValueTask<IReadOnlyList<RunEventRecord>> QueryRunEventsAsync(RunId runId, long afterEventSeq, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunEventRecord>>([]);
        public ValueTask<PagedQueryResult<TaskQueryRecord>> QueryRunTasksPagedAsync(RunId runId, TaskState? state = null, string? businessKey = null, long? cursorTaskId = null, int limit = 50, CancellationToken ct = default) => ValueTask.FromResult(new PagedQueryResult<TaskQueryRecord>([], null, false));
        public ValueTask<IReadOnlyList<TaskQueryRecord>> QueryRunRootTasksAsync(RunId runId, int limit = 5000, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TaskQueryRecord>>([]);
        public ValueTask<PagedQueryResult<CommittedResultRecord>> QueryRunResultsPagedAsync(RunId runId, string? businessKey = null, long? cursorResultId = null, int limit = 50, CancellationToken ct = default) => ValueTask.FromResult(new PagedQueryResult<CommittedResultRecord>([], null, false));
        public ValueTask<TaskReplayResult> ReplayFailedTaskAsync(GlobalTaskId taskId, string actor, string? reason = null, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ControlOperationRecord> UpsertControlOperationAsync(ControlOperationRecord record, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default) => ValueTask.FromResult<ControlOperationRecord?>(null);
        public ValueTask<IReadOnlyList<WorkerNodeRecord>> ListWorkersAsync(CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<WorkerNodeRecord>>([]);
        public ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default) => ValueTask.FromResult<WorkerNodeRecord?>(null);
        public ValueTask<WorkerNodeRecord?> DrainWorkerAsync(WorkerId workerId, CancellationToken ct = default) => ValueTask.FromResult<WorkerNodeRecord?>(null);
        public ValueTask<WorkerNodeRecord?> CompleteWorkerDrainAsync(WorkerId workerId, long incarnation, CancellationToken ct = default) => ValueTask.FromResult<WorkerNodeRecord?>(null);
        public ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsAsync(int limit = 200, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunRecord>>([]);
        public ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsKeysetAsync(long afterRunId, int limit = 200, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunRecord>>([]);
        public ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<RunRecord>>([]);
        public ValueTask<IReadOnlyList<TriggerPlanStateRecord>> ListPlansAsync(TenantId? tenantId = null, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<TriggerPlanStateRecord>>([]);
        public ValueTask<DeliverySubscription?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default) => ValueTask.FromResult<DeliverySubscription?>(null);
        public ValueTask<IReadOnlyList<DeliveryAttemptRecord>> ListSubscriptionDeliveriesAsync(string subscriptionId, int limit = 100, CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyList<DeliveryAttemptRecord>>([]);
        public ValueTask<RunsCatalogPage> QueryRunsCatalogAsync(RunsCatalogQuery query, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<RunsSummaryResult> QueryRunsSummaryAsync(RunsSummaryQuery query, CancellationToken ct = default) => throw new NotSupportedException();
        public ValueTask<FailuresCatalogPage> QueryFailuresAsync(FailuresCatalogQuery query, CancellationToken ct = default) => throw new NotSupportedException();
    }
}
