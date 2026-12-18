using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Session;
using Maguire.Transport.Downloader;
using Maguire.Transport.Playwright;
using Xunit;

namespace Maguire.Tests.Unit.Transport;

public sealed class DownloaderAndPlaywrightMeteringTests
{
    [Fact]
    public async Task MeteredMultipartDownloader_Meters_Every_Physical_Probe_And_Chunk_Request_Against_Live_Kestrel()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);
        const int payloadBytes = 256 * 1024;
        server.Stats.ConfigureRangeFile("dl-a04", payloadBytes: payloadBytes, version: "v1", supportRange: true);

        using RecordingResourceGovernor governor = new(new LocalResourceGovernor([
            new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Source, "dl-source"), new PolicyRevision(1), MaxConcurrency: 2, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
        ]));

        string stagingDir = Path.Combine(Path.GetTempPath(), $"maguire_dl_unit_{Guid.NewGuid():N}");
        try
        {
            using MeteredMultipartDownloaderTransport transport = new(
                governor,
                new MeteredDownloaderOptions
                {
                    MaxChunkConcurrency = 2,
                    ChunkCount = 4,
                    MinimumSizeOfChunking = 32 * 1024,
                    StagingDirectory = stagingDir,
                    AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
                });

            Uri targetUri = new(server.BaseUri, "/api/range-file?key=dl-a04");
            RequestTarget target = new("dl-source", server.BaseUri, "scope-a", transportId: "downloader");
            RequestSpec spec = new("GET", targetUri, target, responseMode: ResponseMode.Stream);
            PreparedRequest prepared = new(spec, target, targetUri, spec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
            Maguire.Abstractions.Ports.TransportContext ctx = new(target, new WorkerIdentity(new WorkerId("w1"), 1));

            await using TransportResponse response = await transport.SendAsync(prepared, ctx, ct);
            await using Stream bodyStream = response.Body.TransferStream();
            using MemoryStream ms = new();
            await bodyStream.CopyToAsync(ms, ct);

            Assert.Equal(payloadBytes, ms.Length);
            // A04 P0: Every single physical request received by Kestrel MUST match governor HTTP permit acquisitions.
            Assert.Equal(server.Stats.TotalPhysicalRequests, transport.TotalPhysicalRequestsMetered);
            Assert.Equal(server.Stats.TotalPhysicalRequests, governor.HttpAcquisitions);
            Assert.True(server.Stats.TotalPhysicalRequests >= 4, $"Expected multipart requests >= 4, got {server.Stats.TotalPhysicalRequests}.");
            Assert.Equal(0, governor.ActiveHttpPermits);
            Assert.True(server.Stats.MaxObservedInFlight <= 2, $"Chunk concurrency exceeded governor ceiling: {server.Stats.MaxObservedInFlight}.");
        }
        finally
        {
            if (Directory.Exists(stagingDir))
            {
                Directory.Delete(stagingDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task PlaywrightTransport_Isolates_Contexts_Blocks_SSRF_And_Meters_Every_Subresource_A04()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);
        using RecordingResourceGovernor governor = new(new LocalResourceGovernor([
            new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Source, "pw-source"), new PolicyRevision(1), MaxConcurrency: 2, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
        ]));

        string originStr = server.BaseUri.GetLeftPart(UriPartial.Authority);
        FakePlaywrightProvider fakeProvider = new([
            new($"{originStr}/catalog", "GET", "document"),
            new($"{originStr}/assets/app.css", "GET", "stylesheet"),
            new($"{originStr}/assets/app.js", "GET", "script"),
            new($"{originStr}/api/prices.json", "GET", "xhr"),
            new("http://169.254.169.254/latest/meta-data", "GET", "xhr"), // SSRF metadata blocked!
            new("https://evil-cross-origin.invalid/leak", "GET", "image"), // Cross-origin blocked!
            new("file:///etc/passwd", "GET", "document"), // file:// blocked!
        ]);

        await using PlaywrightBrowserTransport transport = new(
            governor,
            new PlaywrightTransportOptions
            {
                AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
            },
            fakeProvider);

        Uri origin = server.BaseUri;
        Uri pageUri = new(server.BaseUri, "/catalog");

        RequestTarget targetA = new("pw-source", origin, "tenant-a-scope", sessionId: "sess-a", transportId: "playwright");
        RequestSpec specA = new("GET", pageUri, targetA, responseMode: ResponseMode.Buffer);
        PreparedRequest reqA = new(specA, targetA, pageUri, specA.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);

        await using TransportResponse respA = await transport.SendAsync(
            reqA,
            new Maguire.Abstractions.Ports.TransportContext(targetA, new WorkerIdentity(new WorkerId("w1"), 1), SessionId: "sess-a"),
            ct);

        Assert.Equal(200, respA.Metadata.StatusCode);
        // 4 valid same-origin requests metered; 3 unsafe requests blocked!
        Assert.Equal(4, transport.TotalMeteredSubrequests);
        Assert.Equal(4, governor.HttpAcquisitions);
        Assert.Equal(3, transport.TotalBlockedSubrequests);
        Assert.Equal(1, governor.BrowserStageAcquisitions);
        Assert.Equal(0, governor.ActiveHttpPermits);

        // Tenant B gets a completely distinct isolated browser context key
        RequestTarget targetB = new("pw-source", origin, "tenant-b-scope", sessionId: "sess-b", transportId: "playwright");
        RequestSpec specB = new("GET", pageUri, targetB, responseMode: ResponseMode.Buffer);
        PreparedRequest reqB = new(specB, targetB, pageUri, specB.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);

        await using TransportResponse respB = await transport.SendAsync(
            reqB,
            new Maguire.Abstractions.Ports.TransportContext(targetB, new WorkerIdentity(new WorkerId("w1"), 1), SessionId: "sess-b"),
            ct);

        string[] isolationKeys = fakeProvider.CreatedIsolationKeys.ToArray();
        Assert.Equal(2, isolationKeys.Length);
        Assert.NotEqual(isolationKeys[0], isolationKeys[1]);
    }

    [Fact]
    public async Task PlaywrightTransport_Throws_BrowserUnavailableException_When_Binary_Is_Missing()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        await using ChromiumPlaywrightBrowserProvider provider = new(new PlaywrightTransportOptions
        {
            ExecutablePath = Path.Combine(Path.GetTempPath(), $"missing-chromium-{Guid.NewGuid():N}"),
        });

        await using PlaywrightBrowserTransport transport = new(
            governor,
            new PlaywrightTransportOptions
            {
                AllowedLoopbackAuthorities = new HashSet<string>(["127.0.0.1:5000"], StringComparer.OrdinalIgnoreCase),
            },
            provider);

        Uri targetUri = new("http://127.0.0.1:5000/fixtures/html");
        RequestTarget target = new("pw-missing", new Uri("http://127.0.0.1:5000"), "scope-a", transportId: "playwright");
        RequestSpec spec = new("GET", targetUri, target);
        PreparedRequest req = new(spec, target, targetUri, spec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<BrowserUnavailableException>(() =>
            transport.SendAsync(req, new Maguire.Abstractions.Ports.TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)), ct).AsTask());
    }

    [Fact]
    public async Task MeteredMultipartDownloader_PostBody_Attributes_Real_Tenant_And_Hands_Off_PrimaryPermit_At_Concurrency_One()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);

        TenantId tenant = new("tenant-dl-real");
        SolutionId solution = new("sol-dl-real");
        SpiderId spider = new("spider-dl-real");
        RunId runId = new(77);

        List<HttpAdmissionRequest> observedAdmissions = [];
        using LocalResourceGovernor localGov = new([
            new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Tenant, tenant.Value), new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
            new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Spider, spider.Value), new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
        ]);
        using CapturingGovernor governor = new(localGov, observedAdmissions);
        InMemorySessionManager sessions = new();

        string stagingDir = Path.Combine(Path.GetTempPath(), $"maguire_dl_post_{Guid.NewGuid():N}");
        try
        {
            byte[]? capturedPostBytes = null;
            string? capturedContentType = null;
            using MeteredMultipartDownloaderTransport transport = new(
                governor,
                new MeteredDownloaderOptions
                {
                    StagingDirectory = stagingDir,
                    AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
                },
                innerHandlerFactory: () => new StubEchoHandler(async (req, token) =>
                {
                    capturedPostBytes = req.Content is null ? null : await req.Content.ReadAsByteArrayAsync(token).ConfigureAwait(false);
                    capturedContentType = req.Content?.Headers.ContentType?.MediaType;
                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new ByteArrayContent(Encoding.UTF8.GetBytes("{\"accepted\":true}")),
                    };
                }));

            RequestExecutor executor = new(
                governor,
                sessions,
                new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase) { ["downloader"] = transport });

            Uri postUri = new(server.BaseUri, "/api/echo-post");
            RequestTarget target = new("dl-post-src", server.BaseUri, tenant.Value, transportId: "downloader");
            byte[] payload = Encoding.UTF8.GetBytes("{\"hello\":\"downloader-post\"}");
            RequestSpec spec = new(
                "POST",
                postUri,
                target,
                body: RequestBodySpec.FromUtf8Json(payload),
                responseMode: ResponseMode.Buffer);

            RequestExecutionContext execCtx = new(
                tenant,
                solution,
                spider,
                new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
                runId,
                new GlobalTaskId(1),
                new AttemptEpoch(1),
                new WorkerIdentity(new WorkerId("w1"), 1));

            // MaxConcurrency = 1 must NOT self-deadlock when RequestExecutor invokes MeteredMultipartDownloaderTransport!
            await using TransportResponse response = await executor.ExecuteAsync(execCtx, spec, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Equal(200, response.Metadata.StatusCode);
            Assert.Equal(payload, capturedPostBytes);
            Assert.Equal("application/json", capturedContentType);
            Assert.Single(observedAdmissions);
            Assert.Equal(tenant, observedAdmissions[0].TenantId);
            Assert.Equal(solution, observedAdmissions[0].SolutionId);
            Assert.Equal(spider, observedAdmissions[0].SpiderId);
            Assert.Equal(runId, observedAdmissions[0].RunId);

            // Also verify non-GET bounded MaxResponseBytes enforcement without unbounded buffering.
            RequestExecutor tinyExecutor = new(
                governor,
                sessions,
                new Dictionary<string, ITransport>(StringComparer.OrdinalIgnoreCase) { ["downloader"] = transport },
                options: new RequestExecutorOptions { MaxResponseBytes = 8 });
            await Assert.ThrowsAsync<InvalidOperationException>(() => tinyExecutor.ExecuteAsync(execCtx, spec, ct).AsTask());
        }
        finally
        {
            if (Directory.Exists(stagingDir))
            {
                Directory.Delete(stagingDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task PlaywrightTransport_Rejects_302_Redirect_To_Metadata_SSRF_And_Ipv6_Ula()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        Uri origin = new("http://93.184.216.34:80", UriKind.Absolute);

        FakePlaywrightProvider redirectProvider = new(
            [],
            finalUriOverride: new Uri("http://169.254.169.254/latest/meta-data", UriKind.Absolute));

        await using PlaywrightBrowserTransport transport = new(
            governor,
            new PlaywrightTransportOptions { EnforceSsrfProtection = true },
            redirectProvider);

        Uri pageUri = new(origin, "/start");
        RequestTarget target = new("pw-redir", origin, "tenant-pw", transportId: "playwright");
        RequestSpec spec = new("GET", pageUri, target, responseMode: ResponseMode.Buffer);
        PreparedRequest req = new(spec, target, pageUri, spec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            transport.SendAsync(
                req,
                new Maguire.Abstractions.Ports.TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1), TenantId: new TenantId("tenant-pw")),
                ct).AsTask());

        Assert.True(transport.TotalBlockedSubrequests >= 1);

        // IPv6 ULA fc00::/7 must also be blocked on initial navigation.
        Uri ulaUri = new("http://[fd00::1]:80/admin", UriKind.Absolute);
        RequestTarget ulaTarget = new("pw-ula", new Uri("http://[fd00::1]:80"), "tenant-pw", transportId: "playwright");
        RequestSpec ulaSpec = new("GET", ulaUri, ulaTarget);
        PreparedRequest ulaReq = new(ulaSpec, ulaTarget, ulaUri, ulaSpec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            transport.SendAsync(ulaReq, new Maguire.Abstractions.Ports.TransportContext(ulaTarget, new WorkerIdentity(new WorkerId("w1"), 1)), ct).AsTask());
    }

    private sealed class CapturingGovernor(IResourceGovernor inner, List<HttpAdmissionRequest> captured) : IResourceGovernor, IDisposable
    {
        public ValueTask<IResourcePermit> AcquireHttpPermitAsync(HttpAdmissionRequest request, CancellationToken ct = default)
        {
            lock (captured)
            {
                captured.Add(request);
            }

            return inner.AcquireHttpPermitAsync(request, ct);
        }

        public ValueTask<IResourcePermit> AcquireStagePermitAsync(ResourceStageKind stage, ResourceScopeKey scope, long estimatedBytes = 0, CancellationToken ct = default) =>
            inner.AcquireStagePermitAsync(stage, scope, estimatedBytes, ct);
        public bool TryReserveBytes(ResourceScopeKey scope, long bytes, out IResourcePermit? permit) => inner.TryReserveBytes(scope, bytes, out permit);
        public ValueTask<IResourcePermit> AcquireBytesAsync(ResourceScopeKey scope, long bytes, CancellationToken ct = default) => inner.AcquireBytesAsync(scope, bytes, ct);
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) => inner.GetPolicySnapshotAsync(scope, ct);
        public ValueTask<ResourcePolicySnapshot> UpdatePolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) => inner.UpdatePolicyAsync(policy, ct);
        public void Dispose() { }
    }

    private sealed class RecordingResourceGovernor(IResourceGovernor inner) : IResourceGovernor, IDisposable
    {
        private int _httpAcquisitions;
        private int _browserStageAcquisitions;
        private int _activeHttpPermits;

        public int HttpAcquisitions => Volatile.Read(ref _httpAcquisitions);
        public int BrowserStageAcquisitions => Volatile.Read(ref _browserStageAcquisitions);
        public int ActiveHttpPermits => Volatile.Read(ref _activeHttpPermits);

        public async ValueTask<IResourcePermit> AcquireHttpPermitAsync(HttpAdmissionRequest request, CancellationToken ct = default)
        {
            IResourcePermit p = await inner.AcquireHttpPermitAsync(request, ct).ConfigureAwait(false);
            Interlocked.Increment(ref _httpAcquisitions);
            Interlocked.Increment(ref _activeHttpPermits);
            return new TrackingPermit(p, () => Interlocked.Decrement(ref _activeHttpPermits));
        }

        public async ValueTask<IResourcePermit> AcquireStagePermitAsync(ResourceStageKind stage, ResourceScopeKey scope, long estimatedBytes = 0, CancellationToken ct = default)
        {
            IResourcePermit p = await inner.AcquireStagePermitAsync(stage, scope, estimatedBytes, ct).ConfigureAwait(false);
            if (stage == ResourceStageKind.Browser)
            {
                Interlocked.Increment(ref _browserStageAcquisitions);
            }

            return p;
        }

        public bool TryReserveBytes(ResourceScopeKey scope, long bytes, out IResourcePermit? permit) =>
            inner.TryReserveBytes(scope, bytes, out permit);
        public ValueTask<IResourcePermit> AcquireBytesAsync(ResourceScopeKey scope, long bytes, CancellationToken ct = default) =>
            inner.AcquireBytesAsync(scope, bytes, ct);
        public ValueTask<ResourcePolicySnapshot?> GetPolicySnapshotAsync(ResourceScopeKey scope, CancellationToken ct = default) =>
            inner.GetPolicySnapshotAsync(scope, ct);
        public ValueTask<ResourcePolicySnapshot> UpdatePolicyAsync(ResourceQuotaPolicy policy, CancellationToken ct = default) =>
            inner.UpdatePolicyAsync(policy, ct);

        public void Dispose()
        {
            if (inner is IDisposable d)
            {
                d.Dispose();
            }
        }

        private sealed class TrackingPermit(IResourcePermit inner, Action onReleased) : IResourcePermit
        {
            private int _released;
            public long PermitId => inner.PermitId;
            public PolicyRevision PolicyRevision => inner.PolicyRevision;
            public ResourceStageKind Stage => inner.Stage;
            public long ReservedBytes => inner.ReservedBytes;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _released, 1) == 0)
                {
                    inner.Dispose();
                    onReleased();
                }
            }

            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _released, 1) == 0)
                {
                    await inner.DisposeAsync().ConfigureAwait(false);
                    onReleased();
                }
            }
        }
    }

    private sealed class StubEchoHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> handler) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            handler(request, cancellationToken);
    }

    private sealed class FakePlaywrightProvider(
        IReadOnlyList<(string Url, string Method, string ResourceType)> subrequests,
        Uri? finalUriOverride = null)
        : IPlaywrightBrowserProvider
    {
        public ConcurrentQueue<string> CreatedIsolationKeys { get; } = new();

        public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(string isolationKey, CancellationToken ct = default)
        {
            CreatedIsolationKeys.Enqueue(isolationKey);
            return ValueTask.FromResult<IPlaywrightBrowserSession>(new FakeSession(isolationKey, subrequests, finalUriOverride));
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class FakeSession(
            string isolationKey,
            IReadOnlyList<(string Url, string Method, string ResourceType)> subrequests,
            Uri? finalUriOverride)
            : IPlaywrightBrowserSession
        {
            public string IsolationKey { get; } = isolationKey;

            public async ValueTask<PlaywrightNavigationResult> NavigateAsync(
                Uri targetUri,
                IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
                Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
                TimeSpan timeout,
                CancellationToken ct = default)
            {
                // Run subrequests concurrently; each releases its permit when finished (matching page.RequestFinished).
                await Task.WhenAll(subrequests.Select(async sub =>
                {
                    PlaywrightRouteRequest req = new(sub.Url, sub.Method, sub.ResourceType, new Dictionary<string, string>());
                    PlaywrightRouteDecision decision = await routeInterceptor(req, ct).ConfigureAwait(false);
                    if (decision.Allowed && decision.Permit is not null)
                    {
                        try
                        {
                            await Task.Delay(10, ct).ConfigureAwait(false);
                        }
                        finally
                        {
                            await decision.Permit.DisposeAsync().ConfigureAwait(false);
                        }
                    }
                })).ConfigureAwait(false);

                byte[] html = System.Text.Encoding.UTF8.GetBytes($"<html><body>Isolated:{IsolationKey}</body></html>");
                return new PlaywrightNavigationResult(
                    200,
                    finalUriOverride ?? targetUri,
                    new Dictionary<string, IReadOnlyList<string>>(),
                    "text/html; charset=utf-8",
                    html);
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}
