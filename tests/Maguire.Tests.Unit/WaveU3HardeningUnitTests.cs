using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.IO.Hashing;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Runtime.Governance;
using Maguire.Storage.Local;
using Maguire.Transport.Downloader;
using Maguire.Transport.Playwright;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;
using EventId = Maguire.Abstractions.Identifiers.EventId;
using TransportContext = Maguire.Abstractions.Ports.TransportContext;

namespace Maguire.Tests.Unit;

public sealed class WaveU3HardeningUnitTests
{
    // -------------------------------------------------------------------------
    // 1. AssetEngine hardening tests (WP05)
    // -------------------------------------------------------------------------

    [Fact]
    public void AssetEngine_IsStrongETag_And_TryParseContentRange_Enforce_Strict_Rfc9110_Rules()
    {
        Assert.True(AssetEngine.IsStrongETag("\"abc-123\""));
        Assert.True(AssetEngine.IsStrongETag("  \"v1\"  "));
        Assert.False(AssetEngine.IsStrongETag(null));
        Assert.False(AssetEngine.IsStrongETag(""));
        Assert.True(AssetEngine.IsStrongETag("\"\""));
        Assert.False(AssetEngine.IsStrongETag("\""));
        Assert.False(AssetEngine.IsStrongETag("abc-123")); // unquoted must fail!
        Assert.False(AssetEngine.IsStrongETag("W/\"abc-123\"")); // weak ETag must fail!
        Assert.False(AssetEngine.IsStrongETag("w/\"abc-123\""));

        Assert.True(AssetEngine.TryParseContentRange("bytes 10-19/100", out long s, out long e, out long t));
        Assert.Equal(10, s);
        Assert.Equal(19, e);
        Assert.Equal(100, t);

        // '*' in Content-Range MUST be rejected!
        Assert.False(AssetEngine.TryParseContentRange("bytes */100", out _, out _, out _));
        Assert.False(AssetEngine.TryParseContentRange("bytes 10-19/*", out _, out _, out _));
        Assert.False(AssetEngine.TryParseContentRange("bytes 20-10/100", out _, out _, out _));
        Assert.False(AssetEngine.TryParseContentRange("bytes 0-100/100", out _, out _, out _));
    }

    [Fact]
    public async Task AssetEngine_Rejects_Compressed206_Splicing_And_Tampered_ChunkHashes_On_Resume()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = CreateTempDir("asset-resume");
        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "store") });
            InMemoryAssetCatalogStore catalog = new();
            using LocalResourceGovernor governor = new();
            byte[] fullPayload = Enumerable.Range(0, 64 * 1024).Select(static i => (byte)((i * 31) % 251)).ToArray();
            string strongEtag = "\"asset-v1-strong\"";

            int callCount = 0;
            StubAssetRequestExecutor executor = new((spec, _) =>
            {
                int n = Interlocked.Increment(ref callCount);
                Assert.True(spec.Headers.TryGetValue("Accept-Encoding", out IReadOnlyList<string>? enc) &&
                            enc.Contains("identity", StringComparer.OrdinalIgnoreCase));

                if (n == 1 && spec.Headers.ContainsKey("Range"))
                {
                    // Return compressed 206 -> MUST be rejected and cause full restart from 0!
                    return ValueTask.FromResult(MakeTransportResponse(
                        206,
                        spec.RequestUri,
                        fullPayload[4096..],
                        new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                        {
                            ["ETag"] = [strongEtag],
                            ["Content-Range"] = [$"bytes 4096-{fullPayload.Length - 1}/{fullPayload.Length}"],
                            ["Content-Encoding"] = ["gzip"],
                        }));
                }

                return ValueTask.FromResult(MakeTransportResponse(
                    200,
                    spec.RequestUri,
                    fullPayload,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["ETag"] = [strongEtag],
                    }));
            });

            AssetEngine engine = new(
                executor,
                store,
                catalog,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(tempDir, "staging"),
                    StreamChunkSizeBytes = 4096,
                    CheckpointFlushIntervalBytes = 4096,
                    EnforceSsrfProtection = false,
                });

            TenantId tenant = new("tenant-a");
            string assetKey = "resume-asset-1";
            // Seed a valid partial staging file + checkpoint with tampered chunk hash to test BOTH chunkHash verification and compressed 206.
            string stagingDir = Path.Combine(tempDir, "staging");
            string stagingFile = ComputeStagingPartPath(stagingDir, tenant, assetKey);
            Directory.CreateDirectory(Path.GetDirectoryName(stagingFile)!);
            await File.WriteAllBytesAsync(stagingFile, fullPayload[..4096], ct);

            // 1. Tampered chunkHash -> must restart cleanly from 0 (not send Range) and commit intact payload!
            await catalog.SaveCheckpointAsync(
                new AssetDownloadCheckpoint(
                    assetKey,
                    tenant,
                    new Uri("https://cdn.example.invalid/file.bin"),
                    "scope-a",
                    strongEtag,
                    fullPayload.Length,
                    4096,
                    ["0:4096:0000000000000000000000000000000000000000000000000000000000000000"],
                    DateTimeOffset.UtcNow,
                    Version: 1),
                ct);

            AssetDownloadResult r1 = await engine.DownloadAndCommitAsync(BuildAssetRequest(tenant, assetKey, "https://cdn.example.invalid/file.bin"), ct);
            Assert.False(r1.ResumedFromCheckpoint);
            Assert.Equal(AssetId.FromHashBytes(SHA256.HashData(fullPayload)), r1.ObjectRecord.Digest);

            // 2. Valid chunkHash + compressed 206 response -> must reject compressed 206 splicing and restart cleanly!
            callCount = 0;
            string assetKey2 = "resume-asset-2";
            string stagingFile2 = ComputeStagingPartPath(stagingDir, tenant, assetKey2);
            Directory.CreateDirectory(Path.GetDirectoryName(stagingFile2)!);
            await File.WriteAllBytesAsync(stagingFile2, fullPayload[..4096], ct);
            string validChunkHash = $"0:4096:{Convert.ToHexStringLower(SHA256.HashData(fullPayload[..4096]))}";
            await catalog.SaveCheckpointAsync(
                new AssetDownloadCheckpoint(
                    assetKey2,
                    tenant,
                    new Uri("https://cdn.example.invalid/file2.bin"),
                    "scope-a",
                    strongEtag,
                    fullPayload.Length,
                    4096,
                    [validChunkHash],
                    DateTimeOffset.UtcNow,
                    Version: 1),
                ct);

            AssetDownloadResult r2 = await engine.DownloadAndCommitAsync(BuildAssetRequest(tenant, assetKey2, "https://cdn.example.invalid/file2.bin"), ct);
            Assert.Equal(2, callCount); // 1st attempt got compressed 206 -> rejected; 2nd attempt restarted full 200 OK!
            Assert.False(r2.ResumedFromCheckpoint);
            Assert.Equal(AssetId.FromHashBytes(SHA256.HashData(fullPayload)), r2.ObjectRecord.Digest);
        }
        finally
        {
            TryDeleteDir(tempDir);
        }
    }

    [Fact]
    public async Task AssetEngine_NeverSwallowsCheckpointExceptions_EnforcesCas_Handles304NonResurrection_BlocksSsrfRedirect_AndReleasesPermitsEarly()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = CreateTempDir("asset-sec");
        try
        {
            // A. Monotonic checkpoint CAS version rejection
            InMemoryAssetCatalogStore casCatalog = new();
            TenantId tenant = new("tenant-cas");
            AssetDownloadCheckpoint cp1 = new("k1", tenant, new Uri("https://cdn.example.invalid/a"), "s", "\"e1\"", 100, 10, [], DateTimeOffset.UtcNow, Version: 1);
            Assert.True(await casCatalog.TrySaveCheckpointAsync(cp1, ct));
            AssetDownloadCheckpoint stale = cp1 with { FlushedBytes = 20, Version = 1 };
            Assert.False(await casCatalog.TrySaveCheckpointAsync(stale, ct));
            await Assert.ThrowsAsync<InvalidOperationException>(() => casCatalog.SaveCheckpointAsync(stale, ct).AsTask());

            // B. Checkpoint save exception is NEVER swallowed
            LocalObjectStore store = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "store") });
            using LocalResourceGovernor governor = new();
            ThrowingCheckpointCatalogStore throwingCatalog = new();
            byte[] payload = new byte[16 * 1024];
            RandomNumberGenerator.Fill(payload);
            StubAssetRequestExecutor okExecutor = new((spec, _) => ValueTask.FromResult(MakeTransportResponse(
                200,
                spec.RequestUri,
                payload,
                new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase) { ["ETag"] = ["\"etag-ok\""] })));

            AssetEngine throwingEngine = new(
                okExecutor,
                store,
                throwingCatalog,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(tempDir, "staging-throw"),
                    StreamChunkSizeBytes = 4096,
                    CheckpointFlushIntervalBytes = 4096,
                    EnforceSsrfProtection = false,
                });

            await Assert.ThrowsAsync<IOException>(() =>
                throwingEngine.DownloadAndCommitAsync(BuildAssetRequest(tenant, "throw-cp", "https://cdn.example.invalid/cp"), ct).AsTask());

            // C. 304 Not Modified must NOT resurrect GC-deleted CAS objects (falls back to unconditional GET!)
            InMemoryAssetCatalogStore catalog304 = new();
            AssetId expectedDigest = AssetId.FromHashBytes(SHA256.HashData(payload));
            int reqs304 = 0;
            StubAssetRequestExecutor executor304 = new((spec, _) =>
            {
                int n = Interlocked.Increment(ref reqs304);
                if (n == 1)
                {
                    return ValueTask.FromResult(MakeTransportResponse(
                        304,
                        spec.RequestUri,
                        [],
                        new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase) { ["ETag"] = ["\"etag-304\""] }));
                }

                return ValueTask.FromResult(MakeTransportResponse(
                    200,
                    spec.RequestUri,
                    payload,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase) { ["ETag"] = ["\"etag-304\""] }));
            });

            // Notice: catalog has NO object (GC deleted!), so 304 MUST fall back to unconditional GET and succeed.
            AssetEngine engine304 = new(
                executor304,
                store,
                catalog304,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(tempDir, "staging-304"),
                    EnforceSsrfProtection = false,
                });
            AssetDownloadResult r304 = await engine304.DownloadAndCommitAsync(
                BuildAssetRequest(tenant, "asset-304", "https://cdn.example.invalid/304", expectedDigest),
                ct);
            Assert.Equal(2, reqs304);
            Assert.Equal(expectedDigest, r304.ObjectRecord.Digest);

            // D. Hop-by-hop SSRF redirect block (302 -> 169.254.169.254)
            StubAssetRequestExecutor ssrfRedirectExecutor = new((spec, _) => ValueTask.FromResult(MakeTransportResponse(
                302,
                spec.RequestUri,
                [],
                new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Location"] = ["http://169.254.169.254/latest/meta-data/"],
                })));
            AssetEngine ssrfEngine = new(
                ssrfRedirectExecutor,
                store,
                catalog304,
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(tempDir, "staging-ssrf"),
                    EnforceSsrfProtection = true,
                });
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                ssrfEngine.DownloadAndCommitAsync(BuildAssetRequest(tenant, "asset-ssrf", "http://93.184.216.34/start"), ct).AsTask());

            // E. HTTP response / permit is disposed BEFORE IObjectStore.PutAsync runs!
            int responseDisposed = 0;
            bool wasDisposedBeforePut = false;
            SpyPutObjectStore spyStore = new(store, () => wasDisposedBeforePut = Volatile.Read(ref responseDisposed) == 1);
            StubAssetRequestExecutor trackingExecutor = new((spec, _) => ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    200,
                    spec.RequestUri,
                    new Dictionary<string, IReadOnlyList<string>>(),
                    "application/octet-stream",
                    payload.Length,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                ResponseBody.FromStream(new MemoryStream(payload), payload.Length, _ => Interlocked.Exchange(ref responseDisposed, 1)))));

            AssetEngine permitEngine = new(
                trackingExecutor,
                spyStore,
                new InMemoryAssetCatalogStore(),
                governor,
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(tempDir, "staging-permit"),
                    EnforceSsrfProtection = false,
                });
            await permitEngine.DownloadAndCommitAsync(BuildAssetRequest(tenant, "asset-permit", "https://cdn.example.invalid/permit"), ct);
            Assert.True(wasDisposedBeforePut, "HTTP response/permits must be released PRIOR to IObjectStore.PutAsync/DB commit.");
        }
        finally
        {
            TryDeleteDir(tempDir);
        }
    }

    // -------------------------------------------------------------------------
    // 2. LocalObjectStore hardening tests (WP05)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task LocalObjectStore_Rejects_ReparsePoint_WindowsReservedNames_EnforcesBijectiveEscaping_AndO1QuotaTracking()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = CreateTempDir("local-obj");
        string outsideDir = CreateTempDir("local-obj-outside");
        try
        {
            LocalObjectStore store = new(new LocalObjectStoreOptions
            {
                RootDirectory = tempDir,
                MaxDiskUsageBytes = 100_000,
            });

            // 1. Windows reserved device names rejected
            foreach (string badName in new[] { "CON", "PRN", "AUX", "NUL", "COM1", "LPT9", "con.txt" })
            {
                using MemoryStream ms = new("x"u8.ToArray());
                await Assert.ThrowsAnyAsync<Exception>(() => store.PutAsync("assets", $"t1/{badName}", ms, ct: ct).AsTask());
            }

            // 2. Bijective collision-free escaping (TenantA vs tenanta MUST NOT collide even on case-insensitive Windows NTFS!)
            byte[] dataUpper = "UPPER-TENANT-PAYLOAD"u8.ToArray();
            byte[] dataLower = "lower-tenant-payload"u8.ToArray();
            using (MemoryStream msUpper = new(dataUpper))
            {
                await store.PutAsync("assets", "TenantA/items/Item1.bin", msUpper, ct: ct);
            }

            using (MemoryStream msLower = new(dataLower))
            {
                await store.PutAsync("assets", "tenanta/items/item1.bin", msLower, ct: ct);
            }

            byte[] readUpper = new byte[dataUpper.Length];
            byte[] readLower = new byte[dataLower.Length];
            Assert.Equal(dataUpper.Length, await store.GetRangeAsync("assets", "TenantA/items/Item1.bin", 0, readUpper, ct));
            Assert.Equal(dataLower.Length, await store.GetRangeAsync("assets", "tenanta/items/item1.bin", 0, readLower, ct));
            Assert.Equal(dataUpper, readUpper);
            Assert.Equal(dataLower, readLower);

            // 3. Symlink/junction reparse-point rejection
            string bucketDir = Path.Combine(tempDir, ObjectStoreKeyUtility.EscapeFilesystemSegmentBijective("reparse-bucket"));
            Directory.CreateDirectory(bucketDir);
            string junctionSegment = Path.Combine(bucketDir, ObjectStoreKeyUtility.EscapeFilesystemSegmentBijective("evil"));
            CreateDirectoryReparsePoint(junctionSegment, outsideDir);

            using (MemoryStream msEvil = new("escape"u8.ToArray()))
            {
                await Assert.ThrowsAnyAsync<Exception>(() => store.PutAsync("reparse-bucket", "evil/payload.bin", msEvil, ct: ct).AsTask());
            }

            Assert.Empty(Directory.GetFiles(outsideDir));

            // 4. Incremental O(1) quota tracking across 30 puts + overwrites + deletes + strict ceiling enforcement
            byte[] chunk = new byte[2000];
            for (int i = 0; i < 30; i++)
            {
                using MemoryStream ms = new(chunk);
                await store.PutAsync("quota-b", $"k-{i}.bin", ms, ct: ct);
            }

            // Delete 15 objects -> space is immediately reclaimed in tracked counter
            for (int i = 0; i < 15; i++)
            {
                Assert.True(await store.DeleteAsync("quota-b", $"k-{i}.bin", ct));
            }

            // Writing an object larger than remaining ceiling fails cleanly
            using (MemoryStream tooBig = new(new byte[95_000]))
            {
                await Assert.ThrowsAnyAsync<IOException>(() => store.PutAsync("quota-b", "too-big.bin", tooBig, ct: ct).AsTask());
            }
        }
        finally
        {
            TryDeleteDir(tempDir);
            TryDeleteDir(outsideDir);
        }
    }

    // -------------------------------------------------------------------------
    // 3. MeteredMultipartDownloaderTransport hardening tests (WP05)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task MeteredMultipartDownloader_Enforces_MaxResponseBytes_IdentityEncoding_StrongETagLock_AndSsrfRedirectStripping()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = CreateTempDir("dl-hardening");
        int rangeSliceCalls = 0;
        string? redirectAuthObserved = null;
        string? redirectCookieObserved = null;

        await using WebApplication app = await StartLoopbackHttpAppAsync(ctx =>
        {
            string path = ctx.Request.Path.Value ?? "/";
            if (path == "/oversized")
            {
                ctx.Response.StatusCode = 200;
                ctx.Response.Headers["Accept-Ranges"] = "bytes";
                ctx.Response.Headers.ETag = "\"fixed-etag\"";
                return ctx.Response.Body.WriteAsync(new byte[32 * 1024]).AsTask();
            }

            if (path == "/gzip")
            {
                ctx.Response.StatusCode = 200;
                ctx.Response.Headers["Content-Encoding"] = "gzip";
                ctx.Response.ContentLength = 16;
                return ctx.Response.Body.WriteAsync(new byte[16]).AsTask();
            }

            if (path == "/etag-rotate")
            {
                int n = Interlocked.Increment(ref rangeSliceCalls);
                byte[] total = new byte[128 * 1024];
                if (HttpMethods.IsHead(ctx.Request.Method))
                {
                    ctx.Response.StatusCode = 200;
                    ctx.Response.Headers["Accept-Ranges"] = "bytes";
                    ctx.Response.Headers.ETag = "\"v1\"";
                    ctx.Response.ContentLength = total.Length;
                    return Task.CompletedTask;
                }

                string? range = ctx.Request.Headers.Range.FirstOrDefault();
                if (!string.IsNullOrEmpty(range) && range.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
                {
                    string[] parts = range["bytes=".Length..].Split('-');
                    int start = int.Parse(parts[0], CultureInfo.InvariantCulture);
                    int end = int.Parse(parts[1], CultureInfo.InvariantCulture);
                    ctx.Response.StatusCode = 206;
                    ctx.Response.Headers["Content-Range"] = $"bytes {start}-{end}/{total.Length}";
                    // Rotate ETag on later chunk -> must abort immediately!
                    ctx.Response.Headers.ETag = n >= 3 ? "\"v2-rotated\"" : "\"v1\"";
                    ctx.Response.ContentLength = end - start + 1;
                    return ctx.Response.Body.WriteAsync(total.AsMemory(start, end - start + 1)).AsTask();
                }

                ctx.Response.StatusCode = 200;
                ctx.Response.Headers.ETag = "\"v1\"";
                ctx.Response.ContentLength = total.Length;
                return ctx.Response.Body.WriteAsync(total).AsTask();
            }

            if (path == "/redirect-start")
            {
                ctx.Response.StatusCode = 302;
                ctx.Response.Headers.Location = "/redirect-target";
                return Task.CompletedTask;
            }

            if (path == "/redirect-ssrf")
            {
                ctx.Response.StatusCode = 302;
                ctx.Response.Headers.Location = "http://169.254.169.254/latest/meta-data/";
                return Task.CompletedTask;
            }

            if (path == "/redirect-target")
            {
                redirectAuthObserved = ctx.Request.Headers.Authorization.FirstOrDefault();
                redirectCookieObserved = ctx.Request.Headers.Cookie.FirstOrDefault();
                ctx.Response.StatusCode = 200;
                ctx.Response.Headers.ETag = "\"ok\"";
                return ctx.Response.WriteAsync("redirected-ok");
            }

            ctx.Response.StatusCode = 404;
            return Task.CompletedTask;
        });

        try
        {
            Uri baseUri = GetServerUri(app);
            using LocalResourceGovernor governor = new();
            using MeteredMultipartDownloaderTransport downloader = new(
                governor,
                new MeteredDownloaderOptions
                {
                    StagingDirectory = tempDir,
                    ChunkCount = 4,
                    MinimumSizeOfChunking = 16 * 1024,
                    EnforceSsrfProtection = true,
                    AllowedLoopbackAuthorities = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { $"{baseUri.Host}:{baseUri.Port}" },
                });

            RequestTarget dlTarget = new("dl-src", baseUri, "scope-dl", transportId: "downloader");
            TransportContext MakeCtx(long maxBytes) => new(
                dlTarget,
                new WorkerIdentity(new WorkerId("dl-w1"), 1),
                MaxResponseBytes: maxBytes);

            PreparedRequest MakeReq(string rel, Dictionary<string, IReadOnlyList<string>>? headers = null)
            {
                Uri uri = new(baseUri, rel);
                RequestSpec spec = new("GET", uri, dlTarget, headers: headers, responseMode: ResponseMode.Stream);
                return new PreparedRequest(spec, dlTarget, uri, headers ?? new Dictionary<string, IReadOnlyList<string>>(), RequestBodySpec.Empty, DateTimeOffset.UtcNow);
            }

            // 1. Streaming MaxResponseBytes aborts BEFORE full oversized payload writes!
            await Assert.ThrowsAnyAsync<Exception>(() => downloader.SendAsync(MakeReq("/oversized"), MakeCtx(4096), ct).AsTask());

            // 2. Non-identity Content-Encoding rejected!
            await Assert.ThrowsAnyAsync<Exception>(() => downloader.SendAsync(MakeReq("/gzip"), MakeCtx(1024 * 1024), ct).AsTask());

            // 3. ETag rotation across 206 slices aborts!
            await Assert.ThrowsAnyAsync<Exception>(() => downloader.SendAsync(MakeReq("/etag-rotate"), MakeCtx(1024 * 1024), ct).AsTask());

            // 4. SSRF redirect to metadata IP blocked!
            await Assert.ThrowsAnyAsync<UnauthorizedAccessException>(() => downloader.SendAsync(MakeReq("/redirect-ssrf"), MakeCtx(1024 * 1024), ct).AsTask());

            // 5. Redirect strips Authorization & Cookie headers cleanly!
            Dictionary<string, IReadOnlyList<string>> authHeaders = new(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = ["Bearer secret-tok"],
                ["Cookie"] = ["sid=abc"],
            };
            await using TransportResponse resp = await downloader.SendAsync(MakeReq("/redirect-start", authHeaders), MakeCtx(1024 * 1024), ct);
            Assert.Equal(200, resp.Metadata.StatusCode);
            Assert.Null(redirectAuthObserved);
            Assert.Null(redirectCookieObserved);
        }
        finally
        {
            TryDeleteDir(tempDir);
        }
    }

    // -------------------------------------------------------------------------
    // 4. PlaywrightEgressProxy & PlaywrightBrowserTransport hardening tests (WP05)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task PlaywrightEgressProxy_Enforces_PerContextSentinel_Auth_Smuggling_MultiLocation_DnsRebinding_AndConnectAbort()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // 1. Per-context proxy sentinel on Chromium launch options & browser availability probe
        var launchOpts = ChromiumPlaywrightBrowserProvider.BuildChromiumLaunchOptions(new PlaywrightTransportOptions());
        Assert.NotNull(launchOpts.Proxy);
        Assert.Equal("per-context", launchOpts.Proxy!.Server);
        Assert.True(launchOpts.ChromiumSandbox);

        await using ChromiumPlaywrightBrowserProvider probeProvider = new(new PlaywrightTransportOptions
        {
            ExecutablePath = Path.Combine(Path.GetTempPath(), $"maguire-missing-browser-{Guid.NewGuid():N}.exe"),
        });
        BrowserAvailabilityProbeResult probe = await probeProvider.ProbeBrowserAvailabilityAsync(ct);
        Assert.False(probe.IsAvailable);
        Assert.Contains("playwright install", probe.Reason, StringComparison.OrdinalIgnoreCase);

        // Start a raw TCP sink server for CONNECT tunnel abort testing + HTTP server for multi-Location test
        using TcpListener tunnelTarget = new(IPAddress.Loopback, 0);
        tunnelTarget.Start();
        int tunnelPort = ((IPEndPoint)tunnelTarget.LocalEndpoint).Port;
        Task<TcpClient> acceptTargetTask = tunnelTarget.AcceptTcpClientAsync(ct).AsTask();

        await using WebApplication multiLocApp = await StartLoopbackHttpAppAsync(ctx =>
        {
            ctx.Response.StatusCode = 302;
            ctx.Response.Headers.Append("Location", "http://127.0.0.1/a");
            ctx.Response.Headers.Append("Location", "http://127.0.0.1/b");
            return Task.CompletedTask;
        });
        Uri multiLocUri = GetServerUri(multiLocApp);

        // Injectable DNS resolver returning blocked metadata IP for "rebind.test"
        using LocalResourceGovernor governor = new();
        await using PlaywrightEgressProxy proxy = new(
            governor,
            dnsResolver: (host, _) =>
            {
                if (host.Equals("rebind.test", StringComparison.OrdinalIgnoreCase))
                {
                    return ValueTask.FromResult<IPAddress[]>([IPAddress.Parse("169.254.169.254")]);
                }

                return ValueTask.FromResult<IPAddress[]>([IPAddress.Loopback]);
            });

        HashSet<string> allowLoopback = new(StringComparer.OrdinalIgnoreCase)
        {
            $"127.0.0.1:{tunnelPort}",
            $"127.0.0.1:{multiLocUri.Port}",
        };
        PlaywrightProxySessionPolicy policy = new(
            new RequestTarget("pw-src", allowedOrigin: null, "scope-pw", transportId: "playwright"),
            new WorkerIdentity(new WorkerId("pw-w1"), 1),
            new TenantId("t-pw"),
            new SolutionId("s-pw"),
            new SpiderId("sp-pw"),
            new RunId(1),
            allowLoopback,
            EnforceSsrfProtection: true);

        using PlaywrightProxySessionLease lease = proxy.RegisterSession(policy);
        string basicAuth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{lease.Username}:{lease.Password}"));

        // 2. Missing Proxy-Authorization -> 407
        string resp407 = await SendRawProxyRequestAsync(proxy.ProxyUri, $"GET http://127.0.0.1:{multiLocUri.Port}/ HTTP/1.1\r\nHost: 127.0.0.1:{multiLocUri.Port}\r\n\r\n", ct);
        Assert.StartsWith("HTTP/1.1 407", resp407, StringComparison.Ordinal);

        // 3. Smuggling: Transfer-Encoding -> 501; conflicting Content-Length -> 400
        string resp501 = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{multiLocUri.Port}/ HTTP/1.1\r\nHost: 127.0.0.1:{multiLocUri.Port}\r\nProxy-Authorization: Basic {basicAuth}\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            ct);
        Assert.StartsWith("HTTP/1.1 501", resp501, StringComparison.Ordinal);

        string resp400 = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"POST http://127.0.0.1:{multiLocUri.Port}/ HTTP/1.1\r\nHost: 127.0.0.1:{multiLocUri.Port}\r\nProxy-Authorization: Basic {basicAuth}\r\nContent-Length: 4\r\nContent-Length: 8\r\n\r\ntest",
            ct);
        Assert.StartsWith("HTTP/1.1 400", resp400, StringComparison.Ordinal);

        // 4. Multi-Location redirect -> blocked (403)
        string respMultiLoc = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://127.0.0.1:{multiLocUri.Port}/multi HTTP/1.1\r\nHost: 127.0.0.1:{multiLocUri.Port}\r\nProxy-Authorization: Basic {basicAuth}\r\n\r\n",
            ct);
        Assert.StartsWith("HTTP/1.1 403", respMultiLoc, StringComparison.Ordinal);

        // 5. DNS rebinding to 169.254.169.254 -> blocked (403)
        string respRebind = await SendRawProxyRequestAsync(
            proxy.ProxyUri,
            $"GET http://rebind.test/secret HTTP/1.1\r\nHost: rebind.test\r\nProxy-Authorization: Basic {basicAuth}\r\n\r\n",
            ct);
        Assert.StartsWith("HTTP/1.1 403", respRebind, StringComparison.Ordinal);

        // 6. Active CONNECT tunnel aborted immediately upon lease.Dispose()!
        using TcpClient connectClient = new();
        await connectClient.ConnectAsync(IPAddress.Loopback, proxy.ProxyUri.Port, ct);
        NetworkStream proxyStream = connectClient.GetStream();
        byte[] connectReq = Encoding.ASCII.GetBytes(
            $"CONNECT 127.0.0.1:{tunnelPort} HTTP/1.1\r\nHost: 127.0.0.1:{tunnelPort}\r\nProxy-Authorization: Basic {basicAuth}\r\n\r\n");
        await proxyStream.WriteAsync(connectReq, ct);

        byte[] statusBuf = new byte[128];
        int statusRead = await proxyStream.ReadAsync(statusBuf, ct);
        string connectStatus = Encoding.ASCII.GetString(statusBuf, 0, statusRead);
        Assert.StartsWith("HTTP/1.1 200", connectStatus, StringComparison.Ordinal);

        using TcpClient acceptedServer = await acceptTargetTask.WaitAsync(TimeSpan.FromSeconds(5), ct);
        // Dispose lease while CONNECT tunnel is open -> tunnel must close promptly!
        lease.Dispose();

        byte[] eofBuf = new byte[16];
        int afterDisposeRead = await proxyStream.ReadAsync(eofBuf, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(0, afterDisposeRead);
    }

    [Fact]
    public async Task U3_01_PlaywrightBrowserTransport_And_EgressProxy_DoNotDoubleMeter_OrDeadlock_Under_MaxConcurrency1_Rps1()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        int upstreamHits = 0;
        await using WebApplication targetApp = await StartLoopbackHttpAppAsync(async ctx =>
        {
            Interlocked.Increment(ref upstreamHits);
            ctx.Response.StatusCode = 200;
            ctx.Response.ContentType = "text/html";
            await ctx.Response.WriteAsync("<html><body>ok-u3-01</body></html>");
        });
        Uri targetUri = GetServerUri(targetApp);
        TenantId tenant = new("t-pw-u301");
        RequestTarget target = new("src-pw-u301", targetUri, "scope-u301", transportId: "playwright");

        // Configure STRICT MaxConcurrency = 1 AND MaxRequestsPerSecond = 1 across Tenant & Source!
        using LocalResourceGovernor governor = new();
        ResourceScopeKey tenantScope = new(ResourceScopeKind.Tenant, tenant.Value);
        ResourceScopeKey sourceScope = new(ResourceScopeKind.Source, target.SourceId);
        await governor.UpdatePolicyAsync(new ResourceQuotaPolicy(tenantScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: 1, MaxBufferedBytes: null), ct);
        await governor.UpdatePolicyAsync(new ResourceQuotaPolicy(sourceScope, new PolicyRevision(1), MaxConcurrency: 1, MaxRequestsPerSecond: 1, MaxBufferedBytes: null), ct);

        ProxiedFakeBrowserProvider fakeProvider = new();
        await using PlaywrightBrowserTransport transport = new(
            governor,
            new PlaywrightTransportOptions
            {
                EnforceSsrfProtection = true,
                AllowedLoopbackAuthorities = new HashSet<string>(StringComparer.OrdinalIgnoreCase) { $"{targetUri.Host}:{targetUri.Port}" },
            },
            fakeProvider);

        // Case A: RequestExecutor pre-acquires the ONLY MaxConcurrency=1 permit and hands it via TryTakePreAcquiredPrimaryPermit.
        // Both EvaluateAndMeterRouteAsync AND PlaywrightEgressProxy run on this navigation — MUST NOT deadlock or charge a 2nd token!
        IResourcePermit? preAcquired = await governor.AcquireHttpPermitAsync(
            new HttpAdmissionRequest(
                tenant,
                new SolutionId("sol-u301"),
                new SpiderId("sp-u301"),
                new RunId(1),
                target,
                new WorkerIdentity(new WorkerId("pw-w1"), 1),
                EstimatedResponseBytes: 0,
                ConsumeRateToken: true),
            ct);
        int takenCount = 0;
        IResourcePermit? TryTakePrimary()
        {
            if (Interlocked.Exchange(ref takenCount, 1) == 0)
            {
                IResourcePermit? p = preAcquired;
                preAcquired = null;
                return p;
            }

            return null;
        }

        RequestSpec spec = new("GET", targetUri, target, responseMode: ResponseMode.Buffer);
        PreparedRequest prepared = new(spec, target, targetUri, new Dictionary<string, IReadOnlyList<string>>(), RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        TransportContext ctxA = new(
            target,
            new WorkerIdentity(new WorkerId("pw-w1"), 1),
            TenantId: tenant,
            SolutionId: new SolutionId("sol-u301"),
            SpiderId: new SpiderId("sp-u301"),
            RunId: new RunId(1),
            TryTakePreAcquiredPrimaryPermit: TryTakePrimary);

        try
        {
            await using TransportResponse respA = await transport.SendAsync(prepared, ctxA, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
            Assert.Equal(200, respA.Metadata.StatusCode);
            Assert.Equal(1, takenCount);
            Assert.Equal(1, upstreamHits);
            Assert.Equal(1, transport.TotalMeteredSubrequests);
            Assert.Equal(0, (await governor.GetPolicySnapshotAsync(tenantScope, ct))!.CurrentInFlight);
            Assert.Equal(0, (await governor.GetPolicySnapshotAsync(sourceScope, ct))!.CurrentInFlight);
        }
        finally
        {
            if (preAcquired is not null)
            {
                await preAcquired.DisposeAsync();
            }
        }

        // Wait 1.1s for the single 1 RPS token to refill, then test Case B (direct metering with NO pre-acquired permit):
        // Under MaxConcurrency = 1, MaxRequestsPerSecond = 1, MUST charge strictly 1 permit + 1 rate token without self-deadlock!
        await Task.Delay(TimeSpan.FromMilliseconds(1100), ct);
        TransportContext ctxB = new(
            target,
            new WorkerIdentity(new WorkerId("pw-w1"), 1),
            TenantId: tenant,
            SolutionId: new SolutionId("sol-u301"),
            SpiderId: new SpiderId("sp-u301"),
            RunId: new RunId(1));

        await using TransportResponse respB = await transport.SendAsync(prepared, ctxB, ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(200, respB.Metadata.StatusCode);
        Assert.Equal(2, upstreamHits);
        Assert.Equal(2, transport.TotalMeteredSubrequests);
        Assert.Equal(0, (await governor.GetPolicySnapshotAsync(tenantScope, ct))!.CurrentInFlight);
        Assert.Equal(0, (await governor.GetPolicySnapshotAsync(sourceScope, ct))!.CurrentInFlight);
    }

    [Fact]
    public async Task U3_02_L3TaskLayouts_Rejects_Int32Overflow_And_OversizedInnerCounts_BeforeAllocating()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        TaskSpec baseSpec = BuildSampleTaskSpec("us-east", "SKU-U302");

        // 1. PackedSpecPage V2 int32 overflow mutations (count = 0x4000_0000, 0x3FFF_FFFF, 0x2000_0000; sharedTemplateLen = int.MaxValue - 2)
        using MemoryStream packedMs = new();
        await L3SegmentWriter.WritePackedSpecAsync(
            new SegmentId(601),
            0,
            [baseSpec],
            packedMs,
            new RunId(1),
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = false },
            ct);
        byte[] packedBytes = packedMs.ToArray();
        int pageOffset = L3SegmentFormat.SegmentHeaderSize;
        int payloadStart = pageOffset + L3SegmentFormat.PageHeaderSize;
        int storedLen = BinaryPrimitives.ReadInt32LittleEndian(packedBytes.AsSpan(pageOffset + 24, 4));
        int sharedTemplateLen = BinaryPrimitives.ReadInt32LittleEndian(packedBytes.AsSpan(payloadStart + 5, 4));
        int countOffset = payloadStart + 9 + sharedTemplateLen;

        foreach (int maliciousCount in new[] { 0x4000_0000, 0x3FFF_FFFF, 0x2000_0000, -1 })
        {
            byte[] mutated = (byte[])packedBytes.Clone();
            BinaryPrimitives.WriteInt32LittleEndian(mutated.AsSpan(countOffset, 4), maliciousCount);
            RecomputeRawPageCrc(mutated, pageOffset, storedLen);

            L3SegmentReader r = await L3SegmentReader.OpenAsync(new StreamByteRangeSource(new MemoryStream(mutated)), verifyFullSegmentDigest: false, ct);
            await Assert.ThrowsAsync<InvalidDataException>(() => r.ReadTaskAtAsync(0, ct).AsTask());
        }

        // sharedTemplateLen overflow (templateOffset + sharedTemplateLen + 4 wraps negative in int32!)
        {
            byte[] mutated = (byte[])packedBytes.Clone();
            BinaryPrimitives.WriteInt32LittleEndian(mutated.AsSpan(payloadStart + 5, 4), int.MaxValue - 2);
            RecomputeRawPageCrc(mutated, pageOffset, storedLen);

            L3SegmentReader r = await L3SegmentReader.OpenAsync(new StreamByteRangeSource(new MemoryStream(mutated)), verifyFullSegmentDigest: false, ct);
            await Assert.ThrowsAsync<InvalidDataException>(() => r.ReadTaskAtAsync(0, ct).AsTask());
        }

        // 2. Inner RequestSpec headerCount, valCount, FormUrlEncoded count, and negative string length -> InvalidDataException BEFORE allocating!
        Uri uri = new("https://shop.example.invalid/post", UriKind.Absolute);
        RequestTarget target = new("shop-src", uri, "scope-shop", transportId: "http");
        RequestSpec richReq = new(
            "POST",
            uri,
            target,
            headers: new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase) { ["X-U302-Hdr"] = ["V-U302-Val"] },
            body: RequestBodySpec.FromForm([new KeyValuePair<string, string>("F-U302-Key", "F-U302-Val")]),
            responseMode: ResponseMode.Buffer);
        TaskSpec richSpec = new(
            TaskKind.Handler,
            new SpiderId("shop-sp"),
            new SpiderVersionId("Pkg.Shop", "1.0.0", "sha256:shop"),
            "Shop.Post",
            "schema.shop.v1",
            "{}"u8.ToArray(),
            null,
            richReq,
            "bk-u302",
            new TenantId("t-shop"),
            new SolutionId("sol-shop"),
            "shop-src",
            "scope-shop");

        using MemoryStream explicitMs = new();
        await L3SegmentWriter.WriteExplicitAsync(
            new SegmentId(602),
            0,
            [richSpec],
            explicitMs,
            new RunId(1),
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Raw, EmbedBinaryFuseFilter = false },
            ct);
        byte[] explicitBytes = explicitMs.ToArray();
        int expStoredLen = BinaryPrimitives.ReadInt32LittleEndian(explicitBytes.AsSpan(pageOffset + 24, 4));

        // Locate headerCount (4 bytes immediately before length-prefixed "X-U302-Hdr"),
        // valCount (4 bytes immediately before length-prefixed "V-U302-Val"),
        // and FormUrlEncoded count (4 bytes immediately before length-prefixed "F-U302-Key").
        int hdrNameIdx = explicitBytes.AsSpan().IndexOf("X-U302-Hdr"u8);
        int hdrValIdx = explicitBytes.AsSpan().IndexOf("V-U302-Val"u8);
        int formKeyIdx = explicitBytes.AsSpan().IndexOf("F-U302-Key"u8);
        Assert.True(hdrNameIdx > 8 && hdrValIdx > 8 && formKeyIdx > 8);

        int headerCountOffset = hdrNameIdx - 8; // [int32 headerCount][int32 len("X-U302-Hdr")]["X-U302-Hdr"]
        int valCountOffset = hdrValIdx - 8;     // [int32 valCount][int32 len("V-U302-Val")]["V-U302-Val"]
        int formCountOffset = formKeyIdx - 8;   // [int32 formCount][int32 len("F-U302-Key")]["F-U302-Key"]
        int strLenOffset = hdrNameIdx - 4;      // [int32 len("X-U302-Hdr")]

        Assert.Equal(1, BinaryPrimitives.ReadInt32LittleEndian(explicitBytes.AsSpan(headerCountOffset, 4)));
        Assert.Equal(1, BinaryPrimitives.ReadInt32LittleEndian(explicitBytes.AsSpan(valCountOffset, 4)));
        Assert.Equal(1, BinaryPrimitives.ReadInt32LittleEndian(explicitBytes.AsSpan(formCountOffset, 4)));

        foreach ((int offset, int badVal) in new[]
        {
            (headerCountOffset, 0x1000_0000),
            (headerCountOffset, -1),
            (valCountOffset, 0x1000_0000),
            (valCountOffset, -1),
            (formCountOffset, 0x1000_0000),
            (formCountOffset, -1),
            (strLenOffset, -5),
            (strLenOffset, 0x1000_0000),
        })
        {
            byte[] mutated = (byte[])explicitBytes.Clone();
            BinaryPrimitives.WriteInt32LittleEndian(mutated.AsSpan(offset, 4), badVal);
            RecomputeRawPageCrc(mutated, pageOffset, expStoredLen);

            L3SegmentReader r = await L3SegmentReader.OpenAsync(new StreamByteRangeSource(new MemoryStream(mutated)), verifyFullSegmentDigest: false, ct);
            await Assert.ThrowsAsync<InvalidDataException>(() => r.ReadTaskAtAsync(0, ct).AsTask());
        }
    }

    // -------------------------------------------------------------------------
    // 5. WP06 — L3 Cold Storage, Filters, Bitmap & LocalSegmentStore hardening
    // -------------------------------------------------------------------------

    [Fact]
    public async Task L3Segment_DecompressionBombCap_SeekableVsNonSeekableChecksumParity_AndMultiColumnTemplate()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // 1. Decompression bomb protection: crafted uncompressedLen = 500 MiB and -1 MUST fail BEFORE allocating!
        TaskSpec sampleSpec = BuildSampleTaskSpec("us-east", "SKU-1");
        using MemoryStream bombBaseStream = new();
        await L3SegmentWriter.WriteExplicitAsync(
            new SegmentId(500),
            0,
            [sampleSpec],
            bombBaseStream,
            new RunId(8),
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Brotli, EmbedBinaryFuseFilter = false },
            ct);
        byte[] validSegBytes = bombBaseStream.ToArray();
        // Page header begins right after the 48-byte segment header (explicit layout has 0 template bytes).
        int pageOffset = L3SegmentFormat.SegmentHeaderSize;
        Assert.Equal(L3SegmentFormat.PageMagic, BinaryPrimitives.ReadUInt32LittleEndian(validSegBytes.AsSpan(pageOffset, 4)));

        byte[] bombHuge = (byte[])validSegBytes.Clone();
        BinaryPrimitives.WriteInt32LittleEndian(bombHuge.AsSpan(pageOffset + 20, 4), 500_000_000); // 500 MiB > 16 MiB cap!
        L3SegmentReader hugeReader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(bombHuge)),
            verifyFullSegmentDigest: false,
            ct);
        await Assert.ThrowsAsync<InvalidDataException>(() => hugeReader.ReadTaskAtAsync(0, ct).AsTask());

        byte[] bombNeg = (byte[])validSegBytes.Clone();
        BinaryPrimitives.WriteInt32LittleEndian(bombNeg.AsSpan(pageOffset + 20, 4), -1);
        L3SegmentReader negReader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(bombNeg)),
            verifyFullSegmentDigest: false,
            ct);
        await Assert.ThrowsAsync<InvalidDataException>(() => negReader.ReadTaskAtAsync(0, ct).AsTask());

        // 2. Seekable vs Non-Seekable stream produces 100% identical SegmentManifest.Checksum!
        using MemoryStream seekableStream = new();
        using MemoryStream backingNonSeekable = new();
        await using NonSeekableWriteStream nonSeekableStream = new(backingNonSeekable);

        L3SegmentWriterOptions opts = new() { Codec = L3CompressionCodec.Brotli, EmbedBinaryFuseFilter = true };
        WrittenL3Segment segSeekable = await L3SegmentWriter.WriteExplicitAsync(new SegmentId(501), 0, [sampleSpec], seekableStream, new RunId(9), opts, ct);
        WrittenL3Segment segNonSeekable = await L3SegmentWriter.WriteExplicitAsync(new SegmentId(501), 0, [sampleSpec], nonSeekableStream, new RunId(9), opts, ct);

        Assert.Equal(seekableStream.ToArray(), backingNonSeekable.ToArray());
        Assert.Equal(segSeekable.Manifest.Checksum, segNonSeekable.Manifest.Checksum);
        Assert.Equal(AssetId.FromHashBytes(SHA256.HashData(seekableStream.ToArray())), segNonSeekable.Manifest.Checksum);

        // 3. Multi-column named parameter template + single-pass anti-double-substitution
        L3TaskTemplate multiTpl = new(
            sampleSpec,
            uriTemplate: "https://shop.example.invalid/{region}/items/{sku}",
            businessKeyTemplate: "{region}:{sku}",
            inputJsonTemplate: "{\"region\":\"{region}\",\"sku\":\"{sku}\"}",
            parameterNames: ["region", "sku"]);

        // Single-pass verification: region value literally contains "{sku}" -> must NOT be substituted by sku!
        TaskSpec antiDouble = multiTpl.Materialize(new Dictionary<string, string>
        {
            ["region"] = "{sku}",
            ["sku"] = "ABC-9",
        });
        Assert.Equal("{sku}:ABC-9", antiDouble.BusinessKey);

        IReadOnlyList<IReadOnlyList<string>> rows =
        [
            ["us-east", "SKU-100"],
            ["eu-west", "SKU-200"],
            ["ap-south", "SKU-300"],
        ];
        using MemoryStream multiStream = new();
        WrittenL3Segment multiSeg = await L3SegmentWriter.WriteTemplateMultiColumnAsync(
            new SegmentId(502),
            0,
            multiTpl,
            rows,
            multiStream,
            new RunId(10),
            new L3SegmentWriterOptions { Codec = L3CompressionCodec.Brotli, EmbedBinaryFuseFilter = true },
            ct);
        Assert.Equal(3, multiSeg.Manifest.RecordCount);

        L3SegmentReader reader = await L3SegmentReader.OpenAsync(
            new StreamByteRangeSource(new MemoryStream(multiStream.ToArray())),
            verifyFullSegmentDigest: true,
            ct);
        TaskSpec row1 = await reader.ReadTaskAtAsync(1, ct);
        Assert.Equal("eu-west:SKU-200", row1.BusinessKey);
        Assert.Equal("https://shop.example.invalid/eu-west/items/SKU-200", row1.DeclarativeRequest!.RequestUri.OriginalString);
    }

    [Fact]
    public void BinaryFuse16_And_DenseOrdinalBitmap_Reject_Malicious_Deserialize_Headers_And_TailBits()
    {
        // 1. BinaryFuse16SegmentFilter.Deserialize rejects arrayLen > MaxAllowedArrayLength & negative values BEFORE allocating!
        byte[] badFilter = new byte[44];
        BinaryPrimitives.WriteUInt32LittleEndian(badFilter.AsSpan(0, 4), 0x4642474D); // MGBF
        BinaryPrimitives.WriteUInt16LittleEndian(badFilter.AsSpan(4, 2), 1);
        badFilter[6] = 1; // BinaryFuse16
        BinaryPrimitives.WriteInt64LittleEndian(badFilter.AsSpan(8, 8), 1);
        BinaryPrimitives.WriteInt32LittleEndian(badFilter.AsSpan(24, 4), 1024);
        BinaryPrimitives.WriteInt32LittleEndian(badFilter.AsSpan(28, 4), 65_000);
        BinaryPrimitives.WriteInt32LittleEndian(badFilter.AsSpan(32, 4), 100);
        BinaryPrimitives.WriteInt32LittleEndian(badFilter.AsSpan(36, 4), BinaryFuse16SegmentFilter.MaxAllowedArrayLength + 1);
        BinaryPrimitives.WriteUInt32LittleEndian(badFilter.AsSpan(40, 4), Crc32.HashToUInt32(badFilter.AsSpan(0, 40)));
        Assert.Throws<InvalidDataException>(() => BinaryFuse16SegmentFilter.Deserialize(badFilter));

        BinaryPrimitives.WriteInt32LittleEndian(badFilter.AsSpan(36, 4), -5);
        BinaryPrimitives.WriteUInt32LittleEndian(badFilter.AsSpan(40, 4), Crc32.HashToUInt32(badFilter.AsSpan(0, 40)));
        Assert.Throws<InvalidDataException>(() => BinaryFuse16SegmentFilter.Deserialize(badFilter));

        // 2. DenseOrdinalBitmap CRC-32 Serialize/Deserialize round-trip + overflow + bit-flip + tail-bit validation
        DenseOrdinalBitmap bm = new(130);
        Assert.True(bm.TrySetAtomic(0));
        Assert.False(bm.TrySetAtomic(0));
        bm.SetRange(60, 10);
        bm.Set(129);
        Assert.Equal(12, bm.PopCount());

        byte[] bytes = bm.Serialize();
        DenseOrdinalBitmap restored = DenseOrdinalBitmap.Deserialize(bytes);
        Assert.Equal(130, restored.Capacity);
        Assert.Equal(12, restored.PopCount());
        Assert.True(restored.Test(0));
        Assert.True(restored.Test(65));
        Assert.True(restored.Test(129));
        Assert.False(restored.Test(128));

        // Bit-flip CRC rejection
        byte[] flipped = (byte[])bytes.Clone();
        flipped[20] ^= 0x04;
        Assert.Throws<InvalidDataException>(() => DenseOrdinalBitmap.Deserialize(flipped));

        // Overflow capacity (long.MaxValue) rejected before allocation
        byte[] overflow = (byte[])bytes.Clone();
        BinaryPrimitives.WriteInt64LittleEndian(overflow.AsSpan(12, 8), long.MaxValue);
        BinaryPrimitives.WriteUInt32LittleEndian(overflow.AsSpan(overflow.Length - 4, 4), Crc32.HashToUInt32(overflow.AsSpan(0, overflow.Length - 4)));
        Assert.Throws<InvalidDataException>(() => DenseOrdinalBitmap.Deserialize(overflow));

        // Dirty tail bit beyond Capacity (bit 130 in word[2]) rejected even with valid CRC!
        byte[] dirtyTail = (byte[])bytes.Clone();
        int lastWordOffset = 20 + (2 * 8);
        ulong lastWord = BinaryPrimitives.ReadUInt64LittleEndian(dirtyTail.AsSpan(lastWordOffset, 8));
        BinaryPrimitives.WriteUInt64LittleEndian(dirtyTail.AsSpan(lastWordOffset, 8), lastWord | (1UL << 5)); // bit 133 >= 130!
        BinaryPrimitives.WriteUInt32LittleEndian(dirtyTail.AsSpan(dirtyTail.Length - 4, 4), Crc32.HashToUInt32(dirtyTail.AsSpan(0, dirtyTail.Length - 4)));
        Assert.Throws<InvalidDataException>(() => DenseOrdinalBitmap.Deserialize(dirtyTail));
    }

    [Fact]
    public async Task LocalSegmentStore_TracksQuotaIncrementallyWithoutDirectoryWalks_AndRejectsReparsePoints()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = CreateTempDir("local-seg");
        string outsideDir = CreateTempDir("local-seg-out");
        try
        {
            using LocalSegmentStore segStore = new(new LocalSegmentStoreOptions
            {
                RootDirectory = tempDir,
                MaxDiskUsageBytes = 50_000,
            });
            Assert.Equal(1, segStore.DiskUsageWalkCount);

            byte[] chunk = new byte[1024];
            for (int i = 0; i < 20; i++)
            {
                await segStore.AppendAsync(new SegmentId(100), chunk, ct);
            }

            // Still only 1 directory walk (ctor initialization), zero O(N) walks during appends!
            Assert.Equal(1, segStore.DiskUsageWalkCount);
            SegmentManifest manifest = await segStore.SealAsync(new SegmentId(100), recordCount: 20, ct);
            await segStore.PublishManifestAsync(manifest, ct);
            Assert.Equal(20 * 1024, manifest.ByteLength);
            Assert.Equal(1, segStore.DiskUsageWalkCount);

            // Exceeding disk ceiling fails cleanly
            await Assert.ThrowsAsync<IOException>(() => segStore.AppendAsync(new SegmentId(101), new byte[40_000], ct).AsTask());

            // Reparse-point rejection when segments dir is replaced by a junction
            string segDir2 = CreateTempDir("local-seg-reparse");
            try
            {
                string segmentsSub = Path.Combine(segDir2, "segments");
                CreateDirectoryReparsePoint(segmentsSub, outsideDir);
                Assert.Throws<UnauthorizedAccessException>(() => new LocalSegmentStore(new LocalSegmentStoreOptions { RootDirectory = segDir2 }));
            }
            finally
            {
                TryDeleteDir(segDir2);
            }
        }
        finally
        {
            TryDeleteDir(tempDir);
            TryDeleteDir(outsideDir);
        }
    }

    // -------------------------------------------------------------------------
    // 6. WebhookDeliveryTransport hardening tests (WP07)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task WebhookDeliveryTransport_DisablesProxy_BoundsLimiters_BlocksDnsRebinding_AndDrains4KiB()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using WebApplication webhookApp = await StartLoopbackHttpAppAsync(async ctx =>
        {
            ctx.Response.StatusCode = 200;
            // Return 64 KiB body to prove bounded 4 KiB drain handles oversized 2xx cleanly!
            await ctx.Response.Body.WriteAsync(new byte[64 * 1024]);
        });
        Uri webhookUri = GetServerUri(webhookApp);

        // Set a broken HTTP_PROXY environment variable to verify UseProxy = false bypasses system proxies!
        string? prevHttpProxy = Environment.GetEnvironmentVariable("HTTP_PROXY");
        Environment.SetEnvironmentVariable("HTTP_PROXY", "http://127.0.0.1:1");
        try
        {
            using WebhookDeliveryTransport transport = new(
                options: new WebhookTransportOptions
                {
                    MaxTrackedSubscriptionLimiters = 8,
                    BurstCapacity = 100,
                    MaxRequestsPerSecondPerSubscription = 100,
                    SecurityPolicy = new WebhookSecurityPolicy
                    {
                        AllowedLoopbackAuthorities = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
                        {
                            $"{webhookUri.Host}:{webhookUri.Port}",
                        },
                    },
                });

            DeliveryMessage msg = new(new EventId(1), new RunId(1), new GlobalTaskId(1), "item.scraped", "{\"ok\":true}"u8.ToArray(), DateTimeOffset.UtcNow);

            // Dispatch across 30 distinct subscription IDs -> ActiveLimiterCount MUST remain <= 8 (zero timer leak!)
            for (int i = 0; i < 30; i++)
            {
                DeliverySubscription sub = new(
                    $"sub-{i}",
                    new TenantId("t-wh"),
                    SubscriptionKind.Webhook,
                    webhookUri.AbsoluteUri,
                    "secret-1",
                    null,
                    true,
                    DateTimeOffset.UtcNow);
                DeliveryResult res = await transport.DeliverAsync(sub, msg, ct);
                Assert.True(res.Delivered, res.ErrorMessage);
            }

            Assert.InRange(transport.ActiveLimiterCount, 1, 8);

            // DNS-rebinding test: 1st lookup returns public IP, connect-time lookup rebinds to 169.254.169.254 -> MUST block!
            int dnsCalls = 0;
            using WebhookDeliveryTransport rebindTransport = new(
                options: new WebhookTransportOptions
                {
                    SecurityPolicy = new WebhookSecurityPolicy
                    {
                        DnsResolver = (_, _) =>
                        {
                            int n = Interlocked.Increment(ref dnsCalls);
                            return ValueTask.FromResult<IPAddress[]>(
                                n == 1 ? [IPAddress.Parse("93.184.216.34")] : [IPAddress.Parse("169.254.169.254")]);
                        },
                    },
                });

            DeliverySubscription rebindSub = new(
                "sub-rebind",
                new TenantId("t-wh"),
                SubscriptionKind.Webhook,
                "http://rebind-webhook.example/hook",
                "secret-2",
                null,
                true,
                DateTimeOffset.UtcNow);
            DeliveryResult rebindRes = await rebindTransport.DeliverAsync(rebindSub, msg, ct);
            Assert.False(rebindRes.Delivered);
            Assert.True(rebindRes.IsPermanentFailure);
            Assert.True(dnsCalls >= 2);
        }
        finally
        {
            Environment.SetEnvironmentVariable("HTTP_PROXY", prevHttpProxy);
        }
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static AssetDownloadRequest BuildAssetRequest(TenantId tenant, string assetKey, string uriStr, AssetId? expectedDigest = null)
    {
        Uri uri = new(uriStr, UriKind.Absolute);
        RequestTarget target = new("asset-src", uri, "scope-a", transportId: "http");
        RequestSpec spec = new("GET", uri, target, responseMode: ResponseMode.Stream);
        return new AssetDownloadRequest(
            tenant,
            new SolutionId("sol-1"),
            new SpiderId("sp-1"),
            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
            new RunId(1),
            new GlobalTaskId(1),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            spec,
            assetKey,
            expectedDigest);
    }

    private static TaskSpec BuildSampleTaskSpec(string region, string sku)
    {
        Uri uri = new($"https://shop.example.invalid/{region}/items/{sku}", UriKind.Absolute);
        RequestTarget target = new("shop-src", uri, "scope-shop", transportId: "http");
        RequestSpec req = new("GET", uri, target, responseMode: ResponseMode.Buffer);
        return new TaskSpec(
            TaskKind.Handler,
            new SpiderId("shop-sp"),
            new SpiderVersionId("Pkg.Shop", "1.0.0", "sha256:shop"),
            "Shop.Fetch",
            "schema.shop.v1",
            Encoding.UTF8.GetBytes($"{{\"region\":\"{region}\",\"sku\":\"{sku}\"}}"),
            null,
            req,
            $"{region}:{sku}",
            new TenantId("t-shop"),
            new SolutionId("sol-shop"),
            "shop-src",
            "scope-shop");
    }

    private static TransportResponse MakeTransportResponse(
        int statusCode,
        Uri finalUri,
        byte[] bodyBytes,
        IReadOnlyDictionary<string, IReadOnlyList<string>> headers) =>
        new(
            new TransportMetadata(
                statusCode,
                finalUri,
                headers,
                "application/octet-stream",
                bodyBytes.Length,
                "HTTP/1.1",
                new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
            ResponseBody.FromStream(new MemoryStream(bodyBytes), bodyBytes.Length));

    private static async Task<WebApplication> StartLoopbackHttpAppAsync(RequestDelegate handler)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        WebApplication app = builder.Build();
        app.Run(handler);
        await app.StartAsync();
        return app;
    }

    private static Uri GetServerUri(WebApplication app)
    {
        IServer server = app.Services.GetRequiredService<IServer>();
        string addr = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
        return new Uri(addr, UriKind.Absolute);
    }

    private static async Task<string> SendRawProxyRequestAsync(Uri proxyUri, string rawHttp, CancellationToken ct)
    {
        using TcpClient client = new();
        await client.ConnectAsync(IPAddress.Loopback, proxyUri.Port, ct);
        await using NetworkStream stream = client.GetStream();
        byte[] reqBytes = Encoding.ASCII.GetBytes(rawHttp);
        await stream.WriteAsync(reqBytes, ct);
        byte[] buf = new byte[1024];
        int read = await stream.ReadAsync(buf, ct);
        return Encoding.ASCII.GetString(buf, 0, read);
    }

    private static void CreateDirectoryReparsePoint(string linkPath, string targetDir)
    {
        if (OperatingSystem.IsWindows())
        {
            ProcessStartInfo psi = new(Environment.GetEnvironmentVariable("ComSpec") ?? "cmd.exe")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
                CreateNoWindow = true,
            };
            psi.ArgumentList.Add("/d");
            psi.ArgumentList.Add("/c");
            psi.ArgumentList.Add("mklink");
            psi.ArgumentList.Add("/J");
            psi.ArgumentList.Add(linkPath);
            psi.ArgumentList.Add(targetDir);
            using Process proc = Process.Start(psi)!;
            proc.WaitForExit();
            if (proc.ExitCode != 0)
            {
                throw new InvalidOperationException($"mklink /J failed: {proc.StandardError.ReadToEnd()}");
            }
        }
        else
        {
            Directory.CreateSymbolicLink(linkPath, targetDir);
        }
    }

    private static string CreateTempDir(string prefix)
    {
        string path = Path.Combine(Path.GetTempPath(), $"maguire-u3-{prefix}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(path);
        return path;
    }

    private static void TryDeleteDir(string path)
    {
        try
        {
            if (Directory.Exists(path))
            {
                Directory.Delete(path, recursive: true);
            }
        }
        catch
        {
        }
    }

    private static string ComputeStagingPartPath(string stagingRoot, TenantId tenantId, string assetKey)
    {
        string tenantHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(tenantId.Value)))[..16];
        string keyHash = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(assetKey)));
        return Path.Combine(stagingRoot, tenantHash, $"{keyHash}.part");
    }

    private sealed class StubAssetRequestExecutor(
        Func<RequestSpec, CancellationToken, ValueTask<TransportResponse>> handler) : IRequestExecutor
    {
        public ValueTask<TransportResponse> ExecuteAsync(RequestExecutionContext context, RequestSpec request, CancellationToken ct = default) =>
            handler(request, ct);

        public ValueTask<TransportResponse> ExecuteAsync(
            RequestExecutionContext context,
            RequestTarget target,
            Action<IPostAdmissionRequestBuilder> configureAfterAdmission,
            CancellationToken ct = default)
        {
            SimplePostAdmissionBuilder builder = new(target);
            configureAfterAdmission(builder);
            return handler(builder.Build(), ct);
        }

        private sealed class SimplePostAdmissionBuilder(RequestTarget target) : IPostAdmissionRequestBuilder
        {
            private string _method = "GET";
            private Uri _uri = target.AllowedOrigin ?? new Uri("http://localhost/");
            private readonly Dictionary<string, IReadOnlyList<string>> _headers = new(StringComparer.OrdinalIgnoreCase);
            private RequestBodySpec _body = RequestBodySpec.Empty;
            private ResponseMode _responseMode = ResponseMode.Stream;
            private RequestIdempotency _idempotency = RequestIdempotency.SafeReplayable;
            private TimeSpan _timeout = TimeSpan.FromSeconds(30);
            private RetryPolicy _retryPolicy = RetryPolicy.Default;
            private DedupPolicy _dedupPolicy = DedupPolicy.Default;
            private string? _sessionAffinityKey;

            public RequestTarget Target => target;
            public string Method => _method;
            public string PathOrUri => _uri.OriginalString;
            public IReadOnlyDictionary<string, IReadOnlyList<string>> Headers => _headers;
            public RequestBodySpec Body => _body;

            public IPostAdmissionRequestBuilder WithMethod(string method)
            {
                _method = method;
                return this;
            }

            public IPostAdmissionRequestBuilder WithUri(string pathOrUri)
            {
                _uri = new Uri(pathOrUri, UriKind.Absolute);
                return this;
            }

            public IPostAdmissionRequestBuilder WithHeader(string name, string value)
            {
                _headers[name] = [value];
                return this;
            }

            public IPostAdmissionRequestBuilder WithQuery(string name, string value) => this;

            public IPostAdmissionRequestBuilder WithBody(RequestBodySpec body)
            {
                _body = body;
                return this;
            }

            public IPostAdmissionRequestBuilder WithResponseMode(ResponseMode mode)
            {
                _responseMode = mode;
                return this;
            }

            public IPostAdmissionRequestBuilder WithIdempotency(RequestIdempotency idempotency)
            {
                _idempotency = idempotency;
                return this;
            }

            public IPostAdmissionRequestBuilder WithTimeout(TimeSpan timeout)
            {
                _timeout = timeout;
                return this;
            }

            public IPostAdmissionRequestBuilder WithRetryPolicy(RetryPolicy retryPolicy)
            {
                _retryPolicy = retryPolicy;
                return this;
            }

            public IPostAdmissionRequestBuilder WithDedupPolicy(DedupPolicy dedupPolicy)
            {
                _dedupPolicy = dedupPolicy;
                return this;
            }

            public IPostAdmissionRequestBuilder WithSessionAffinity(string? sessionAffinityKey)
            {
                _sessionAffinityKey = sessionAffinityKey;
                return this;
            }

            public RequestSpec Build() =>
                new(_method, _uri, target, _headers, _body, _responseMode, _idempotency, _timeout, _retryPolicy, _dedupPolicy, sessionAffinityKey: _sessionAffinityKey);
        }
    }

    private sealed class ThrowingCheckpointCatalogStore : IAssetCatalogStore
    {
        public ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(TenantId tenantId, AssetId digest, CancellationToken ct = default) =>
            ValueTask.FromResult<AssetObjectRecord?>(null);

        public ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(AssetCommitRequest request, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(TenantId tenantId, GlobalTaskId taskId, CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<AssetReferenceRecord>>([]);

        public ValueTask<int> CountObjectReferencesAsync(TenantId tenantId, AssetId digest, CancellationToken ct = default) =>
            ValueTask.FromResult(0);

        public ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(TenantId tenantId, string assetKey, CancellationToken ct = default) =>
            ValueTask.FromResult<AssetDownloadCheckpoint?>(null);

        public ValueTask SaveCheckpointAsync(AssetDownloadCheckpoint checkpoint, CancellationToken ct = default) =>
            throw new IOException("Simulated durable checkpoint persistence failure.");

        public ValueTask<bool> TrySaveCheckpointAsync(AssetDownloadCheckpoint checkpoint, CancellationToken ct = default) =>
            throw new IOException("Simulated durable checkpoint persistence failure.");

        public ValueTask<bool> DeleteCheckpointAsync(TenantId tenantId, string assetKey, CancellationToken ct = default) =>
            ValueTask.FromResult(false);

        public ValueTask<RunAssetsPage> QueryRunAssetsPagedAsync(TenantId tenantId, RunId runId, long? cursorReferenceId = null, int limit = 50, CancellationToken ct = default) =>
            ValueTask.FromResult(new RunAssetsPage([], null, false, 0, 0));

        public ValueTask<ResolvedRunAssetReadDescriptor?> ResolveRunAssetForReadAsync(TenantId tenantId, RunId runId, long referenceId, CancellationToken ct = default) =>
            ValueTask.FromResult<ResolvedRunAssetReadDescriptor?>(null);
    }

    private sealed class SpyPutObjectStore(IObjectStore inner, Action onBeforePut) : IObjectStore
    {
        public ObjectStoreCapabilities Capabilities => inner.Capabilities;

        public ValueTask<ObjectMetadata> PutAsync(string bucket, string key, Stream content, string? contentType = null, AssetId? expectedDigest = null, CancellationToken ct = default)
        {
            onBeforePut();
            return inner.PutAsync(bucket, key, content, contentType, expectedDigest, ct);
        }

        public ValueTask<int> GetRangeAsync(string bucket, string key, long offset, Memory<byte> destination, CancellationToken ct = default) =>
            inner.GetRangeAsync(bucket, key, offset, destination, ct);

        public ValueTask<ObjectMetadata?> HeadAsync(string bucket, string key, CancellationToken ct = default) =>
            inner.HeadAsync(bucket, key, ct);

        public ValueTask<bool> DeleteAsync(string bucket, string key, CancellationToken ct = default) =>
            inner.DeleteAsync(bucket, key, ct);

        public ValueTask<MultipartUploadHandle> BeginMultipartAsync(string bucket, string key, string? contentType = null, CancellationToken ct = default) =>
            inner.BeginMultipartAsync(bucket, key, contentType, ct);

        public ValueTask<UploadedPart> UploadPartAsync(MultipartUploadHandle handle, int partNumber, Stream content, CancellationToken ct = default) =>
            inner.UploadPartAsync(handle, partNumber, content, ct);

        public ValueTask<ObjectMetadata> CompleteMultipartAsync(MultipartUploadHandle handle, IReadOnlyList<UploadedPart> parts, CancellationToken ct = default) =>
            inner.CompleteMultipartAsync(handle, parts, ct);

        public ValueTask AbortMultipartAsync(MultipartUploadHandle handle, CancellationToken ct = default) =>
            inner.AbortMultipartAsync(handle, ct);
    }

    private static void RecomputeRawPageCrc(byte[] segmentBytes, int pageOffset, int storedLen)
    {
        uint crc = Crc32.HashToUInt32(segmentBytes.AsSpan(pageOffset + L3SegmentFormat.PageHeaderSize, storedLen));
        BinaryPrimitives.WriteUInt32LittleEndian(segmentBytes.AsSpan(pageOffset + 28, 4), crc);
    }

    private sealed class ProxiedFakeBrowserProvider : IPlaywrightBrowserProvider
    {
        public bool UsesEgressProxy => true;

        public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(string isolationKey, CancellationToken ct = default) =>
            CreateIsolatedSessionAsync(isolationKey, proxyLease: null, ct);

        public ValueTask<IPlaywrightBrowserSession> CreateIsolatedSessionAsync(
            string isolationKey,
            PlaywrightProxySessionLease? proxyLease,
            CancellationToken ct = default)
        {
            ArgumentNullException.ThrowIfNull(proxyLease);
            return ValueTask.FromResult<IPlaywrightBrowserSession>(new ProxiedFakeBrowserSession(isolationKey, proxyLease));
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class ProxiedFakeBrowserSession(string isolationKey, PlaywrightProxySessionLease proxyLease) : IPlaywrightBrowserSession
        {
            public string IsolationKey => isolationKey;

            public async ValueTask<PlaywrightNavigationResult> NavigateAsync(
                Uri targetUri,
                IReadOnlyDictionary<string, IReadOnlyList<string>> headers,
                Func<PlaywrightRouteRequest, CancellationToken, ValueTask<PlaywrightRouteDecision>> routeInterceptor,
                TimeSpan timeout,
                CancellationToken ct = default)
            {
                // 1. Invoke the exact PlaywrightBrowserTransport route interceptor (EvaluateAndMeterRouteAsync)
                PlaywrightRouteDecision decision = await routeInterceptor(
                    new PlaywrightRouteRequest(targetUri.AbsoluteUri, "GET", "document", new Dictionary<string, string>()),
                    ct).ConfigureAwait(false);
                if (!decision.Allowed)
                {
                    decision.Permit?.Dispose();
                    throw new UnauthorizedAccessException(decision.DenialReason ?? "Blocked by routeInterceptor.");
                }

                // 2. While holding decision.Permit (if any — must be null when proxy owns metering!), send the REAL
                //    HTTP request through PlaywrightEgressProxy just like Chromium does!
                await using (decision.Permit)
                {
                    string basicAuth = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{proxyLease.Username}:{proxyLease.Password}"));
                    string rawHttp = $"GET {targetUri.AbsoluteUri} HTTP/1.1\r\nHost: {targetUri.Authority}\r\nProxy-Authorization: Basic {basicAuth}\r\n\r\n";
                    string respText = await SendRawProxyRequestAsync(proxyLease.ProxyUri, rawHttp, ct).ConfigureAwait(false);
                    int statusCode = respText.StartsWith("HTTP/1.1 200", StringComparison.Ordinal) ? 200 : 500;
                    return new PlaywrightNavigationResult(
                        statusCode,
                        targetUri,
                        new Dictionary<string, IReadOnlyList<string>>(),
                        "text/html",
                        Encoding.UTF8.GetBytes(respText));
                }
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class NonSeekableWriteStream(Stream inner) : Stream
    {
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() => inner.Flush();
        public override Task FlushAsync(CancellationToken cancellationToken) => inner.FlushAsync(cancellationToken);
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => inner.Write(buffer, offset, count);
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default) => inner.WriteAsync(buffer, cancellationToken);
    }
}
