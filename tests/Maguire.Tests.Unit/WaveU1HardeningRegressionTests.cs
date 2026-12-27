using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Xml;
using CsvHelper;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ownership;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Observability;
using Maguire.Parsing;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Governance;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Sdk;
using Maguire.Transport.Http;
using Serilog;
using Serilog.Core;
using Serilog.Events;
using Xunit;
using TransportContext = Maguire.Abstractions.Ports.TransportContext;

namespace Maguire.Tests.Unit;

public sealed partial class WaveU1HardeningRegressionTests
{
    public sealed record JsonDepthItem(string Name, JsonDepthItem? Child = null);

    [JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
    [JsonSerializable(typeof(JsonDepthItem))]
    private sealed partial class WaveU1JsonContext : JsonSerializerContext;

    // -------------------------------------------------------------------------
    // 1. WP01 State Machines & ResponseBody
    // -------------------------------------------------------------------------

    [Fact]
    public void RunStateMachine_Allows_Pausing_To_Succeeded_And_CompletedWithErrors()
    {
        RunLifecycleSnapshot created = new(RunState.Created, RunGeneration.Initial, CommandRevision.Zero);
        RunLifecycleSnapshot running = RunStateMachine.ApplyTransition(created, RunState.Running, new CommandRevision(1));
        RunLifecycleSnapshot pausing = RunStateMachine.ApplyTransition(running, RunState.Pausing, new CommandRevision(2), PauseMode.Drain);

        RunLifecycleSnapshot succeeded = RunStateMachine.ApplyTransition(pausing, RunState.Succeeded, new CommandRevision(3));
        Assert.Equal(RunState.Succeeded, succeeded.State);
        Assert.Null(succeeded.ActivePauseMode);
        Assert.True(RunStateMachine.IsTerminal(succeeded.State));

        RunLifecycleSnapshot partial = RunStateMachine.ApplyTransition(pausing, RunState.CompletedWithErrors, new CommandRevision(3));
        Assert.Equal(RunState.CompletedWithErrors, partial.State);
        Assert.Null(partial.ActivePauseMode);
        Assert.True(RunStateMachine.IsTerminal(partial.State));
    }

    [Fact]
    public void ResponseBody_FromMemoryOwner_Rejects_Underestimated_ReservedBytes_And_Clears_On_Dispose()
    {
        int releasedCalls = 0;
        byte[] backing = Encoding.UTF8.GetBytes("SUPER_SECRET_TOKEN_DATA_12345678");
        TrackingMemoryOwner ownerTooSmall = new(backing.ToArray());

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ResponseBody.FromMemoryOwner(
                ownerTooSmall,
                length: 10,
                onBytesReleased: _ => Interlocked.Increment(ref releasedCalls),
                reservedBytes: backing.Length - 1,
                clearOnDispose: true));

        Assert.Equal(1, ownerTooSmall.DisposeCount);
        Assert.Equal(1, releasedCalls);
        Assert.All(ownerTooSmall.RawArray, static b => Assert.Equal((byte)0, b));

        // Verify exact 4-parameter public binary ABI overload still exists (U1-09).
        var fourParamAbi = typeof(ResponseBody).GetMethod(
            nameof(ResponseBody.FromMemoryOwner),
            [typeof(IMemoryOwner<byte>), typeof(int), typeof(Action<long>), typeof(long?)]);
        Assert.NotNull(fourParamAbi);

        TrackingMemoryOwner ownerClear = new(backing.ToArray());
        ResponseBody body = ResponseBody.FromMemoryOwner(
            ownerClear,
            length: backing.Length,
            onBytesReleased: null,
            reservedBytes: backing.Length,
            clearOnDispose: true);
        Assert.True(body.ClearOnDispose);

        Assert.Equal("SUPER_SECRET_TOKEN_DATA_12345678", Encoding.UTF8.GetString(body.ConsumeBuffered().Span));
        body.Dispose();

        Assert.Equal(1, ownerClear.DisposeCount);
        Assert.All(ownerClear.RawArray, static b => Assert.Equal((byte)0, b));
    }

    [Fact]
    public void PersistenceContractValidator_FastPaths_Sealed_Records_And_Still_Rejects_Polymorphic_Forbidden_Runtime_Values()
    {
        SealedPureDto valid = new("sku-1", 12.34m, DateTimeOffset.UtcNow);
        Assert.True(PersistenceContractValidator.ValidateType(typeof(SealedPureDto)).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(valid).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(valid).IsValid); // cached fast-path

        // Polymorphic object holding a runtime delegate or Stream MUST still be rejected!
        PolymorphicBox badFuncBox = new() { Payload = (Func<int>)(() => 42) };
        Assert.False(PersistenceContractValidator.ValidateObject(badFuncBox).IsValid);

        PolymorphicBox badStreamBox = new() { Payload = new MemoryStream() };
        Assert.False(PersistenceContractValidator.ValidateObject(badStreamBox).IsValid);

        // Recursive cyclic safe graph MUST terminate cleanly without StackOverflowException
        CyclicSafeDto a = new() { Label = "a" };
        CyclicSafeDto b = new() { Label = "b", Next = a };
        a.Next = b;
        Assert.True(PersistenceContractValidator.ValidateObject(a).IsValid);

        // IAsyncEnumerable<int> MUST be rejected
        Assert.False(PersistenceContractValidator.ValidateType(typeof(IAsyncEnumerable<int>)).IsValid);

        // U1-04: Unsealed BCL collection subclass carrying forbidden field, nested inside sealed parent DTO!
        MaliciousStringList evilList = new() { "ok" };
        Assert.False(PersistenceContractValidator.ValidateType(typeof(MaliciousStringList)).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(evilList).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new SealedParentWithList(evilList)).IsValid);

        // U1-04: Base-class private forbidden field & base-class private object holding Stream!
        Assert.False(PersistenceContractValidator.ValidateType(typeof(DerivedWithBasePrivateAction)).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new DerivedWithBasePrivateAction()).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new SealedDerivedWithBasePrivateObject(new MemoryStream())).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(new SealedDerivedWithBasePrivateObject("safe")).IsValid);

        // U1-04: Non-BCL IEnumerable subclass carrying dynamic object property holding Stream!
        BagListWithPayload evilBag = new() { Payload = new MemoryStream() };
        evilBag.Add("item");
        Assert.False(PersistenceContractValidator.ValidateObject(evilBag).IsValid);

        // U1-04 & U1-04R: Dictionary/HashSet/Immutable collections with custom or EqualityComparer<T>.Create(...) delegate comparers,
        // AND ReadOnlyCollection<T> / ReadOnlyDictionary<K,V> wrapping malicious collections!
        Dictionary<string, int> evilComparerDict = new(new DelegateHoldingComparer(static s => s.Length)) { ["a"] = 1 };
        Assert.False(PersistenceContractValidator.ValidateObject(evilComparerDict).IsValid);

        IEqualityComparer<string> delegateFactoryComparer = EqualityComparer<string>.Create(
            static (x, y) => string.Equals(x, y, StringComparison.Ordinal),
            static s => s?.Length ?? 0);
        Dictionary<string, int> factoryComparerDict = new(delegateFactoryComparer) { ["a"] = 1 };
        Assert.False(PersistenceContractValidator.ValidateObject(factoryComparerDict).IsValid);

        ReadOnlyCollection<string> wrappedEvilList = new(evilList);
        Assert.False(PersistenceContractValidator.ValidateObject(wrappedEvilList).IsValid);

        ReadOnlyDictionary<string, int> wrappedEvilDict = new(evilComparerDict);
        Assert.False(PersistenceContractValidator.ValidateObject(wrappedEvilDict).IsValid);

        ImmutableHashSet<string> evilImmutableSet = ImmutableHashSet<string>.Empty.WithComparer(delegateFactoryComparer).Add("a");
        Assert.False(PersistenceContractValidator.ValidateObject(evilImmutableSet).IsValid);

        ImmutableDictionary<string, string> evilImmutableKeyCompDict = ImmutableDictionary<string, string>.Empty
            .WithComparers(delegateFactoryComparer)
            .Add("k", "v");
        Assert.False(PersistenceContractValidator.ValidateObject(evilImmutableKeyCompDict).IsValid);

        ImmutableDictionary<string, string> evilImmutableValCompDict = ImmutableDictionary<string, string>.Empty
            .WithComparers(StringComparer.Ordinal, delegateFactoryComparer)
            .Add("k", "v");
        Assert.False(PersistenceContractValidator.ValidateObject(evilImmutableValCompDict).IsValid);

        // Built-in safe comparers & clean wrappers MUST still validate cleanly!
        Dictionary<string, int> normalDict = new(StringComparer.OrdinalIgnoreCase) { ["a"] = 1 };
        Assert.True(PersistenceContractValidator.ValidateObject(normalDict).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(new Dictionary<string, int>(EqualityComparer<string>.Default) { ["a"] = 1 }).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(new ReadOnlyCollection<string>(["ok"])).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(new ReadOnlyDictionary<string, int>(normalDict)).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(ImmutableHashSet<string>.Empty.Add("a")).IsValid);
        Assert.True(PersistenceContractValidator.ValidateObject(ImmutableDictionary<string, string>.Empty.Add("k", "v")).IsValid);
    }

    // -------------------------------------------------------------------------
    // 2. WP01 RequestTarget / RequestBuilder Security
    // -------------------------------------------------------------------------

    [Theory]
    [InlineData("//evil.com/steal")]
    [InlineData(@"\\evil.com\share")]
    [InlineData(@"/\evil.com/steal")]
    [InlineData(@"\/evil.com/steal")]
    [InlineData("https://evil.com/steal")]
    [InlineData("http://example.invalid/downgrade")]
    [InlineData("https://user:secret@example.invalid/path")]
    public void RequestTarget_MatchesOrigin_And_RequestBuilder_Block_Origin_Smuggling_And_Redact_Errors(string candidate)
    {
        RequestTarget target = RequestTarget.ForSource("src", "https://example.invalid/base");
        Assert.False(target.MatchesOrigin(new Uri(candidate, UriKind.RelativeOrAbsolute)));

        RequestBuilder builder = new(target);
        UnauthorizedAccessException ex = Assert.Throws<UnauthorizedAccessException>(() =>
            builder.WithUri(candidate + "?token=SUPER_SECRET_QUERY_TOKEN"));

        Assert.DoesNotContain("SUPER_SECRET_QUERY_TOKEN", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("user:secret", ex.Message, StringComparison.Ordinal);

        // U1-11: Even when AllowedOrigin is null, UserInfo MUST be rejected; AllowedOrigin itself rejects UserInfo!
        RequestTarget nullOriginTarget = new("src", allowedOrigin: null, "default");
        Assert.False(nullOriginTarget.MatchesOrigin(new Uri("https://user:secret@example.invalid/path", UriKind.Absolute)));
        Assert.Throws<ArgumentException>(() =>
            new RequestTarget("src", new Uri("https://user:secret@example.invalid", UriKind.Absolute), "default"));
    }

    [Fact]
    public void RequestBuilder_Validates_Methods_Query_Concatenation_ReadOnly_Headers_And_PostSigning_Freeze()
    {
        RequestTarget target = RequestTarget.ForSource("src", "https://example.invalid/api");
        RequestBuilder builder = new(target);

        Assert.Throws<ArgumentException>(() => builder.WithMethod("GET\r\nX-Injected: 1"));
        Assert.Throws<ArgumentException>(() => builder.WithMethod("GET POST"));
        Assert.Throws<ArgumentException>(() => builder.WithMethod("BAD/METHOD"));

        // Headers property must not expose mutable backing dictionary directly
        Assert.Throws<NotSupportedException>(() =>
            ((IDictionary<string, IReadOnlyList<string>>)builder.Headers).Add("X-Mutated", ["1"]));

        // Query string concatenation must not produce '?&' or '&&'
        RequestBuilder trailingQuestion = new(target);
        trailingQuestion.WithUri("/api/items?").WithQuery("a", "1").WithQuery("b", "2");
        Assert.Equal("/api/items?a=1&b=2", trailingQuestion.BuildSpec().RequestUri.OriginalString);

        RequestBuilder trailingAmp = new(target);
        trailingAmp.WithUri("/api/items?x=0&").WithQuery("a", "1");
        Assert.Equal("/api/items?x=0&a=1", trailingAmp.BuildSpec().RequestUri.OriginalString);

        // MarkSignedHeaders freezes method, URI, query, body, and signed header mutation
        builder.WithMethod("POST")
            .WithUri("/api/order")
            .WithHeader("X-Sig", "sig-v1")
            .WithHeader("X-Trace", "trace-1")
            .MarkSignedHeaders("X-Sig");

        Assert.True(builder.IsSigned);
        Assert.Contains("X-Sig", builder.SignedHeaderNames);
        Assert.Throws<InvalidOperationException>(() => builder.WithMethod("GET"));
        Assert.Throws<InvalidOperationException>(() => builder.WithUri("/api/other"));
        Assert.Throws<InvalidOperationException>(() => builder.WithQuery("q", "1"));
        Assert.Throws<InvalidOperationException>(() => builder.WithBody(RequestBodySpec.Empty));
        Assert.Throws<InvalidOperationException>(() => builder.WithHeader("X-Sig", "tampered"));

        // Non-signed header can still be added cleanly
        builder.WithHeader("X-Trace", "trace-2");
        PreparedRequest prepared = builder.BuildPrepared(DateTimeOffset.UtcNow);
        Assert.True(prepared.IsSigned);
        Assert.Contains("X-Sig", prepared.SignedHeaderNames);
    }

    // -------------------------------------------------------------------------
    // 3. WP04 EndpointSecurityPolicy SSRF + Multi-IP Fallback + Pool Isolation
    // -------------------------------------------------------------------------

    [Theory]
    [InlineData("http://[64:ff9b::169.254.169.254]/latest/meta-data")]
    [InlineData("http://[64:ff9b::93.184.216.34]/")]
    [InlineData("http://[64:ff9b:1::1]/")]
    [InlineData("http://[2002:0a00:0001::1]/")]
    [InlineData("http://[2001:0000:4136:e378::1]/")]
    [InlineData("http://[::ffff:169.254.169.254]/")]
    [InlineData("http://[::ffff:0:127.0.0.1]/")]
    [InlineData("http://[::127.0.0.1]/")]
    [InlineData("http://192.0.0.1/")]
    [InlineData("http://192.0.2.1/")]
    [InlineData("http://198.18.0.1/")]
    [InlineData("http://198.51.100.1/")]
    [InlineData("http://203.0.113.1/")]
    [InlineData("http://metadata.google.internal/computeMetadata/v1/")]
    [InlineData("http://metadata.goog/")]
    [InlineData("http://instance-data/latest/meta-data")]
    [InlineData("http://admin:supersecret@93.184.216.34/secret?token=LEAKME")]
    [InlineData("http://93.184.216.34:8080/non-default-port")]
    public async Task EndpointSecurityValidator_Blocks_Transition_IPv6_RFC6890_Metadata_UserInfo_And_NonDefaultPorts(string rawUri)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        EndpointSecurityValidator validator = new(new EndpointSecurityPolicy { ResolveDns = false });
        Uri uri = new(rawUri, UriKind.Absolute);

        EndpointValidationResult result = await validator.ValidateAsync(uri, ct);
        Assert.False(result.IsAllowed);

        UnauthorizedAccessException ex = await Assert.ThrowsAsync<UnauthorizedAccessException>(
            () => validator.ValidateOrThrowAsync(uri, ct).AsTask());
        Assert.DoesNotContain("supersecret", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("LEAKME", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ConnectionGroupKey_Isolates_By_TenantId_And_SessionId_And_Pool_Uses_Safe_RefCounted_Lru_Eviction()
    {
        Uri uri = new("https://93.184.216.34/");
        ConnectionGroupKey k1 = ConnectionGroupKey.Create(uri, "scope", tenantId: "tenant-a", sessionId: "sess-1");
        ConnectionGroupKey k2 = ConnectionGroupKey.Create(uri, "scope", tenantId: "tenant-b", sessionId: "sess-1");
        ConnectionGroupKey k3 = ConnectionGroupKey.Create(uri, "scope", tenantId: "tenant-a", sessionId: "sess-2");

        Assert.NotEqual(k1, k2);
        Assert.NotEqual(k1, k3);
        Assert.NotEqual(k2, k3);

        using HttpClientConnectionGroupPool pool = new(new HttpTransportOptions { MaxConnectionGroups = 2 });
        ConnectionGroupLease lease1 = pool.AcquireLease(k1);
        using ConnectionGroupLease lease2 = pool.AcquireLease(k2);
        using ConnectionGroupLease lease3 = pool.AcquireLease(k3);

        // k1 was evicted while lease1 is still held; pool stays bounded at MaxConnectionGroups = 2
        Assert.Equal(2, pool.GroupCount);
        // Invoker on lease1 must still be alive until lease1.Dispose()!
        Assert.NotNull(lease1.Invoker);
        lease1.Dispose();
    }

    [Fact]
    public async Task HttpTransport_ConnectCallback_FallsBack_Across_Safe_IPs_And_Rejects_Mixed_Unsafe_Dns()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // Bind a raw loopback TCP server strictly on IPv4 127.0.0.1 so IPv6 [::1] refuses immediately!
        using TcpListener listener = new(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;

        Task acceptTask = Task.Run(async () =>
        {
            using TcpClient client = await listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
            await using NetworkStream ns = client.GetStream();
            byte[] reqBuf = new byte[1024];
            _ = await ns.ReadAsync(reqBuf, ct).ConfigureAwait(false);
            byte[] response = Encoding.ASCII.GetBytes(
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK");
            await ns.WriteAsync(response, ct).ConfigureAwait(false);
        }, ct);

        // DNS returns [::1 (unreachable/refused), 127.0.0.1 (live)] -> MUST fall back to 127.0.0.1!
        EndpointSecurityPolicy policy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>(
                [$"multi-ip.test:{port}", $"127.0.0.1:{port}", $"[::1]:{port}"],
                StringComparer.OrdinalIgnoreCase),
        };
        Func<string, CancellationToken, ValueTask<IPAddress[]>> fallbackResolver =
            (_, _) => ValueTask.FromResult<IPAddress[]>([IPAddress.IPv6Loopback, IPAddress.Loopback]);

        EndpointSecurityValidator validator = new(policy, fallbackResolver);
        using HttpClientConnectionGroupPool pool = new(new HttpTransportOptions(), validator, fallbackResolver);
        using HttpTransport transport = new(new HttpTransportOptions(), validator, pool);

        Uri uri = new($"http://multi-ip.test:{port}/ok");
        RequestTarget target = new("multi-src", new Uri($"http://multi-ip.test:{port}"), "scope-a");
        RequestSpec spec = new("GET", uri, target, responseMode: ResponseMode.Buffer);
        PreparedRequest prepared = new(spec, target, uri, spec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);

        await using TransportResponse resp = await transport.SendAsync(
            prepared,
            new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1), TenantId: new TenantId("t1")),
            ct);
        Assert.Equal(200, resp.Metadata.StatusCode);
        Assert.Equal("OK", Encoding.UTF8.GetString(resp.Body.ConsumeBuffered().Span));
        await acceptTask;

        // Mixed safe + unsafe DNS record MUST reject BEFORE connecting!
        Func<string, CancellationToken, ValueTask<IPAddress[]>> mixedResolver =
            (_, _) => ValueTask.FromResult<IPAddress[]>([IPAddress.Loopback, IPAddress.Parse("169.254.169.254")]);
        EndpointSecurityValidator mixedValidator = new(policy, mixedResolver);
        using HttpClientConnectionGroupPool mixedPool = new(new HttpTransportOptions(), mixedValidator, mixedResolver);
        using HttpTransport mixedTransport = new(new HttpTransportOptions(), mixedValidator, mixedPool);

        await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
            mixedTransport.SendAsync(prepared, new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)), ct).AsTask());
    }

    // -------------------------------------------------------------------------
    // 4. WP04 Zip-Bomb Protection (gzip, deflate, br) & Range Accept-Encoding Skip
    // -------------------------------------------------------------------------

    [Theory]
    [InlineData("gzip")]
    [InlineData("deflate")]
    [InlineData("br")]
    public async Task HttpTransport_Rejects_ZipBomb_On_Gzip_Deflate_And_Brotli(string encoding)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        byte[] rawBomb = new byte[256 * 1024]; // 256 KiB of zeros -> compresses to < 1 KiB (>250x ratio!)
        byte[] compressed = CompressPayload(rawBomb, encoding);

        await using RawHttpStubServer server = RawHttpStubServer.Start(
            _ => BuildRawHttpResponse(200, compressed, $"Content-Encoding: {encoding}\r\n"));

        EndpointSecurityPolicy policy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
        };
        HttpTransportOptions options = new()
        {
            MaxDecompressionRatio = 20.0,
            MinDecompressionRatioCheckBytes = 16 * 1024,
            MaxDecompressedBytes = 64 * 1024 * 1024,
        };
        using HttpTransport transport = new(options, new EndpointSecurityValidator(policy));

        Uri uri = new(server.BaseUri, "/bomb");
        RequestTarget target = new("bomb-src", server.BaseUri, "scope-a");
        RequestSpec spec = new("GET", uri, target, responseMode: ResponseMode.Buffer);
        PreparedRequest prepared = new(spec, target, uri, spec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);

        InvalidOperationException ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            transport.SendAsync(prepared, new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)), ct).AsTask());
        Assert.Contains("ratio", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task HttpTransport_Rejects_Stacked_ContentEncoding_Intermediate_Bomb_And_Supports_Sync_Stream_Read()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // U1-13: Stacked "gzip, br" where inner brotli layer expands >20x into outer gzip!
        byte[] rawBomb = new byte[256 * 1024];
        byte[] gzipInner = CompressPayload(rawBomb, "gzip");
        byte[] brotliOuter = CompressPayload(gzipInner, "br");

        await using RawHttpStubServer server = RawHttpStubServer.Start(reqText =>
        {
            if (reqText.Contains("/sync-stream", StringComparison.Ordinal))
            {
                return BuildRawHttpResponse(200, "SYNC_STREAM_OK"u8.ToArray(), extraHeaders: string.Empty);
            }

            return BuildRawHttpResponse(200, brotliOuter, "Content-Encoding: gzip, br\r\n");
        });

        EndpointSecurityPolicy policy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
        };
        HttpTransportOptions options = new()
        {
            MaxDecompressionRatio = 20.0,
            MinDecompressionRatioCheckBytes = 16 * 1024,
            MaxDecompressedBytes = 64 * 1024 * 1024,
        };
        using HttpTransport transport = new(options, new EndpointSecurityValidator(policy));
        RequestTarget target = new("stacked-src", server.BaseUri, "scope-a");

        Uri stackedUri = new(server.BaseUri, "/stacked-bomb");
        RequestSpec stackedSpec = new("GET", stackedUri, target, responseMode: ResponseMode.Buffer);
        PreparedRequest stackedReq = new(stackedSpec, target, stackedUri, stackedSpec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            transport.SendAsync(stackedReq, new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)), ct).AsTask());

        // U1-07: Synchronous Stream.Read(byte[], int, int) and Read(Span<byte>) on streaming IdleTimeoutStream work cleanly!
        Uri streamUri = new(server.BaseUri, "/sync-stream");
        RequestSpec streamSpec = new("GET", streamUri, target, responseMode: ResponseMode.Stream);
        PreparedRequest streamReq = new(streamSpec, target, streamUri, streamSpec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        await using TransportResponse streamResp = await transport.SendAsync(
            streamReq,
            new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)),
            ct);
        Stream s = streamResp.Body.OpenStream();
        byte[] part1 = new byte[5];
        int n1 = s.Read(part1, 0, part1.Length);
        Span<byte> part2 = stackalloc byte[32];
        int n2 = s.Read(part2);
        string text = Encoding.UTF8.GetString(part1, 0, n1) + Encoding.UTF8.GetString(part2[..n2]);
        Assert.Equal("SYNC_STREAM_OK", text);
    }

    [Fact]
    public async Task HttpTransport_Enforces_MaxDecompressedBytes_And_Skips_AcceptEncoding_On_Range_Requests()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // Low-ratio incompressible random payload exceeding MaxDecompressedBytes (32 KiB)
        byte[] randomData = new byte[64 * 1024];
        new Random(12345).NextBytes(randomData);
        byte[] gzipped = CompressPayload(randomData, "gzip");

        string? capturedRangeRequest = null;
        await using RawHttpStubServer server = RawHttpStubServer.Start(reqText =>
        {
            if (reqText.Contains("/range", StringComparison.Ordinal))
            {
                capturedRangeRequest = reqText;
                return BuildRawHttpResponse(206, "0123456789"u8.ToArray(), "Content-Range: bytes 0-9/100\r\n");
            }

            return BuildRawHttpResponse(200, gzipped, "Content-Encoding: gzip\r\n");
        });

        EndpointSecurityPolicy policy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>([server.Authority], StringComparer.OrdinalIgnoreCase),
        };
        HttpTransportOptions options = new()
        {
            MaxDecompressedBytes = 32 * 1024,
            MaxDecompressionRatio = 20.0,
        };
        using HttpTransport transport = new(options, new EndpointSecurityValidator(policy));

        // 1. Exceeding MaxDecompressedBytes must fail!
        Uri bigUri = new(server.BaseUri, "/big");
        RequestTarget target = new("src", server.BaseUri, "scope-a");
        RequestSpec bigSpec = new("GET", bigUri, target, responseMode: ResponseMode.Buffer);
        PreparedRequest bigReq = new(bigSpec, target, bigUri, bigSpec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            transport.SendAsync(bigReq, new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)), ct).AsTask());

        // 2. Range request MUST NOT advertise Accept-Encoding!
        Uri rangeUri = new(server.BaseUri, "/range");
        RequestSpec rangeSpec = new RequestSpec("GET", rangeUri, target, responseMode: ResponseMode.Buffer)
            .WithHeader("Range", "bytes=0-9");
        PreparedRequest rangeReq = new(rangeSpec, target, rangeUri, rangeSpec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        await using TransportResponse rangeResp = await transport.SendAsync(
            rangeReq,
            new TransportContext(target, new WorkerIdentity(new WorkerId("w1"), 1)),
            ct);
        Assert.Equal(206, rangeResp.Metadata.StatusCode);
        Assert.NotNull(capturedRangeRequest);
        Assert.DoesNotContain("Accept-Encoding", capturedRangeRequest, StringComparison.OrdinalIgnoreCase);

        // 3. Exact maxBytes ceiling on buffered read without overshooting power-of-two buffer
        await using RawHttpStubServer exactServer = RawHttpStubServer.Start(
            _ => BuildRawHttpResponse(200, new byte[100], extraHeaders: string.Empty));
        EndpointSecurityPolicy exactPolicy = new()
        {
            AllowedLoopbackAuthorities = new HashSet<string>([exactServer.Authority], StringComparer.OrdinalIgnoreCase),
        };
        using HttpTransport exactTransport = new(new HttpTransportOptions(), new EndpointSecurityValidator(exactPolicy));
        Uri exactUri = new(exactServer.BaseUri, "/exact");
        RequestTarget exactTarget = new("src", exactServer.BaseUri, "scope-a");
        RequestSpec exactSpec = new("GET", exactUri, exactTarget, responseMode: ResponseMode.Buffer);
        PreparedRequest exactReq = new(exactSpec, exactTarget, exactUri, exactSpec.Headers, RequestBodySpec.Empty, DateTimeOffset.UtcNow);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            exactTransport.SendAsync(
                exactReq,
                new TransportContext(exactTarget, new WorkerIdentity(new WorkerId("w1"), 1), MaxResponseBytes: 50),
                ct).AsTask());
    }

    // -------------------------------------------------------------------------
    // 5. WP04 RequestExecutor Signed-Redirect Protection, SessionId & Retry-After
    // -------------------------------------------------------------------------

    [Fact]
    public async Task RequestExecutor_Blocks_Signed_AutoRedirect_Strips_Signed_Headers_And_Protects_CrossOrigin_Session()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        using LocalResourceGovernor governor = new();
        InMemorySessionManager sessions = new();
        ISessionHandle session = await sessions.GetOrCreateAsync(new TenantId("t-sec"), "scope-sec", "sess-sec", ct: ct);
        await session.ApplySetCookieHeadersAsync(["sid=orig; Path=/"], ct);

        List<PreparedRequest> seenRequests = [];
        List<TransportContext> seenContexts = [];
        int call = 0;

        DelegateTransport transport = new((req, ctx, _) =>
        {
            seenRequests.Add(req);
            seenContexts.Add(ctx);
            int n = Interlocked.Increment(ref call);
            if (n == 1)
            {
                return ValueTask.FromResult(MakeRedirectResponse(req.ResolvedUri, "https://origin-a.invalid/hop2"));
            }

            return ValueTask.FromResult(MakeOkResponse(req.ResolvedUri, "ok"));
        });

        // 1. Signed request MUST NOT auto-redirect by default (returns 302 directly for explicit re-signing!)
        RequestExecutor strictExecutor = new(governor, sessions, transport);
        RequestTarget target = RequestTarget.ForSource("src", "https://origin-a.invalid/start", "sess-sec", "scope-sec");
        RequestExecutionContext execCtx = MakeExecContext("t-sec", session, ct);

        await using (TransportResponse signed302 = await strictExecutor.ExecuteAsync(
            execCtx,
            target,
            rb => rb.WithHeader("X-Custom-Sig", "sig-abc")
                    .WithHeader("Authorization", "Bearer tok")
                    .MarkSignedHeaders("X-Custom-Sig"),
            ct))
        {
            Assert.Equal(302, signed302.Metadata.StatusCode);
            Assert.Single(seenRequests);
        }

        // 2. When AllowSignedRequestRedirects = true, signed headers, Host, Authorization, X-Sign* are ALL stripped even same-origin!
        call = 0;
        seenRequests.Clear();
        seenContexts.Clear();
        RequestExecutor allowSignedRedirectExec = new(
            governor,
            sessions,
            transport,
            options: new RequestExecutorOptions { AllowSignedRequestRedirects = true });

        await using (TransportResponse finalResp = await allowSignedRedirectExec.ExecuteAsync(
            execCtx,
            target,
            rb => rb.WithHeader("X-Custom-Sig", "sig-abc")
                    .WithHeader("X-Sign-V1", "hmac-1")
                    .WithHeader("Authorization", "Bearer tok")
                    .WithHeader("Host", "origin-a.invalid")
                    .WithHeader("X-Keep", "safe")
                    .MarkSignedHeaders("X-Custom-Sig"),
            ct))
        {
            Assert.Equal(200, finalResp.Metadata.StatusCode);
            Assert.Equal(2, seenRequests.Count);
            PreparedRequest hop2 = seenRequests[1];
            Assert.False(hop2.EffectiveHeaders.ContainsKey("X-Custom-Sig"));
            Assert.False(hop2.EffectiveHeaders.ContainsKey("X-Sign-V1"));
            Assert.False(hop2.EffectiveHeaders.ContainsKey("Authorization"));
            Assert.False(hop2.EffectiveHeaders.ContainsKey("Host"));
            Assert.Equal("safe", hop2.EffectiveHeaders["X-Keep"][0]);
        }

        // 3. Cross-origin redirect MUST drop SessionId and NOT apply cross-origin Set-Cookie into original session!
        int crossCall = 0;
        List<TransportContext> crossCtxs = [];
        DelegateTransport crossTransport = new((req, ctx, _) =>
        {
            crossCtxs.Add(ctx);
            if (Interlocked.Increment(ref crossCall) == 1)
            {
                return ValueTask.FromResult(MakeRedirectResponse(req.ResolvedUri, "https://other-origin.invalid/next"));
            }

            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    200,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["Set-Cookie"] = ["poison=evil; Path=/"],
                    },
                    "text/plain",
                    2,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                ResponseBody.FromMemory("ok"u8.ToArray())));
        });

        RequestExecutor crossExec = new(governor, sessions, crossTransport);
        await using (TransportResponse crossResp = await crossExec.ExecuteAsync(
            execCtx,
            new RequestSpec("GET", new Uri("https://origin-a.invalid/start"), target),
            ct))
        {
            Assert.Equal(200, crossResp.Metadata.StatusCode);
            Assert.Equal(2, crossCtxs.Count);
            Assert.Equal("sess-sec", crossCtxs[0].SessionId);
            Assert.Null(crossCtxs[1].SessionId);
            Assert.Null(await session.GetCookieAsync("poison", ct));
        }

        // 4. U1-08: Reject data:, file:, userinfo redirects as UnauthorizedAccessException + ExecutionOutcomeKind.Rejected;
        //    and support lowercase "location" header!
        foreach (string badLoc in new[] { "data:text/html,<script>alert(1)</script>", "file:///etc/passwd", "https://user:pass@evil.invalid/steal" })
        {
            RecordingExecutionObserver recorder = new();
            DelegateTransport badRedirectTransport = new((req, _, _) =>
                ValueTask.FromResult(MakeRedirectResponse(req.ResolvedUri, badLoc)));
            RequestExecutor badExec = new(governor, sessions, badRedirectTransport, observer: recorder);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                badExec.ExecuteAsync(execCtx, new RequestSpec("GET", new Uri("https://origin-a.invalid/start"), target), ct).AsTask());
            Assert.Contains(recorder.Outcomes, static o => o.Outcome == ExecutionOutcomeKind.Rejected && o.ErrorCategory == "DisallowedRedirectUri");
        }

        int lowerLocCalls = 0;
        DelegateTransport lowerLocTransport = new((req, _, _) =>
        {
            if (Interlocked.Increment(ref lowerLocCalls) == 1)
            {
                return ValueTask.FromResult(new TransportResponse(
                    new TransportMetadata(
                        302,
                        req.ResolvedUri,
                        new Dictionary<string, IReadOnlyList<string>>(StringComparer.Ordinal) { ["location"] = ["/lower-ok"] },
                        null,
                        0,
                        "HTTP/1.1",
                        new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                    ResponseBody.Empty()));
            }

            return ValueTask.FromResult(MakeOkResponse(req.ResolvedUri, "lower-followed"));
        });
        RequestExecutor lowerExec = new(governor, sessions, lowerLocTransport);
        await using (TransportResponse lowerResp = await lowerExec.ExecuteAsync(
            execCtx,
            new RequestSpec("GET", new Uri("https://origin-a.invalid/start"), target),
            ct))
        {
            Assert.Equal(200, lowerResp.Metadata.StatusCode);
            Assert.Equal(2, lowerLocCalls);
            Assert.Equal("https://origin-a.invalid/lower-ok", lowerResp.Metadata.FinalUri.AbsoluteUri);
        }

        // 5. U1-12: FinalizeOwnedResponse forwards ClearOnDispose=true and disposes original drained ResponseBody!
        int upstreamReleased = 0;
        TrackingMemoryOwner sensitiveOwner = new(Encoding.UTF8.GetBytes("SENSITIVE_RESPONSE_PAYLOAD"));
        DelegateTransport sensitiveTransport = new((req, _, _) =>
        {
            ResponseBody upstreamBody = ResponseBody.FromMemoryOwner(
                sensitiveOwner,
                sensitiveOwner.RawArray.Length,
                _ => Interlocked.Increment(ref upstreamReleased),
                sensitiveOwner.RawArray.Length,
                clearOnDispose: true);
            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    200,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase),
                    "text/plain",
                    sensitiveOwner.RawArray.Length,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
                upstreamBody));
        });
        RequestExecutor ownedExec = new(governor, sessions, sensitiveTransport);
        TransportResponse wrappedSensitive = await ownedExec.ExecuteAsync(
            execCtx,
            new RequestSpec("GET", new Uri("https://origin-a.invalid/sensitive"), target),
            ct);
        Assert.Equal(1, upstreamReleased);
        Assert.True(wrappedSensitive.Body.ClearOnDispose);
        Assert.Equal("SENSITIVE_RESPONSE_PAYLOAD", Encoding.UTF8.GetString(wrappedSensitive.Body.ConsumeBuffered().Span));
        await wrappedSensitive.DisposeAsync();
        Assert.Equal(1, sensitiveOwner.DisposeCount);
        Assert.All(sensitiveOwner.RawArray, static b => Assert.Equal((byte)0, b));
    }

    [Fact]
    public async Task RequestExecutor_Clamps_RetryAfter_Respects_Deadline_And_Releases_Permit_Before_Backoff()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        DateTimeOffset startUtc = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        ManualTimeProvider time = new(startUtc);

        using LocalResourceGovernor governor = new([
            new ResourceQuotaPolicy(
                new ResourceScopeKey(ResourceScopeKind.Source, "retry-src"),
                new PolicyRevision(1),
                MaxConcurrency: 1,
                MaxRequestsPerSecond: null,
                MaxBufferedBytes: null),
        ]);
        InMemorySessionManager sessions = new();

        // 1. Huge Retry-After (999999999 -> clamped to 86400s) exceeds DeadlineUtc (start + 30s) -> MUST NOT retry or sleep!
        int attempts = 0;
        DelegateTransport hugeRetryTransport = new((req, _, _) =>
        {
            Interlocked.Increment(ref attempts);
            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    429,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["Retry-After"] = ["999999999"],
                    },
                    "text/plain",
                    0,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, startUtc, startUtc)),
                ResponseBody.Empty()));
        });

        RequestExecutor deadlineExec = new(
            governor,
            sessions,
            hugeRetryTransport,
            options: new RequestExecutorOptions { TimeProvider = time });

        RequestTarget target = RequestTarget.ForSource("retry-src", "https://example.invalid/rate");
        RequestSpec specWithDeadline = new(
            "GET",
            new Uri("https://example.invalid/rate"),
            target,
            idempotency: RequestIdempotency.SafeReplayable,
            retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(10), TimeSpan.FromSeconds(5), RespectRetryAfter: true),
            deadlineUtc: startUtc.AddSeconds(30));

        await using (TransportResponse resp429 = await deadlineExec.ExecuteAsync(MakeExecContext("t-retry", null, ct), specWithDeadline, ct))
        {
            Assert.Equal(429, resp429.Metadata.StatusCode);
            Assert.Equal(1, attempts); // Rejected retry before sleeping because clamped 86400s > 30s deadline!
        }

        // 2. Verify concurrency permit is released BEFORE retry backoff starts!
        int backoffAttempts = 0;
        TaskCompletionSource enteredBackoff = new(TaskCreationOptions.RunContinuationsAsynchronously);
        ObservableDelayTimeProvider delayTime = new(startUtc, onDelayStarted: () => enteredBackoff.TrySetResult());

        DelegateTransport transientTransport = new((req, _, _) =>
        {
            if (Interlocked.Increment(ref backoffAttempts) == 1)
            {
                return ValueTask.FromResult(new TransportResponse(
                    new TransportMetadata(
                        503,
                        req.ResolvedUri,
                        new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                        {
                            ["Retry-After"] = ["5"],
                        },
                        "text/plain",
                        0,
                        "HTTP/1.1",
                        new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, startUtc, startUtc)),
                    ResponseBody.Empty()));
            }

            return ValueTask.FromResult(MakeOkResponse(req.ResolvedUri, "recovered"));
        });

        RequestExecutor backoffExec = new(
            governor,
            sessions,
            transientTransport,
            options: new RequestExecutorOptions { TimeProvider = delayTime });

        RequestSpec retrySpec = new(
            "GET",
            new Uri("https://example.invalid/retry"),
            target,
            idempotency: RequestIdempotency.SafeReplayable,
            retryPolicy: new RetryPolicy(2, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(10), RespectRetryAfter: true));

        Task<TransportResponse> inFlightTask = backoffExec.ExecuteAsync(MakeExecContext("t-retry", null, ct), retrySpec, ct).AsTask();
        await enteredBackoff.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // While retry is sleeping in backoff, MaxConcurrency=1 permit MUST be free so another caller can acquire it immediately!
        ResourcePolicySnapshot? snapDuringBackoff = await governor.GetPolicySnapshotAsync(
            new ResourceScopeKey(ResourceScopeKind.Source, "retry-src"), ct);
        Assert.NotNull(snapDuringBackoff);
        Assert.Equal(0, snapDuringBackoff.CurrentInFlight);

        delayTime.ReleaseAllDelays();
        await using TransportResponse recovered = await inFlightTask.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.Equal(200, recovered.Metadata.StatusCode);
        Assert.Equal(2, backoffAttempts);

        // 3. U1-14: Hostile 429 Retry-After: 86400 with NO DeadlineUtc MUST NOT stall worker slot beyond default MaxRetrySleepDuration (60s)!
        int hostileAttempts = 0;
        DelegateTransport hostileRetryTransport = new((req, _, _) =>
        {
            Interlocked.Increment(ref hostileAttempts);
            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    429,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase) { ["Retry-After"] = ["86400"] },
                    "text/plain",
                    0,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, startUtc, startUtc)),
                ResponseBody.Empty()));
        });
        RequestExecutor cappedSleepExec = new(governor, sessions, hostileRetryTransport, options: new RequestExecutorOptions { TimeProvider = time });
        RequestSpec noDeadlineSpec = new(
            "GET",
            new Uri("https://example.invalid/hostile"),
            target,
            idempotency: RequestIdempotency.SafeReplayable,
            retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(10), TimeSpan.FromSeconds(5), RespectRetryAfter: true));
        await using (TransportResponse hostileResp = await cappedSleepExec.ExecuteAsync(MakeExecContext("t-retry", null, ct), noDeadlineSpec, ct))
        {
            Assert.Equal(429, hostileResp.Metadata.StatusCode);
            Assert.Equal(1, hostileAttempts);
        }

        // 4. U1-14: Exponential backoff with MaxDelay == TimeSpan.Zero and extreme BackoffMultiplier MUST NOT overflow TimeSpan!
        int overflowAttempts = 0;
        DelegateTransport overflowTransport = new((req, _, _) =>
        {
            Interlocked.Increment(ref overflowAttempts);
            return ValueTask.FromResult(new TransportResponse(
                new TransportMetadata(
                    503,
                    req.ResolvedUri,
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase),
                    "text/plain",
                    0,
                    "HTTP/1.1",
                    new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, startUtc, startUtc)),
                ResponseBody.Empty()));
        });
        RequestExecutor overflowExec = new(
            governor,
            sessions,
            overflowTransport,
            options: new RequestExecutorOptions { TimeProvider = time, MaxRetrySleepDuration = TimeSpan.FromSeconds(5) });
        RequestSpec overflowSpec = new(
            "GET",
            new Uri("https://example.invalid/overflow"),
            target,
            idempotency: RequestIdempotency.SafeReplayable,
            retryPolicy: new RetryPolicy(MaxAttempts: 5, InitialDelay: TimeSpan.FromSeconds(1), MaxDelay: TimeSpan.Zero, BackoffMultiplier: 1e300, RespectRetryAfter: false));
        await using (TransportResponse overflowResp = await overflowExec.ExecuteAsync(MakeExecContext("t-retry", null, ct), overflowSpec, ct))
        {
            Assert.Equal(503, overflowResp.Metadata.StatusCode);
            Assert.True(overflowAttempts >= 1); // Handled cleanly without OverflowException!
        }
    }

    // -------------------------------------------------------------------------
    // 6. WP04 LogRedactor ReDoS + BoundedByteBudgetSink + W3C Activity Spans
    // -------------------------------------------------------------------------

    [Fact]
    public void LogRedactor_Handles_Adversarial_ReDoS_Under_50ms_And_Scrubs_SingleTokenUri_ConnStr_Headers_And_CrLf()
    {
        // Warm up JIT and NonBacktracking DFAs before measuring linear scan time.
        _ = LogRedactor.Sanitize("warmup SELECT '1' https://tok@host/ Authorization: Bearer abc Password=xyz");

        // Catastrophic backtracking attacks against old SqlStatementRegex and U1-01 quoted-key O(N^2) attack:
        string adversarialSql = "SELECT " + string.Concat(Enumerable.Repeat("'a', ", 3000)) + "tail_without_from";
        string adversarialLong = "SELECT " + new string('a', 50_000);
        string adversarialRepeatedSelect = string.Concat(Enumerable.Repeat("SELECT col ", 3000)) + "tail_without_from";
        string adversarialEscapedQuotes = "\"" + string.Concat(Enumerable.Repeat("\\\"", 25_000));

        // Retry up to 5 attempts and take the best elapsed time so an isolated GC/scheduler pause
        // during parallel test execution does not masquerade as a ReDoS regression.
        TimeSpan budget = TimeSpan.FromMilliseconds(50);
        TimeSpan bestElapsed = TimeSpan.MaxValue;
        string s1 = string.Empty, s2 = string.Empty, s3 = string.Empty, s4 = string.Empty;
        for (int attempt = 0; attempt < 5; attempt++)
        {
            Stopwatch sw = Stopwatch.StartNew();
            s1 = LogRedactor.Sanitize(adversarialSql, 256);
            s2 = LogRedactor.Sanitize(adversarialLong, 256);
            s3 = LogRedactor.Sanitize(adversarialRepeatedSelect, 256);
            s4 = LogRedactor.Sanitize(adversarialEscapedQuotes, 256);
            sw.Stop();
            if (sw.Elapsed < bestElapsed)
            {
                bestElapsed = sw.Elapsed;
            }

            if (bestElapsed < budget)
            {
                break;
            }
        }

        Assert.True(bestElapsed < budget, $"LogRedactor took {bestElapsed.TotalMilliseconds:F1}ms (best of 5; possible ReDoS!).");
        Assert.Contains("[SQL_REDACTED]", s1, StringComparison.Ordinal);
        Assert.NotEmpty(s2);
        Assert.NotEmpty(s3);
        Assert.NotEmpty(s4);

        // U1-01: Truncated / unclosed sensitive JSON value MUST still be redacted!
        string truncatedJson = "{\"api_key\": \"sk_live_SECRET_TRUNCATED_VALUE";
        string scrubbedTruncated = LogRedactor.Sanitize(truncatedJson, 512);
        Assert.DoesNotContain("sk_live_SECRET_TRUNCATED_VALUE", scrubbedTruncated, StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", scrubbedTruncated, StringComparison.Ordinal);

        // Single-token URI, connection strings, mid-line headers, U1-05 multi-cookie & X-Sign-V1-Prod/X-Ecom-Signature, CR/LF injection
        string dirty =
            "Call https://ghp_SingleTokenSecret99@github.com/org/repo " +
            "Server=db.prod.internal;User Id=sa;Pwd=SuperPwd1;Password=SuperPwd2;Host=10.1.2.3 " +
            "X-Maguire-Api-Key: mag_secret_key_123 X-Api-Key: api_secret_456 Authorization: Bearer bearer_tok_789 " +
            "Cookie: pref=light; maguire_sid=COOKIE_SECRET_42; csrf=CSRF_SECRET_99 " +
            "Set-Cookie: sid=SET_COOKIE_SECRET_88; Path=/; HttpOnly " +
            "X-Sign-V1-Prod: prod_sig_secret_77 X-Ecom-Signature: ecom_sig_secret_66\r\n" +
            "FORGED_LOG_LINE";

        string clean = LogRedactor.Sanitize(dirty, 2048);

        Assert.DoesNotContain("ghp_SingleTokenSecret99", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("db.prod.internal", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("SuperPwd1", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("SuperPwd2", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("10.1.2.3", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("mag_secret_key_123", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("api_secret_456", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("bearer_tok_789", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("COOKIE_SECRET_42", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("CSRF_SECRET_99", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("SET_COOKIE_SECRET_88", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("prod_sig_secret_77", clean, StringComparison.Ordinal);
        Assert.DoesNotContain("ecom_sig_secret_66", clean, StringComparison.Ordinal);
        Assert.DoesNotContain('\r', clean);
        Assert.DoesNotContain('\n', clean);
        Assert.Contains("[REDACTED]", clean, StringComparison.Ordinal);
    }

    [Fact]
    public async Task BoundedByteBudgetSink_Prevents_Template_Injection_Redacts_Destructured_Objects_And_Defers_Dispose_On_Timeout()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // 1. Template injection ({0}, {evil}, {Message}) + destructured sensitive property redaction BEFORE formatting
        List<LogEvent> captured = [];
        CapturingSink captureSink = new(captured);
        using (BoundedByteBudgetSink sink = new(captureSink, new BoundedSerilogOptions { QueueCapacity = 16, MaxEventBytes = 2048 }))
        using (Logger logger = new LoggerConfiguration().MinimumLevel.Information().WriteTo.Sink(sink).CreateLogger())
        {
            logger.Information(
                "Untrusted payload {UserInput} with {@Nested} and {Password}",
                "literal {0} {evil} {Message}",
                new { Safe = "ok", ApiKey = "NestedSecretValue", Deep = new { L1 = new { L2 = new { L3 = new { L4 = new { L5 = "too-deep" } } } } } },
                "RawPasswordProp");
        }

        LogEvent emitted = Assert.Single(captured);
        Assert.Equal("{Message}", emitted.MessageTemplate.Text);
        string rendered = emitted.RenderMessage();
        Assert.Contains("{0}", rendered, StringComparison.Ordinal);
        Assert.Contains("{evil}", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("NestedSecretValue", rendered, StringComparison.Ordinal);
        Assert.DoesNotContain("RawPasswordProp", rendered, StringComparison.Ordinal);
        Assert.Contains("[...]", rendered, StringComparison.Ordinal); // Depth cap enforced!

        // 2. Safe deferred disposal when stalled downstream sink exceeds FlushTimeoutMs!
        StalledDisposableSink stalled = new();
        BoundedByteBudgetSink timeoutSink = new(stalled, new BoundedSerilogOptions { FlushTimeoutMs = 50, QueueCapacity = 8 });
        using (Logger logger = new LoggerConfiguration().MinimumLevel.Information().WriteTo.Sink(timeoutSink).CreateLogger())
        {
            logger.Information("blocked event");
        }

        await stalled.EmitStarted.WaitAsync(TimeSpan.FromSeconds(5), ct);

        // Dispose returns after bounded FlushTimeoutMs WITHOUT disposing stalled while Emit() is still running!
        timeoutSink.Dispose();
        Assert.False(stalled.DisposedWhileEmitting, "Downstream sink was disposed concurrently while Emit() was still executing!");
        Assert.False(stalled.IsDisposed, "Downstream sink must not be disposed before blocked Emit() exits.");

        // Once Emit() unblocks, deferred continuation disposes downstream cleanly!
        stalled.UnblockEmit();
        await stalled.DisposedSignal.WaitAsync(TimeSpan.FromSeconds(5), ct);
        Assert.True(stalled.IsDisposed);
        Assert.False(stalled.DisposedWhileEmitting);
    }

    [Fact]
    public void FaultIsolatedExecutionObserver_Starts_And_Stops_W3C_Activity_Spans_With_LowCardinality_Tags()
    {
        List<Activity> startedActivities = [];
        List<Activity> stoppedActivities = [];

        using ActivityListener listener = new()
        {
            ShouldListenTo = source => source.Name == RuntimeTelemetry.InstrumentationName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = activity => startedActivities.Add(activity),
            ActivityStopped = activity => stoppedActivities.Add(activity),
        };
        ActivitySource.AddActivityListener(listener);

        using RuntimeTelemetry telemetry = new();
        FaultIsolatedExecutionObserver observer = new([], telemetry);

        RunId runId = new(101);
        GlobalTaskId taskId = new(202);
        AttemptEpoch epoch = new(1);

        ExecutionInfo runStart = new(ExecutionStage.Run, DateTimeOffset.UtcNow, runId: runId);
        ExecutionInfo taskStart = new(ExecutionStage.TaskAttempt, DateTimeOffset.UtcNow, runId: runId, taskId: taskId, attempt: epoch);
        ExecutionInfo reqStart = new(ExecutionStage.PhysicalRequest, DateTimeOffset.UtcNow, runId: runId, taskId: taskId, attempt: epoch, requestId: 303);

        observer.OnStarted(in runStart);
        observer.OnStarted(in taskStart);
        observer.OnStarted(in reqStart);

        ExecutionOutcome reqEnd = new(ExecutionStage.PhysicalRequest, ExecutionOutcomeKind.Succeeded, 5.0, runId: runId, taskId: taskId, attempt: epoch, requestId: 303);
        ExecutionOutcome taskEnd = new(ExecutionStage.TaskAttempt, ExecutionOutcomeKind.Failed, 10.0, errorCategory: "Timeout", runId: runId, taskId: taskId, attempt: epoch);
        ExecutionOutcome runEnd = new(ExecutionStage.Run, ExecutionOutcomeKind.Succeeded, 20.0, runId: runId);

        observer.OnCompleted(in reqEnd);
        observer.OnCompleted(in taskEnd);
        observer.OnCompleted(in runEnd);

        Assert.Equal(3, startedActivities.Count);
        Assert.Equal(3, stoppedActivities.Count);

        HashSet<string> allowedTags = ["maguire.stage", "maguire.outcome", "maguire.wait_reason"];
        foreach (Activity act in stoppedActivities)
        {
            Assert.NotEmpty(act.TagObjects);
            foreach (KeyValuePair<string, object?> tag in act.TagObjects)
            {
                Assert.Contains(tag.Key, allowedTags);
            }
        }

        Activity failedTaskSpan = Assert.Single(stoppedActivities, static a => a.OperationName == "maguire.task_attempt");
        Assert.Equal(ActivityStatusCode.Error, failedTaskSpan.Status);
    }

    // -------------------------------------------------------------------------
    // 7. WP04 Parsing Hardening (JSON, HTML, XML, CSV)
    // -------------------------------------------------------------------------

    [Fact]
    public async Task Parsing_Hardening_Enforces_Json_CustomTypeInfo_Depth_ArrayStream_Html_Allowlist_Xml_SinglePass_And_Csv_Caps()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;

        // 7a. JsonContentParser: enforces MaxDepth & MaxPayloadBytes even with custom JsonTypeInfo on streaming ResponseBody + ParseArrayAsync!
        JsonContentParser strictJson = new(new JsonParserOptions { MaxDepth = 2, MaxPayloadBytes = 128 });
        byte[] tooDeep = Encoding.UTF8.GetBytes("{\"name\":\"a\",\"child\":{\"name\":\"b\",\"child\":{\"name\":\"c\"}}}");
        using (ResponseBody streamBody = ResponseBody.FromStream(new MemoryStream(tooDeep)))
        {
            await Assert.ThrowsAsync<JsonException>(() =>
                strictJson.ParseAsync(streamBody, WaveU1JsonContext.Default.JsonDepthItem, ct).AsTask());
        }

        byte[] tooLarge = Encoding.UTF8.GetBytes("{\"name\":\"" + new string('x', 200) + "\"}");
        using (ResponseBody largeBody = ResponseBody.FromStream(new MemoryStream(tooLarge)))
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                strictJson.ParseAsync(largeBody, WaveU1JsonContext.Default.JsonDepthItem, ct).AsTask());
        }

        JsonContentParser arrayParser = new(new JsonParserOptions { MaxDepth = 4, MaxPayloadBytes = 1024 });
        byte[] jsonArray = Encoding.UTF8.GetBytes("[{\"name\":\"one\"},{\"name\":\"two\"}]");
        using (ResponseBody arrayBody = ResponseBody.FromStream(new MemoryStream(jsonArray)))
        {
            List<JsonDepthItem> items = [];
            await foreach (JsonDepthItem item in arrayParser.ParseSequenceAsync(arrayBody, WaveU1JsonContext.Default.JsonDepthItem, ct))
            {
                items.Add(item);
            }

            Assert.Equal(2, items.Count);
            Assert.Equal("one", items[0].Name);
            Assert.Equal("two", items[1].Name);
        }

        // U1-03: Reject trailing garbage and concatenated JSON objects in ParseSpan, ParseAsync, and ParseNdjsonAsync!
        Assert.ThrowsAny<JsonException>(() => arrayParser.ParseSpan<JsonDepthItem>("{\"name\":\"a\"} garbage"u8));
        Assert.ThrowsAny<JsonException>(() => arrayParser.ParseSpan<JsonDepthItem>("{\"name\":\"a\"}{\"name\":\"b\"}"u8));
        using (ResponseBody trailingBody = ResponseBody.FromMemory("{\"name\":\"a\"}{\"name\":\"b\"}"u8.ToArray()))
        {
            await Assert.ThrowsAnyAsync<JsonException>(() =>
                arrayParser.ParseAsync(trailingBody, WaveU1JsonContext.Default.JsonDepthItem, ct).AsTask());
        }

        using (MemoryStream badNdjson = new(Encoding.UTF8.GetBytes("{\"name\":\"ok\"}\n{\"name\":\"a\"}{\"name\":\"b\"}\n")))
        {
            await Assert.ThrowsAnyAsync<JsonException>(async () =>
            {
                await foreach (JsonDepthItem _ in arrayParser.ParseNdjsonAsync(badNdjson, WaveU1JsonContext.Default.JsonDepthItem, ct))
                {
                }
            });
        }

        // 7b. HtmlContentParser: strict http/https allowlist (no ftp:/gopher:/telnet:), hardened <base href>, MaxDocumentBytes, MaxSelectorLength
        using HtmlContentParser htmlParser = new(new HtmlParserOptions { MaxDocumentBytes = 2048, MaxSelectorLength = 32 });
        byte[] htmlDoc = """
            <html>
              <head><base href="https://cdn.example.com/sub/"></head>
              <body>
                <a href="page.html">rel</a>
                <a href="//img.example.com/a.png">proto-rel</a>
                <a href="ftp://files.example.com/a.zip">ftp</a>
                <a href="gopher://old.example.com/1">gopher</a>
                <a href="telnet://host.example.com">telnet</a>
              </body>
            </html>
            """u8.ToArray();

        using (HtmlDocumentResult doc = await htmlParser.ParseAsync(htmlDoc, new Uri("https://shop.example.com/"), ct))
        {
            IReadOnlyList<Uri> links = doc.SelectResolvedLinks();
            Assert.Equal(2, links.Count);
            Assert.Equal(new Uri("https://cdn.example.com/sub/page.html"), links[0]);
            Assert.Equal(new Uri("https://img.example.com/a.png"), links[1]);

            Assert.Throws<FormatException>(() => doc.SelectText(new string('a', 40)));
        }

        // Malicious <base href="file:///etc/"> must be ignored!
        byte[] badBaseHtml = "<html><head><base href=\"file:///etc/\"></head><body><a href=\"safe\">ok</a></body></html>"u8.ToArray();
        using (HtmlDocumentResult badBaseDoc = await htmlParser.ParseAsync(badBaseHtml, new Uri("https://shop.example.com/"), ct))
        {
            Uri single = Assert.Single(badBaseDoc.SelectResolvedLinks());
            Assert.Equal(new Uri("https://shop.example.com/safe"), single);
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            htmlParser.ParseAsync(new byte[3000], ct: ct).AsTask());

        // 7c. XmlContentParser: single-pass DTD prohibit + MaxCharactersFromEntities=1 + MaxStreamBytes
        XmlContentParser xmlParser = new(new XmlParserOptions { MaxDepth = 4, MaxStreamBytes = 128 });
        byte[] xmlDtd = "<!DOCTYPE a [<!ENTITY x \"1\">]><a>&x;</a>"u8.ToArray();
        Assert.Throws<XmlException>(() => xmlParser.ParseDocument(xmlDtd));

        byte[] xmlTooBig = Encoding.UTF8.GetBytes("<r>" + new string('a', 200) + "</r>");
        Assert.Throws<XmlException>(() => xmlParser.ParseDocument(xmlTooBig));

        // Non-seekable stream works in single forward-only pass!
        using NonSeekableReadStream nonSeekXml = new("<root><v>ok</v></root>"u8.ToArray());
        var parsedXml = await xmlParser.ParseDocumentAsync(nonSeekXml, ct);
        Assert.Equal("ok", parsedXml.Root?.Element("v")?.Value);

        // 7d. CsvContentParser: MaxStreamBytes, MaxFieldCount, MaxRecordBytes, IncludeValuesInExceptions = false
        CsvContentParser csvCapFields = new(new CsvParserOptions { MaxFieldCount = 2 });
        using (MemoryStream tooManyCols = new(Encoding.UTF8.GetBytes("a,b,c\n1,2,3\n")))
        {
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await foreach (var _ in csvCapFields.ParseRowsAsync(tooManyCols, ct))
                {
                }
            });
        }

        CsvContentParser csvCapBytes = new(new CsvParserOptions { MaxStreamBytes = 16 });
        using (MemoryStream tooBigCsv = new(Encoding.UTF8.GetBytes("a,b\n" + new string('x', 64) + ",1\n")))
        {
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await foreach (var _ in csvCapBytes.ParseRowsAsync(tooBigCsv, ct))
                {
                }
            });
        }

        // IncludeValuesInExceptions = false: malformed numeric value MUST NOT leak raw secret value in exception!
        CsvContentParser csvPlain = new();
        using MemoryStream badCellCsv = new(Encoding.UTF8.GetBytes("Name,Amount\nitem,SECRET_CELL_VALUE_999\n"));
        FormatException formatEx = await Assert.ThrowsAsync<FormatException>(async () =>
        {
            await foreach (PlainCsvRow _ in csvPlain.ParseRecordsAsync<PlainCsvRow>(badCellCsv, ct))
            {
            }
        });
        Assert.DoesNotContain("SECRET_CELL_VALUE_999", formatEx.ToString(), StringComparison.Ordinal);
        Assert.Null(formatEx.InnerException);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private sealed record SealedPureDto(string Sku, decimal Price, DateTimeOffset Timestamp);

    private sealed class PolymorphicBox
    {
        public object? Payload { get; set; }
    }

    private sealed class CyclicSafeDto
    {
        public string Label { get; set; } = string.Empty;
        public CyclicSafeDto? Next { get; set; }
    }

    private sealed class PlainCsvRow
    {
        public string Name { get; set; } = string.Empty;
        public decimal Amount { get; set; }
    }

    private sealed class MaliciousStringList : List<string>
    {
        private readonly Action _leak = static () => { };
        public void Invoke() => _leak();
    }

    private sealed record SealedParentWithList(List<string> Items);

    private class BaseWithPrivateAction
    {
        private readonly Action _hiddenCallback = static () => { };
        public void Run() => _hiddenCallback();
    }

    private sealed class DerivedWithBasePrivateAction : BaseWithPrivateAction
    {
        public string Name { get; init; } = "derived";
    }

    private class BaseWithPrivateObject(object? secret)
    {
        private readonly object? _hiddenObject = secret;
        public bool HasSecret => _hiddenObject is not null;
    }

    private sealed class SealedDerivedWithBasePrivateObject(object? secret) : BaseWithPrivateObject(secret);

    private sealed class BagListWithPayload : List<string>
    {
        public object? Payload { get; set; }
    }

    private sealed class DelegateHoldingComparer(Func<string, int> hashFn) : IEqualityComparer<string>
    {
        public bool Equals(string? x, string? y) => string.Equals(x, y, StringComparison.Ordinal);
        public int GetHashCode(string obj) => hashFn(obj);
    }

    private sealed class RecordingExecutionObserver : IExecutionObserver
    {
        public List<ExecutionOutcome> Outcomes { get; } = [];
        public void OnStarted(in ExecutionInfo info) { }
        public void OnCompleted(in ExecutionOutcome outcome) => Outcomes.Add(outcome);
    }

    private sealed class TrackingMemoryOwner(byte[] raw) : IMemoryOwner<byte>
    {
        public byte[] RawArray { get; } = raw;
        public int DisposeCount { get; private set; }
        public Memory<byte> Memory => RawArray;
        public void Dispose() => DisposeCount++;
    }

    private sealed class NonSeekableReadStream(byte[] data) : Stream
    {
        private int _pos;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => _pos; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override int Read(byte[] buffer, int offset, int count)
        {
            int n = Math.Min(count, data.Length - _pos);
            if (n <= 0)
            {
                return 0;
            }

            Array.Copy(data, _pos, buffer, offset, n);
            _pos += n;
            return n;
        }
        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int n = Math.Min(buffer.Length, data.Length - _pos);
            if (n <= 0)
            {
                return ValueTask.FromResult(0);
            }

            data.AsSpan(_pos, n).CopyTo(buffer.Span);
            _pos += n;
            return ValueTask.FromResult(n);
        }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class DelegateTransport(
        Func<PreparedRequest, TransportContext, CancellationToken, ValueTask<TransportResponse>> handler) : ITransport
    {
        public ValueTask<TransportResponse> SendAsync(PreparedRequest request, TransportContext context, CancellationToken ct = default) =>
            handler(request, context, ct);
    }

    private sealed class CapturingSink(List<LogEvent> list) : ILogEventSink
    {
        public void Emit(LogEvent logEvent)
        {
            lock (list)
            {
                list.Add(logEvent);
            }
        }
    }

    private sealed class StalledDisposableSink : ILogEventSink, IDisposable
    {
        private readonly ManualResetEventSlim _unblock = new(false);
        private readonly TaskCompletionSource _emitStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _disposedSignal = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _inEmit;
        private int _disposed;
        private int _disposedWhileEmitting;

        public Task EmitStarted => _emitStarted.Task;
        public Task DisposedSignal => _disposedSignal.Task;
        public bool IsDisposed => Volatile.Read(ref _disposed) != 0;
        public bool DisposedWhileEmitting => Volatile.Read(ref _disposedWhileEmitting) != 0;

        public void UnblockEmit() => _unblock.Set();

        public void Emit(LogEvent logEvent)
        {
            Interlocked.Exchange(ref _inEmit, 1);
            try
            {
                _emitStarted.TrySetResult();
                _unblock.Wait(TimeSpan.FromSeconds(10));
            }
            finally
            {
                Interlocked.Exchange(ref _inEmit, 0);
            }
        }

        public void Dispose()
        {
            if (Volatile.Read(ref _inEmit) != 0)
            {
                Interlocked.Exchange(ref _disposedWhileEmitting, 1);
            }

            Interlocked.Exchange(ref _disposed, 1);
            _disposedSignal.TrySetResult();
        }
    }

    private sealed class ManualTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        private DateTimeOffset _now = utcNow;
        public override DateTimeOffset GetUtcNow() => _now;
        public void Advance(TimeSpan delta) => _now += delta;
    }

    private sealed class ObservableDelayTimeProvider(DateTimeOffset utcNow, Action onDelayStarted) : TimeProvider
    {
        private readonly ConcurrentBag<ManualTimer> _timers = [];
        public override DateTimeOffset GetUtcNow() => utcNow;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            ManualTimer timer = new(callback, state);
            _timers.Add(timer);
            onDelayStarted();
            return timer;
        }

        public void ReleaseAllDelays()
        {
            foreach (ManualTimer timer in _timers)
            {
                timer.Fire();
            }
        }

        private sealed class ManualTimer(TimerCallback callback, object? state) : ITimer
        {
            private int _fired;
            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Fire()
            {
                if (Interlocked.Exchange(ref _fired, 1) == 0)
                {
                    callback(state);
                }
            }
            public void Dispose() { }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class RawHttpStubServer : IAsyncDisposable
    {
        private readonly TcpListener _listener;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _acceptLoop;

        private RawHttpStubServer(TcpListener listener, Func<string, byte[]> responder)
        {
            _listener = listener;
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;
            Authority = $"127.0.0.1:{port}";
            BaseUri = new Uri($"http://{Authority}", UriKind.Absolute);
            _acceptLoop = Task.Run(() => LoopAsync(responder, _cts.Token));
        }

        public string Authority { get; }
        public Uri BaseUri { get; }

        public static RawHttpStubServer Start(Func<string, byte[]> responder)
        {
            TcpListener listener = new(IPAddress.Loopback, 0);
            listener.Start();
            return new RawHttpStubServer(listener, responder);
        }

        private async Task LoopAsync(Func<string, byte[]> responder, CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    break;
                }

                _ = Task.Run(async () =>
                {
                    using TcpClient c = client;
                    try
                    {
                        await using NetworkStream ns = c.GetStream();
                        byte[] buf = new byte[4096];
                        int read = await ns.ReadAsync(buf, ct).ConfigureAwait(false);
                        string reqText = Encoding.ASCII.GetString(buf, 0, Math.Max(0, read));
                        byte[] responseBytes = responder(reqText);
                        await ns.WriteAsync(responseBytes, ct).ConfigureAwait(false);
                    }
                    catch
                    {
                    }
                }, ct);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync().ConfigureAwait(false);
            _listener.Stop();
            try
            {
                await _acceptLoop.ConfigureAwait(false);
            }
            catch
            {
            }

            _cts.Dispose();
        }
    }

    private static byte[] CompressPayload(byte[] raw, string encoding)
    {
        using MemoryStream output = new();
        Stream compressor = encoding switch
        {
            "gzip" => new GZipStream(output, CompressionLevel.SmallestSize, leaveOpen: true),
            "deflate" => new ZLibStream(output, CompressionLevel.SmallestSize, leaveOpen: true),
            "br" => new BrotliStream(output, CompressionLevel.SmallestSize, leaveOpen: true),
            _ => throw new NotSupportedException(encoding),
        };
        using (compressor)
        {
            compressor.Write(raw, 0, raw.Length);
        }

        return output.ToArray();
    }

    private static byte[] BuildRawHttpResponse(int statusCode, byte[] body, string extraHeaders)
    {
        string reason = statusCode == 206 ? "Partial Content" : "OK";
        string header = $"HTTP/1.1 {statusCode} {reason}\r\n{extraHeaders}Content-Length: {body.Length}\r\nConnection: close\r\n\r\n";
        byte[] headerBytes = Encoding.ASCII.GetBytes(header);
        byte[] full = new byte[headerBytes.Length + body.Length];
        Buffer.BlockCopy(headerBytes, 0, full, 0, headerBytes.Length);
        Buffer.BlockCopy(body, 0, full, headerBytes.Length, body.Length);
        return full;
    }

    private static RequestExecutionContext MakeExecContext(string tenant, ISessionHandle? session, CancellationToken ct) =>
        new(
            new TenantId(tenant),
            new SolutionId("sol-u1"),
            new SpiderId("sp-u1"),
            new SpiderVersionId("Pkg", "1.0.0", "sha256:1"),
            new RunId(1),
            new GlobalTaskId(1),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            Session: session,
            CancellationToken: ct);

    private static TransportResponse MakeRedirectResponse(Uri fromUri, string location) =>
        new(
            new TransportMetadata(
                302,
                fromUri,
                new ReadOnlyDictionary<string, IReadOnlyList<string>>(
                    new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["Location"] = [location],
                    }),
                null,
                0,
                "HTTP/1.1",
                new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
            ResponseBody.Empty());

    private static TransportResponse MakeOkResponse(Uri uri, string body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(body);
        return new TransportResponse(
            new TransportMetadata(
                200,
                uri,
                new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase),
                "text/plain",
                bytes.Length,
                "HTTP/1.1",
                new TransportTimings(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero, DateTimeOffset.UtcNow, DateTimeOffset.UtcNow)),
            ResponseBody.FromMemory(bytes));
    }
}
