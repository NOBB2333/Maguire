using System.Buffers;
using System.Reflection;
using System.Text;
using Maguire.Abstractions;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Unit.Contracts;

public sealed class OwnershipAndEffectsContractTests
{
    private sealed record ValidPriceDto(string Sku, decimal Price, DateTimeOffset ObservedAtUtc);

    private sealed class BadDtoWithDelegate
    {
        public string Name { get; init; } = string.Empty;
        public Func<int>? Callback { get; init; }
    }

    private sealed class BadDtoWithHttpClient
    {
        public HttpClient? Client { get; init; }
    }

    private sealed class BadDtoWithStream
    {
        public Stream? BodyStream { get; init; }
    }

    private sealed class BadDtoWithType
    {
        public Type? TargetType { get; init; }
    }

    private sealed class ThrowingDisposeStream : MemoryStream
    {
        public bool WasDisposed { get; private set; }

        public override ValueTask DisposeAsync()
        {
            WasDisposed = true;
            base.Dispose();
            return ValueTask.FromException(new IOException("simulated dispose failure"));
        }
    }

    private sealed class FakeMemoryOwner(int capacity) : IMemoryOwner<byte>
    {
        private readonly byte[] _buffer = new byte[capacity];
        public int DisposeCount { get; private set; }

        public Memory<byte> Memory => _buffer;

        public void Dispose() => DisposeCount++;
    }

    [Fact]
    public async Task ResponseBody_Enforces_SingleOwner_Consumption_And_Guaranteed_Single_ByteRelease()
    {
        long releasedTotal = 0;
        int releaseCalls = 0;

        FakeMemoryOwner owner = new(1024);
        "hello"u8.CopyTo(owner.Memory.Span);

        ResponseBody buffered = ResponseBody.FromMemoryOwner(
            owner,
            length: 5,
            onBytesReleased: bytes =>
            {
                Interlocked.Increment(ref releaseCalls);
                Interlocked.Add(ref releasedTotal, bytes);
            },
            reservedBytes: 1024);

        Assert.Equal("hello", Encoding.UTF8.GetString(buffered.ConsumeBuffered().Span));
        Assert.True(buffered.IsConsumed);

        // Second read MUST be rejected
        Assert.Throws<InvalidOperationException>(() => buffered.ConsumeBuffered());
        Assert.Throws<InvalidOperationException>(() => buffered.TransferBuffered(out _));

        // Idempotent disposal fires onBytesReleased exactly once
        await buffered.DisposeAsync();
        await buffered.DisposeAsync();
        buffered.Dispose();

        Assert.Equal(1, releaseCalls);
        Assert.Equal(1024, releasedTotal);
        Assert.Equal(1, owner.DisposeCount);
        Assert.Throws<ObjectDisposedException>(() => buffered.ConsumeBuffered());
    }

    [Fact]
    public async Task ResponseBody_Ownership_Transfer_Prevents_DoubleDispose_And_Fires_Release_Even_On_Stream_Dispose_Failure()
    {
        int transferredOwnerReleaseCalls = 0;
        FakeMemoryOwner owner = new(256);
        ResponseBody transferable = ResponseBody.FromMemoryOwner(
            owner,
            length: 16,
            onBytesReleased: _ => Interlocked.Increment(ref transferredOwnerReleaseCalls),
            reservedBytes: 256);

        _ = transferable.TransferBuffered(out IMemoryOwner<byte>? takenOwner);
        Assert.Same(owner, takenOwner);

        // Disposing ResponseBody after transfer MUST NOT dispose the transferred IMemoryOwner
        await transferable.DisposeAsync();
        Assert.Equal(0, owner.DisposeCount);
        Assert.Equal(1, transferredOwnerReleaseCalls);
        takenOwner!.Dispose();
        Assert.Equal(1, owner.DisposeCount);

        // Stream whose DisposeAsync throws MUST still release byte credits once
        int streamReleaseCalls = 0;
        long streamReleasedBytes = 0;
        ThrowingDisposeStream badStream = new();
        ResponseBody streaming = ResponseBody.FromStream(
            badStream,
            knownLength: 512,
            onBytesReleased: bytes =>
            {
                Interlocked.Increment(ref streamReleaseCalls);
                Interlocked.Add(ref streamReleasedBytes, bytes);
            },
            reservedBytes: 512);

        _ = streaming.OpenStream();
        await Assert.ThrowsAsync<IOException>(async () => await streaming.DisposeAsync());
        Assert.True(badStream.WasDisposed);
        Assert.Equal(1, streamReleaseCalls);
        Assert.Equal(512, streamReleasedBytes);
    }

    [Fact]
    public void PersistenceContractValidator_Rejects_NonDurable_CLR_Types_And_Closures_D01()
    {
        Assert.True(PersistenceContractValidator.ValidateObject(new ValidPriceDto("SKU-1", 19.99m, DateTimeOffset.UtcNow)).IsValid);

        int captured = 42;
        Func<int> closureLambda = () => captured + 1;

        Assert.False(PersistenceContractValidator.ValidateObject(closureLambda).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(closureLambda.Target).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new BadDtoWithDelegate { Name = "x", Callback = closureLambda }).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new BadDtoWithHttpClient { Client = new HttpClient() }).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new BadDtoWithStream { BodyStream = new MemoryStream() }).IsValid);
        Assert.False(PersistenceContractValidator.ValidateObject(new BadDtoWithType { TargetType = typeof(ValidPriceDto) }).IsValid);

        Assert.False(PersistenceContractValidator.ValidateType(typeof(HttpRequestMessage)).IsValid);
        Assert.False(PersistenceContractValidator.ValidateType(typeof(CancellationToken)).IsValid);
        Assert.False(PersistenceContractValidator.ValidateType(typeof(Task<string>)).IsValid);
        Assert.Throws<InvalidOperationException>(() => PersistenceContractValidator.ValidateOrThrow(closureLambda));
    }

    [Fact]
    public async Task TaskEffects_Supports_NonMutuallyExclusive_Batching_Across_All_Effect_Types()
    {
        FakeSpiderClient client = new();
        FakeSpiderSession session = new();
        SpiderContext ctx = new(
            new TenantId("t1"),
            new SolutionId("s1"),
            new SpiderId("catalog"),
            new SpiderVersionId("Catalog.Pkg", "1.0.0", "sha256:abc"),
            new RunId(100),
            new GlobalTaskId(200),
            new AttemptEpoch(1),
            client,
            session);

        CancellationToken ct = TestContext.Current.CancellationToken;
        await ctx.EmitResultAsync(new ValidPriceDto("SKU-1", 9.9m, DateTimeOffset.UtcNow), businessKey: "SKU-1", cancellationToken: ct);
        await ctx.EmitResultAsync(new ValidPriceDto("SKU-2", 19.9m, DateTimeOffset.UtcNow), businessKey: "SKU-2", cancellationToken: ct);
        await ctx.EmitOperationAsync("price.detail", new ValidPriceDto("SKU-1", 9.9m, DateTimeOffset.UtcNow), cancellationToken: ct);
        await ctx.EmitRequestAsync(Request.Get("/page/2", handler: "parse.page", sourceId: "catalog"), cancellationToken: ct);
        await ctx.EmitAssetAsync(Request.Get("/img/1.jpg", sourceId: "catalog"), logicalName: "hero", cancellationToken: ct);
        await ctx.EmitAssetContentAsync("binary-image"u8.ToArray(), "image/png", "thumb.png", cancellationToken: ct);
        await ctx.EmitEventAsync("price.changed", new { Sku = "SKU-1", Price = 9.9m }, cancellationToken: ct);
        await ctx.SaveCheckpointAsync("page_cursor", new { Cursor = "c-42" }, sequenceNumber: 42, cancellationToken: ct);

        TaskEffects effects = ctx.BuildEffects();
        Assert.False(effects.IsEmpty);
        Assert.Equal(2, effects.Results.Count);
        Assert.Equal(2, effects.ChildTasks.Count);
        Assert.Single(effects.RemoteAssets);
        Assert.Single(effects.InlineAssets);
        Assert.Single(effects.DomainEvents);
        Assert.Single(effects.Checkpoints);
    }

    [Fact]
    public void Abstractions_And_Sdk_Contain_Zero_Middleware_Or_RequestPreparer_Types_D04()
    {
        Assembly[] assemblies =
        [
            typeof(MaguireFrameworkVersion).Assembly,
            typeof(MaguireSdkInfo).Assembly,
        ];

        string[] forbiddenTerms = ["Middleware", "RequestPreparer", "PrepareWith"];

        foreach (Assembly assembly in assemblies)
        {
            foreach (Type type in assembly.GetTypes())
            {
                foreach (string forbidden in forbiddenTerms)
                {
                    Assert.DoesNotContain(forbidden, type.FullName ?? type.Name, StringComparison.OrdinalIgnoreCase);
                }

                foreach (MethodInfo method in type.GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
                {
                    foreach (string forbidden in forbiddenTerms)
                    {
                        Assert.DoesNotContain(forbidden, method.Name, StringComparison.OrdinalIgnoreCase);
                    }
                }
            }
        }
    }

    [Fact]
    public async Task SpiderContext_ResolveSecretAsync_Links_Attempt_And_Call_CancellationTokens()
    {
        using CancellationTokenSource attemptCts = new();
        using CancellationTokenSource callCts = new();
        CancellationToken observedToken = CancellationToken.None;

        SpiderContext ctx = new(
            new TenantId("t1"),
            new SolutionId("s1"),
            new SpiderId("catalog"),
            new SpiderVersionId("Catalog.Pkg", "1.0.0", "sha256:abc"),
            new RunId(1),
            new GlobalTaskId(2),
            new AttemptEpoch(1),
            new FakeSpiderClient(),
            new FakeSpiderSession(),
            cancellationToken: attemptCts.Token,
            secretResolver: (_, token) =>
            {
                observedToken = token;
                return ValueTask.FromResult<string?>("resolved-secret");
            });

        // Passing a separate cancelable token must still honor attemptCts cancellation!
        string? secret = await ctx.ResolveSecretAsync("api-key-ref", callCts.Token);
        Assert.Equal("resolved-secret", secret);
        Assert.True(observedToken.CanBeCanceled);

        await attemptCts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ctx.ResolveSecretAsync("api-key-ref", callCts.Token).AsTask());
    }

    [Fact]
    public void RequestBuilder_Appends_QueryParameters_Before_Uri_Fragment()
    {
        RequestTarget target = RequestTarget.ForSource("src", "https://example.invalid/docs");
        RequestBuilder builder = new(target);
        builder.WithUri("/docs/page#section-2")
               .WithQuery("a", "1")
               .WithQuery("b", "two");

        RequestSpec spec = builder.BuildSpec();
        Assert.Equal("/docs/page?a=1&b=two#section-2", spec.RequestUri.OriginalString);

        RequestBuilder existingQuery = new(target);
        existingQuery.WithUri("https://example.invalid/docs?x=0#top")
                     .WithQuery("y", "9");
        Assert.Equal("https://example.invalid/docs?x=0&y=9#top", existingQuery.BuildSpec().RequestUri.AbsoluteUri);
    }

    private sealed class FakeSpiderClient : ISpiderClient
    {
        public ValueTask<SpiderResponse> SendAsync(RequestSpec request, CancellationToken ct = default) =>
            throw new NotSupportedException();

        public ValueTask<SpiderResponse> SendAsync(
            RequestTarget target,
            Action<RequestBuilder> configureAfterAdmission,
            CancellationToken ct = default) =>
            throw new NotSupportedException();
    }

    private sealed class FakeSpiderSession : ISpiderSession
    {
        public string? Id => "sess-1";
        public string AuthorizationScope => "default";
        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>();
        public ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default) => ValueTask.FromResult<string?>(null);
        public ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask InvalidateAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    }
}
