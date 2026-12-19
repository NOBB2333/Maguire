using System.Collections.Immutable;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ownership;
using Maguire.Generators;
using Maguire.Sdk;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Xunit;

namespace Maguire.Tests.Contract;

public sealed record PriceQueryInput(string Sku);
public sealed record PriceQueryResult(string Sku, decimal Price);
public sealed record CatalogPageItem(string Sku, decimal Price);
public sealed record CatalogPagePayload(IReadOnlyList<CatalogPageItem> Items, string? NextCursor);

/// <summary>
/// Real compiled Spider in the contract test assembly exercised through compile-time generated <c>ISpiderPackageRegistration</c>.
/// </summary>
[Spider("catalog")]
public sealed class CatalogContractSpider : Spider
{
    public override void Configure(SpiderMetadataBuilder builder)
    {
        builder.WithDefaultSource("catalog-api").WithDefaultAuthorizationScope("public");
    }

    [SpiderOperation("price.query", Description = "Direct return operation")]
    public async ValueTask<PriceQueryResult> QueryPriceAsync(
        PriceQueryInput input,
        SpiderContext context,
        CancellationToken ct)
    {
        PriceQueryResult? remote = await context.Http.SendJsonAsync<PriceQueryResult>(
            RequestTarget.ForSource("catalog-api", $"/price/{input.Sku}", context.Session.Id),
            req => req.WithMethod("GET").WithHeader("X-Signed-Nonce", "demo-nonce"),
            ct).ConfigureAwait(false);

        return remote ?? new PriceQueryResult(input.Sku, 0m);
    }

    [SpiderOperation("price.batch", Description = "Explicit EmitResultAsync operation")]
    public async ValueTask<PriceQueryResult> QueryBatchAsync(
        PriceQueryInput input,
        SpiderContext context,
        CancellationToken ct)
    {
        PriceQueryResult first = new($"{input.Sku}-A", 10.50m);
        PriceQueryResult second = new($"{input.Sku}-B", 20.75m);
        await context.EmitResultAsync(first, businessKey: first.Sku, cancellationToken: ct).ConfigureAwait(false);
        await context.EmitResultAsync(second, businessKey: second.Sku, cancellationToken: ct).ConfigureAwait(false);
        return first;
    }

    [SpiderHandler("parse.page", Description = "Declarative page handler")]
    public async ValueTask ParsePageAsync(
        SpiderResponse response,
        SpiderContext context,
        CancellationToken ct)
    {
        CatalogPagePayload? page = await response.ReadJsonAsync<CatalogPagePayload>(ct).ConfigureAwait(false);
        if (page is null)
        {
            return;
        }

        foreach (CatalogPageItem item in page.Items)
        {
            await context.EmitResultAsync(item, businessKey: item.Sku, cancellationToken: ct).ConfigureAwait(false);
            await context.EmitOperationAsync("price.query", new PriceQueryInput(item.Sku), businessKey: item.Sku, cancellationToken: ct).ConfigureAwait(false);
        }

        if (page.NextCursor is not null)
        {
            await context.EmitRequestAsync(
                Request.Get($"/catalog?cursor={page.NextCursor}", handler: "parse.page", sourceId: "catalog-api"),
                cancellationToken: ct).ConfigureAwait(false);
        }
    }
}

public sealed class SourceGeneratorContractTests
{
    [Fact]
    public async Task Compiled_CatalogSpider_Executes_Via_Generated_Static_Dispatcher_Without_DoubleEmit()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        SpiderPackageRegistrationAttribute regAttr = Assert.Single(
            typeof(CatalogContractSpider).Assembly.GetCustomAttributes<SpiderPackageRegistrationAttribute>());

        ISpiderPackageRegistration registration =
            (ISpiderPackageRegistration)Activator.CreateInstance(regAttr.RegistrationType)!;

        SpiderDefinition def = Assert.Single(registration.Spiders, static s => s.Id == "catalog");
        Assert.Equal("catalog-api", def.Metadata["default_source_id"]);
        Assert.Equal("public", def.Metadata["default_authorization_scope"]);

        Spider spiderInstance = def.Factory();
        Assert.IsType<CatalogContractSpider>(spiderInstance);

        // 1. Direct-return operation: emits 1 ResultEffect automatically and returns serialized JSON
        OperationDescriptor queryOp = Assert.Single(def.Operations, static o => o.Id == "price.query");
        StubSpiderClient http = new(new PriceQueryResult("SKU-100", 88.50m));
        SpiderContext ctx1 = CreateContext(http, ct);
        byte[] inputBytes = JsonSerializer.SerializeToUtf8Bytes(new PriceQueryInput("SKU-100"), SpiderJsonDefaults.Options);

        ReadOnlyMemory<byte>? outputBytes = await queryOp.Invoker(spiderInstance, inputBytes, ctx1, ct);
        Assert.NotNull(outputBytes);
        PriceQueryResult? decoded = JsonSerializer.Deserialize<PriceQueryResult>(outputBytes.Value.Span, SpiderJsonDefaults.Options);
        Assert.NotNull(decoded);
        Assert.Equal("SKU-100", decoded.Sku);
        Assert.Equal(88.50m, decoded.Price);
        Assert.Equal("demo-nonce", http.LastPreparedRequest?.EffectiveHeaders["X-Signed-Nonce"].Single());

        TaskEffects effects1 = ctx1.BuildEffects();
        Assert.Single(effects1.Results);

        // 2. Explicit EmitResultAsync operation: MUST NOT duplicate the returned value into Results
        OperationDescriptor batchOp = Assert.Single(def.Operations, static o => o.Id == "price.batch");
        SpiderContext ctx2 = CreateContext(http, ct);
        _ = await batchOp.Invoker(spiderInstance, inputBytes, ctx2, ct);

        TaskEffects effects2 = ctx2.BuildEffects();
        Assert.Equal(2, effects2.Results.Count);

        // 3. Handler dispatch: emits results, child operation tasks, and next-page declarative handler task
        HandlerDescriptor pageHandler = Assert.Single(def.Handlers, static h => h.Id == "parse.page");
        SpiderContext ctx3 = CreateContext(http, ct);
        CatalogPagePayload pagePayload = new(
            [new CatalogPageItem("SKU-1", 10m), new CatalogPageItem("SKU-2", 20m)],
            NextCursor: "cursor-2");
        byte[] pageJson = JsonSerializer.SerializeToUtf8Bytes(pagePayload, SpiderJsonDefaults.Options);
        await using SpiderResponse response = CreateJsonResponse(pageJson);

        await pageHandler.Invoker(spiderInstance, response, ctx3, ct);
        TaskEffects effects3 = ctx3.BuildEffects();
        Assert.Equal(2, effects3.Results.Count);
        Assert.Equal(3, effects3.ChildTasks.Count);
        Assert.Equal(2, effects3.ChildTasks.Count(static t => t.Task.Kind == TaskKind.Operation && t.Task.TargetName == "price.query"));
        Assert.Single(effects3.ChildTasks, static t => t.Task.Kind == TaskKind.Handler && t.Task.TargetName == "parse.page");
    }

    [Fact]
    public void Generator_Reports_MAG0001_On_Duplicate_Spider_Ids()
    {
        const string source = """
            using Maguire.Sdk;
            namespace TestAssembly;

            [Spider("dup")]
            public sealed class SpiderOne : Spider { }

            [Spider("dup")]
            public sealed class SpiderTwo : Spider { }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Assert.Contains(result.GeneratorDiagnostics, static d => d.Id == "MAG0001" && d.Severity == DiagnosticSeverity.Error);
        Assert.DoesNotContain(result.GeneratedFiles, static f => f.Contains("GeneratedSpiderPackageRegistration", StringComparison.Ordinal));
    }

    [Fact]
    public void Generator_Reports_MAG0002_On_Duplicate_Operation_And_Handler_Ids()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            [Spider("dup-members")]
            public sealed class DupMemberSpider : Spider
            {
                [SpiderOperation("op.same")]
                public ValueTask OpOne(SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.same")]
                public ValueTask OpTwo(SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderHandler("handler.same")]
                public ValueTask HandlerOne(SpiderResponse resp, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderHandler("handler.same")]
                public ValueTask HandlerTwo(SpiderResponse resp, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Assert.Equal(2, result.GeneratorDiagnostics.Count(static d => d.Id == "MAG0002" && d.Severity == DiagnosticSeverity.Error));
    }

    [Fact]
    public void Generator_Reports_MAG0004_On_Generic_Spider_Without_Emitting_Broken_Code()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            [Spider("generic-spider")]
            public sealed class GenericSpider<T> : Spider
            {
                [SpiderOperation("op.run")]
                public ValueTask RunAsync(SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Assert.Contains(result.GeneratorDiagnostics, static d => d.Id == "MAG0004" && d.Severity == DiagnosticSeverity.Error);
        Assert.DoesNotContain(result.GeneratedFiles, static f => f.Contains("GeneratedSpiderPackageRegistration", StringComparison.Ordinal));
    }

    [Fact]
    public void Generator_Reports_MAG0003_On_Empty_Whitespace_Or_Invalid_Identifiers()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            [Spider("   ")]
            public sealed class BadSpiderIdSpider : Spider
            {
                [SpiderOperation("")]
                public ValueTask OpEmpty(SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderHandler("bad/slash")]
                public ValueTask HandlerSlash(SpiderResponse resp, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Assert.Equal(3, result.GeneratorDiagnostics.Count(static d => d.Id == "MAG0003" && d.Severity == DiagnosticSeverity.Error));
    }

    [Fact]
    public void Generator_Reports_MAG0004_On_Invalid_Spider_Classes_And_Method_Signatures()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            [Spider("abstract-spider")]
            public abstract class AbstractSpider : Spider { }

            [Spider("nonpublic-spider")]
            internal sealed class InternalSpider : Spider { }

            [Spider("not-spider-base")]
            public sealed class PlainClass { }

            [Spider("no-default-ctor")]
            public sealed class NoCtorSpider : Spider
            {
                public NoCtorSpider(int x) { }
            }

            [Spider("bad-signatures")]
            public sealed class BadSignaturesSpider : Spider
            {
                [SpiderOperation("bad.op")]
                public string BadOp(int x) => x.ToString();

                [SpiderHandler("bad.handler")]
                public ValueTask<int> BadHandler(SpiderContext ctx) => ValueTask.FromResult(1);
            }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Assert.True(result.GeneratorDiagnostics.Count(static d => d.Id == "MAG0004" && d.Severity == DiagnosticSeverity.Error) >= 6);
    }

    [Fact]
    public void Generator_Emits_Compilable_ZeroWarning_Code_For_Valid_Spider()
    {
        const string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            public sealed record PingInput(string Message);
            public sealed record PingOutput(string Reply);

            [Spider("ping-valid")]
            public sealed class ValidPingSpider : Spider
            {
                [SpiderOperation("ping.echo")]
                public ValueTask<PingOutput> EchoAsync(PingInput input, SpiderContext ctx, CancellationToken ct) =>
                    ValueTask.FromResult(new PingOutput(input.Message));

                [SpiderOperation("ping.void")]
                public Task VoidAsync(SpiderContext ctx, CancellationToken ct) => Task.CompletedTask;

                [SpiderHandler("ping.handle")]
                public ValueTask HandleAsync(SpiderResponse resp, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.OutputCompilationDiagnostics.Where(static d => d.Severity is DiagnosticSeverity.Error or DiagnosticSeverity.Warning));
        Assert.Contains(result.GeneratedFiles, static f => f.Contains("GeneratedSpiderPackageRegistration", StringComparison.Ordinal));
    }

    [Fact]
    public void Generator_Reports_MAG0004_On_Recursive_Forbidden_Operation_Input_Types()
    {
        const string source = """
            using System;
            using System.Collections.Generic;
            using System.IO;
            using System.Net.Http;
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            public sealed class InnerWithClient
            {
                public HttpClient? Client { get; init; }
            }

            public sealed record NestedBadInput(InnerWithClient Nested);

            public sealed class CyclicSafeNode
            {
                public string Name { get; init; } = string.Empty;
                public CyclicSafeNode? Next { get; init; }
            }

            public sealed class PrimaryCtorCaptureBadInput(HttpClient client)
            {
                public string Describe() => client.BaseAddress?.Host ?? string.Empty;
            }

            [Spider("forbidden-inputs")]
            public sealed class ForbiddenInputSpider : Spider
            {
                [SpiderOperation("op.stream.list")]
                public ValueTask OpStreamList(List<Stream> input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.delegate.arr")]
                public ValueTask OpDelegateArray(Action[] input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.nested.client")]
                public ValueTask OpNestedClient(NestedBadInput input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.async.enum")]
                public ValueTask OpAsyncEnum(IAsyncEnumerable<string> input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.task.input")]
                public ValueTask OpTaskInput(Task<int> input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.dynamic.input")]
                public ValueTask OpDynamicInput(dynamic input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.primaryctor.capture")]
                public ValueTask OpPrimaryCtorCapture(PrimaryCtorCaptureBadInput input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                [SpiderOperation("op.bad.return.stream")]
                public ValueTask<Stream> OpBadReturnStream(SpiderContext ctx, CancellationToken ct) => ValueTask.FromResult<Stream>(Stream.Null);

                [SpiderOperation("op.bad.return.nested")]
                public Task<List<HttpClient>> OpBadReturnNested(SpiderContext ctx, CancellationToken ct) => Task.FromResult(new List<HttpClient>());

                [SpiderOperation("op.cyclic.safe")]
                public ValueTask OpCyclicSafe(CyclicSafeNode input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        GeneratorRunSummary result = RunGenerator(source);
        Diagnostic[] mag0004 = result.GeneratorDiagnostics
            .Where(static d => d.Id == "MAG0004" && d.Severity == DiagnosticSeverity.Error)
            .ToArray();

        // All 9 forbidden inputs/returns/primary-ctor captures rejected; CyclicSafeNode does NOT infinite-loop or falsely trigger!
        Assert.Equal(9, mag0004.Length);
        Assert.DoesNotContain(result.GeneratedFiles, static f => f.Contains("GeneratedSpiderPackageRegistration", StringComparison.Ordinal));
    }

    [Fact]
    public void Generator_Incremental_Codegen_Pipeline_Caches_Across_Comment_And_Whitespace_Edits()
    {
        const string sourceV1 = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            public sealed record CacheInput(string Key);

            [Spider("cache-spider")]
            public sealed class CacheSpider : Spider
            {
                [SpiderOperation("cache.op")]
                public ValueTask RunAsync(CacheInput input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        const string sourceV2 = """
            // Added leading comment shifting every single line number down!


            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;
            namespace TestAssembly;

            public sealed record CacheInput(string Key);

            // Another comment right above the Spider attribute
            [Spider("cache-spider")]
            public sealed class CacheSpider : Spider
            {
                [SpiderOperation("cache.op")]
                public ValueTask RunAsync(CacheInput input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
            }
            """;

        CancellationToken ct = TestContext.Current.CancellationToken;
        List<MetadataReference> references = BuildGeneratorReferences();
        SyntaxTree tree1 = CSharpSyntaxTree.ParseText(sourceV1, path: "CacheSpider.cs", cancellationToken: ct);
        CSharpCompilation compilation1 = CSharpCompilation.Create(
            "Maguire.IncrementalCacheTest",
            [tree1],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        ISourceGenerator generator = new MaguireRegistrationGenerator().AsSourceGenerator();
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            generators: [generator],
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

        driver = driver.RunGenerators(compilation1, ct);

        SyntaxTree tree2 = CSharpSyntaxTree.ParseText(sourceV2, path: "CacheSpider.cs", cancellationToken: ct);
        CSharpCompilation compilation2 = compilation1.ReplaceSyntaxTree(tree1, tree2);
        driver = driver.RunGenerators(compilation2, ct);

        GeneratorDriverRunResult runResult2 = driver.GetRunResult();
        GeneratorRunResult genResult2 = Assert.Single(runResult2.Results);

        Assert.True(genResult2.TrackedSteps.TryGetValue("MaguireSpiderCodegenModel", out ImmutableArray<IncrementalGeneratorRunStep> modelSteps));
        Assert.NotEmpty(modelSteps);
        Assert.All(
            modelSteps.SelectMany(static s => s.Outputs),
            static output => Assert.True(
                output.Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged,
                $"Expected Cached/Unchanged on comment-only line shift, got {output.Reason}."));
    }

    private static List<MetadataReference> BuildGeneratorReferences()
    {
        HashSet<string> referencePaths = new(StringComparer.OrdinalIgnoreCase);
        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (string path in tpa.Split(Path.PathSeparator))
            {
                if (!string.IsNullOrWhiteSpace(path) &&
                    !Path.GetFileName(path).StartsWith("Maguire.", StringComparison.OrdinalIgnoreCase))
                {
                    referencePaths.Add(path);
                }
            }
        }

        referencePaths.Add(typeof(RequestSpec).Assembly.Location);
        referencePaths.Add(typeof(Spider).Assembly.Location);
        return referencePaths.Select(static p => (MetadataReference)MetadataReference.CreateFromFile(p)).ToList();
    }

    private static GeneratorRunSummary RunGenerator(string source)
    {
        SyntaxTree syntaxTree = CSharpSyntaxTree.ParseText(source);

        HashSet<string> referencePaths = new(StringComparer.OrdinalIgnoreCase);
        if (AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") is string tpa)
        {
            foreach (string path in tpa.Split(Path.PathSeparator))
            {
                if (!string.IsNullOrWhiteSpace(path) &&
                    !Path.GetFileName(path).StartsWith("Maguire.", StringComparison.OrdinalIgnoreCase))
                {
                    referencePaths.Add(path);
                }
            }
        }

        referencePaths.Add(typeof(RequestSpec).Assembly.Location);
        referencePaths.Add(typeof(Spider).Assembly.Location);

        List<MetadataReference> references = referencePaths
            .Select(static p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .ToList();

        CSharpCompilation compilation = CSharpCompilation.Create(
            assemblyName: "Maguire.GeneratorTestAssembly",
            syntaxTrees: [syntaxTree],
            references: references,
            options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));

        MaguireRegistrationGenerator generator = new();
        CSharpGeneratorDriver driver = CSharpGeneratorDriver.Create(generator);
        driver.RunGeneratorsAndUpdateCompilation(compilation, out Compilation outputCompilation, out ImmutableArray<Diagnostic> genDiagnostics);

        ImmutableArray<Diagnostic> compilationDiagnostics = outputCompilation.GetDiagnostics();
        string[] generatedFiles = outputCompilation.SyntaxTrees
            .Skip(1)
            .Select(static t => t.FilePath)
            .ToArray();

        return new GeneratorRunSummary(genDiagnostics, compilationDiagnostics, generatedFiles);
    }

    private sealed record GeneratorRunSummary(
        ImmutableArray<Diagnostic> GeneratorDiagnostics,
        ImmutableArray<Diagnostic> OutputCompilationDiagnostics,
        string[] GeneratedFiles);

    private static SpiderContext CreateContext(ISpiderClient client, CancellationToken ct) =>
        new(
            new TenantId("t-contract"),
            new SolutionId("sol-contract"),
            new SpiderId("catalog"),
            new SpiderVersionId("Catalog.Contract", "1.0.0", "sha256:contract"),
            new RunId(1),
            new GlobalTaskId(10),
            new AttemptEpoch(1),
            client,
            new StubSpiderSession(),
            defaultSourceId: "catalog-api",
            defaultAuthorizationScope: "public",
            cancellationToken: ct);

    private static SpiderResponse CreateJsonResponse(byte[] jsonBytes)
    {
        TransportTimings timings = new(
            TimeSpan.Zero,
            TimeSpan.FromMilliseconds(5),
            TimeSpan.FromMilliseconds(1),
            TimeSpan.FromMilliseconds(6),
            DateTimeOffset.UtcNow,
            DateTimeOffset.UtcNow);
        TransportMetadata metadata = new(
            200,
            new Uri("https://example.invalid/catalog"),
            new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase),
            "application/json",
            jsonBytes.Length,
            "HTTP/2",
            timings);
        return new SpiderResponse(new TransportResponse(metadata, ResponseBody.FromMemory(jsonBytes)));
    }

    private sealed class StubSpiderClient(object jsonResult) : ISpiderClient
    {
        public PreparedRequest? LastPreparedRequest { get; private set; }

        public ValueTask<SpiderResponse> SendAsync(RequestSpec request, CancellationToken ct = default)
        {
            byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(jsonResult, SpiderJsonDefaults.Options);
            TransportTimings timings = new(
                TimeSpan.Zero,
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(1),
                TimeSpan.FromMilliseconds(2),
                DateTimeOffset.UtcNow,
                DateTimeOffset.UtcNow);
            TransportMetadata metadata = new(
                200,
                request.RequestUri.IsAbsoluteUri ? request.RequestUri : new Uri("https://example.invalid" + request.RequestUri),
                new Dictionary<string, IReadOnlyList<string>>(StringComparer.OrdinalIgnoreCase),
                "application/json",
                bytes.Length,
                "HTTP/2",
                timings);
            return ValueTask.FromResult(new SpiderResponse(new TransportResponse(metadata, ResponseBody.FromMemory(bytes))));
        }

        public ValueTask<SpiderResponse> SendAsync(
            RequestTarget target,
            Action<RequestBuilder> configureAfterAdmission,
            CancellationToken ct = default)
        {
            RequestBuilder builder = new(target);
            configureAfterAdmission(builder);
            LastPreparedRequest = builder.BuildPrepared(DateTimeOffset.UtcNow);
            return SendAsync(LastPreparedRequest.Spec, ct);
        }
    }

    private sealed class StubSpiderSession : ISpiderSession
    {
        public string? Id => "contract-session";
        public string AuthorizationScope => "public";
        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>();
        public ValueTask<string?> GetCookieAsync(string name, CancellationToken ct = default) => ValueTask.FromResult<string?>(null);
        public ValueTask SetCookieAsync(string name, string value, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask InvalidateAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
    }
}
