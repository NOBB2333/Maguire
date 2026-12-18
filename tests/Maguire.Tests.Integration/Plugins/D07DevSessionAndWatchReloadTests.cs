using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Hosting.Plugins.Development;
using Maguire.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Maguire.Tests.Integration.Plugins;

public sealed class D07DevSessionAndWatchReloadTests(ITestOutputHelper output)
{
    [Fact]
    public async Task SpiderDevHost_F5_Executes_Against_WorkloadServer_Redacts_Secrets_And_Isolates_From_Production_D07()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d07_f5_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(
                new WorkloadServerOptions { SignatureWindow = TimeSpan.FromSeconds(10) },
                ct);

            string dbPath = Path.Combine(tempRoot, "dev-f5.db");
            string connStr = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore frontierStore = new(connStr);
            await using SqlitePluginRegistryStore registryStore = new(connStr);
            await frontierStore.InitializeAsync(ct);

            await using SpiderDevHost devHost = SpiderDevHost.Create(
                frontierStore,
                frontierStore,
                registryStore,
                new SpiderDevHostOptions
                {
                    SessionId = "alice01",
                    PackageId = "dev.catalog",
                    MaxConcurrency = 4,
                    AllowedLoopbackAuthorities = [server.Authority],
                    WorkingDirectory = Path.Combine(tempRoot, "host"),
                });

            string spiderSource = """
                using System.Security.Cryptography;
                using System.Text;
                using Maguire.Abstractions.Models;
                using Maguire.Sdk;

                namespace DevCatalog;

                public sealed record DevInput(string BaseUri, string Sku);
                public sealed record DevOutput(string Sku, string SessionId, string ResourceId);

                [Spider("dev-catalog")]
                public sealed class DevCatalogSpider : Spider
                {
                    [SpiderOperation("dev.fetch")]
                    public async ValueTask<DevOutput> FetchAsync(DevInput input, SpiderContext ctx, CancellationToken ct)
                    {
                        Uri baseUri = new(input.BaseUri, UriKind.Absolute);
                        await using SpiderResponse resp = await ctx.Http.SendAsync(
                            RequestTarget.ForSource("synthetic", new Uri(baseUri, "/api/session").AbsoluteUri),
                            rb =>
                            {
                                string ts = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString();
                                string clientId = $"{ctx.TenantId.Value}-{input.Sku}";
                                string mac = Convert.ToHexStringLower(
                                    HMACSHA256.HashData(Encoding.UTF8.GetBytes("maguire-v1-secret"), Encoding.UTF8.GetBytes($"{clientId}|{ts}")));

                                rb.WithMethod("GET")
                                  .WithHeader("Authorization", "Bearer super-secret-dev-token")
                                  .WithHeader("X-Client-Id", clientId)
                                  .WithHeader("X-Timestamp-Ms", ts)
                                  .WithHeader("X-Sign-V1", mac);
                            },
                            ct);

                        using System.Text.Json.JsonDocument doc = System.Text.Json.JsonDocument.Parse(await resp.ReadBytesAsync(cancellationToken: ct));
                        string sid = doc.RootElement.GetProperty("sessionId").GetString()!;
                        string rid = doc.RootElement.GetProperty("resourceId").GetString()!;

                        await ctx.EmitOperationAsync("dev.child", input, businessKey: $"child-{input.Sku}", cancellationToken: ct);
                        return new DevOutput(input.Sku, sid, rid);
                    }

                    [SpiderOperation("dev.child")]
                    public ValueTask<string> ChildAsync(DevInput input, SpiderContext ctx, CancellationToken ct) =>
                        ValueTask.FromResult($"child-done:{input.Sku}");
                }
                """;

            string projectDir = Path.Combine(tempRoot, "DevCatalog.Spider");
            (_, string outputDir) = await DynamicPluginBuildHelper.CreateAndBuildExternalDotnetProjectAsync(
                projectDir,
                "DevCatalog.Spider",
                "dev.catalog",
                "1.0.0",
                "dev-catalog",
                "dev.fetch",
                spiderSource,
                ct: ct);

            var installed = await devHost.DeployBuildOutputAsync(outputDir, ct);
            Assert.StartsWith("dev.alice01.1", installed.VersionId.Version, StringComparison.Ordinal);

            // Isolation check: production routing MUST NOT resolve a dev version!
            PluginVersionRecord? prodDefault = await registryStore.ResolveDefaultVersionAsync(new SpiderId("dev-catalog"), ct);
            Assert.Null(prodDefault);

            IReadOnlyList<PluginVersionRecord> prodList = await registryStore.ListVersionsAsync(includeDevSessions: false, ct: ct);
            Assert.Empty(prodList);
            IReadOnlyList<PluginVersionRecord> devList = await registryStore.ListVersionsAsync(includeDevSessions: true, ct: ct);
            Assert.Single(devList);
            Assert.True(devList[0].IsDevSession);
            Assert.False(devList[0].IsDefaultActive);

            // Execute F5 operation and inspect redacted trace
            DevInvocationTrace trace = await devHost.InvokeOperationAsync(
                new SpiderId("dev-catalog"),
                "dev.fetch",
                new { BaseUri = server.BaseUri.AbsoluteUri, Sku = "SKU-DEV-1" },
                ct: ct);

            Assert.Equal(AttemptOutcomeKind.Succeeded, trace.Outcome);
            Assert.Equal(installed.VersionId, trace.VersionId);
            Assert.Single(trace.Requests);
            Assert.Equal(200, trace.Requests[0].StatusCode);
            Assert.Equal("[REDACTED]", trace.Requests[0].RedactedRequestHeaders["Authorization"][0]);
            Assert.Equal("[REDACTED]", trace.Requests[0].RedactedRequestHeaders["X-Sign-V1"][0]);
            Assert.Single(trace.DerivedChildTasks);
            Assert.Single(trace.Results);

            using JsonDocument outJson = JsonDocument.Parse(trace.OutputUtf8Json!.Value);
            Assert.Equal("SKU-DEV-1", outJson.RootElement.GetProperty("sku").GetString());

            // Verify TTL cleanup removes expired dev rows
            int cleaned = await registryStore.CleanupExpiredDevSessionsAsync(DateTimeOffset.UtcNow.AddHours(4), ct);
            Assert.Equal(1, cleaned);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            try
            {
                if (Directory.Exists(tempRoot))
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    [Fact]
    public async Task IncrementalWatchReload_Twenty_Rounds_And_CompileError_Preserves_Previous_DevVersion_D07()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d07_20r_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string projectDir = Path.Combine(tempRoot, "WatchCatalog.Spider");
            (string csprojPath, string outputDir) = await DynamicPluginBuildHelper.CreateAndBuildExternalDotnetProjectAsync(
                projectDir,
                "WatchCatalog.Spider",
                "watch.catalog",
                "1.0.0",
                "watch-catalog",
                "watch.echo",
                CreateWatchSpiderSource("round-0"),
                ct: ct);

            await using SpiderDevHost devHost = SpiderDevHost.CreateEmbedded(new SpiderDevHostOptions
            {
                SessionId = "watch01",
                PackageId = "watch.catalog",
                WorkingDirectory = Path.Combine(tempRoot, "host"),
            });

            await devHost.DeployBuildOutputAsync(outputDir, ct);
            DevInvocationTrace initialTrace = await devHost.InvokeOperationAsync(
                new SpiderId("watch-catalog"),
                "watch.echo",
                ct: ct);
            Assert.Equal("\"round-0\"", Encoding.UTF8.GetString(initialTrace.OutputUtf8Json!.Value.Span));

            await using IncrementalWatchReloader reloader = new(
                csprojPath,
                devHost,
                new IncrementalWatchReloaderOptions { Configuration = "Release" });

            List<DevReloadResult> rounds = new(20);
            for (int r = 1; r <= 20; r++)
            {
                string tag = $"round-{r}";
                await File.WriteAllTextAsync(Path.Combine(projectDir, "Spider.cs"), CreateWatchSpiderSource(tag), ct);

                DevReloadResult reload = await reloader.TriggerReloadAsync(ct);
                Assert.True(reload.Succeeded, $"Round {r} reload failed: {reload.Diagnostics}");
                Assert.Equal($"dev.watch01.{r + 1}", reload.ActiveVersion.Version);
                rounds.Add(reload);

                DevInvocationTrace trace = await devHost.InvokeOperationAsync(
                    new SpiderId("watch-catalog"),
                    "watch.echo",
                    ct: ct);
                Assert.Equal(AttemptOutcomeKind.Succeeded, trace.Outcome);
                Assert.Equal(reload.ActiveVersion, trace.VersionId);
                Assert.Equal($"\"{tag}\"", Encoding.UTF8.GetString(trace.OutputUtf8Json!.Value.Span));
            }

            // Introduce intentional C# syntax error -> reload MUST fail with diagnostics AND keep dev.watch01.21 serving!
            SpiderVersionId lastGoodVersion = devHost.Session.CurrentVersion!;
            await File.WriteAllTextAsync(
                Path.Combine(projectDir, "Spider.cs"),
                "using Maguire.Sdk; namespace WatchCatalog { public class Broken { syntax error here !! } }",
                ct);

            DevReloadResult failedReload = await reloader.TriggerReloadAsync(ct);
            Assert.False(failedReload.Succeeded);
            Assert.False(string.IsNullOrWhiteSpace(failedReload.Diagnostics));
            Assert.Equal(lastGoodVersion, failedReload.ActiveVersion);
            Assert.Equal(lastGoodVersion, devHost.Session.CurrentVersion);

            // Previous working version still executes cleanly during broken edit!
            DevInvocationTrace stillWorking = await devHost.InvokeOperationAsync(
                new SpiderId("watch-catalog"),
                "watch.echo",
                ct: ct);
            Assert.Equal(AttemptOutcomeKind.Succeeded, stillWorking.Outcome);
            Assert.Equal("\"round-20\"", Encoding.UTF8.GetString(stillWorking.OutputUtf8Json!.Value.Span));
            Assert.Equal(lastGoodVersion, stillWorking.VersionId);

            // Fix syntax error -> reload recovers seamlessly
            await File.WriteAllTextAsync(Path.Combine(projectDir, "Spider.cs"), CreateWatchSpiderSource("recovered-21"), ct);
            DevReloadResult recoveredReload = await reloader.TriggerReloadAsync(ct);
            Assert.True(recoveredReload.Succeeded);
            DevInvocationTrace recoveredTrace = await devHost.InvokeOperationAsync(
                new SpiderId("watch-catalog"),
                "watch.echo",
                ct: ct);
            Assert.Equal("\"recovered-21\"", Encoding.UTF8.GetString(recoveredTrace.OutputUtf8Json!.Value.Span));

            double compileP95 = Percentile(rounds.Select(static x => x.CompileMs), 0.95);
            double stageP95 = Percentile(rounds.Select(static x => x.SyncStageMs), 0.95);
            double loadP95 = Percentile(rounds.Select(static x => x.LoadVerifyMs), 0.95);
            double totalP95 = Percentile(rounds.Select(static x => x.TotalMs), 0.95);
            double totalP50 = Percentile(rounds.Select(static x => x.TotalMs), 0.50);

            output.WriteLine(
                $"D07 20-round incremental reload (--no-restore): P50={totalP50:F1}ms, P95={totalP95:F1}ms (Compile P95={compileP95:F1}ms, SyncStage P95={stageP95:F1}ms, LoadVerify P95={loadP95:F1}ms)");
        }
        finally
        {
            try
            {
                if (Directory.Exists(tempRoot))
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    private static string CreateWatchSpiderSource(string tag) => $$"""
        using Maguire.Sdk;

        namespace WatchCatalog;

        [Spider("watch-catalog")]
        public sealed class WatchCatalogSpider : Spider
        {
            [SpiderOperation("watch.echo")]
            public ValueTask<string> EchoAsync(SpiderContext ctx, CancellationToken ct) =>
                ValueTask.FromResult("{{tag}}");
        }
        """;

    private static double Percentile(IEnumerable<double> values, double quantile)
    {
        double[] sorted = values.OrderBy(static x => x).ToArray();
        if (sorted.Length == 0)
        {
            return 0;
        }

        int idx = (int)Math.Ceiling(quantile * sorted.Length) - 1;
        return sorted[Math.Clamp(idx, 0, sorted.Length - 1)];
    }
}
