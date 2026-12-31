using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Grpc.Net.Client;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Frontier;
using Maguire.Hosting.Grpc;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Observability;
using Maguire.Scheduling;
using Maguire.Sdk;
using Maguire.Sdk.Client;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Plugins;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Api;

public sealed class D09ExternalApiIntegrationTests
{
    private static async ValueTask<string> GetPgConnectionBaseAsync(CancellationToken ct = default)
    {
        string? legacyOverride = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG");
        if (!string.IsNullOrWhiteSpace(legacyOverride))
        {
            return legacyOverride.Trim();
        }

        return await Persistence.TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
    }

    [Fact]
    public async Task D09_OutOfProcess_Python_Client_Verifies_Full_OpenControl_Api_Against_Pg16_Host()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string dbName = $"maguire_d09_{Guid.NewGuid():N}";
        string pgConn = await CreateEphemeralPgDatabaseAsync(dbName);
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d09_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        string packagesRoot = Path.Combine(tempRoot, "packages");
        string pluginWorkDir = Path.Combine(tempRoot, "plugin_src");
        string distDir = Path.Combine(tempRoot, "dist");
        Directory.CreateDirectory(packagesRoot);
        Directory.CreateDirectory(distDir);

        await using SyntheticWorkloadServer workload = await SyntheticWorkloadServer.StartAsync(ct: ct);
        workload.Stats.ConfigureConditionalProduct("SKU-1", 101.25m, "v1");
        workload.Stats.ConfigureConditionalProduct("SKU-2", 202.50m, "v1");
        workload.Stats.ConfigureConditionalProduct("SKU-3", 303.75m, "v1");
        // First 3 internal HTTP tries in Attempt #1 fail with 503 (Task -> Dead); replay Attempt #2 succeeds with 200 OK.
        workload.Stats.ConfigureFlakyFailures("SKU-FAIL", 4);
        workload.Stats.ConfigureWebhookReceiver(secret: "d09-webhook-secret");

        string pluginSource = $$"""
            using System;
            using System.Net.Http;
            using System.Text.Json;
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Abstractions.Identifiers;
            using Maguire.Abstractions.Models;
            using Maguire.Sdk;

            namespace D09CatalogPlugin;

            public sealed record PriceInput(string Sku);
            public sealed record PriceOutput(string Sku, decimal Price, string Source);
            public sealed record SlowInput(string Label, int DelayMs);
            public sealed record SlowOutput(string Label, bool Completed);

            [Spider("catalog")]
            public sealed class CatalogSpider : Spider
            {
                [SpiderOperation("price.fast", IsOpenApi = true)]
                public async ValueTask<PriceOutput> PriceFastAsync(PriceInput input, SpiderContext context, CancellationToken ct)
                {
                    RequestSpec req = RequestSpecExtensions.Get(
                        $"{{workload.BaseUri}}api/conditional-product/{input.Sku}",
                        context.DefaultSourceId,
                        context.DefaultAuthorizationScope);

                    using SpiderResponse resp = await context.Http.SendAsync(req, ct).ConfigureAwait(false);
                    if (resp.StatusCode >= 400)
                    {
                        throw new HttpRequestException($"Upstream returned {resp.StatusCode}");
                    }

                    using JsonDocument doc = JsonDocument.Parse(await resp.ReadBytesAsync(cancellationToken: ct).ConfigureAwait(false));
                    decimal price = doc.RootElement.GetProperty("price").GetDecimal();
                    PriceOutput output = new(input.Sku, price, "workload");
                    await context.EmitResultAsync(output, businessKey: input.Sku, cancellationToken: ct).ConfigureAwait(false);
                    await context.EmitEventAsync("catalog.price.updated", new { tenantId = context.TenantId.Value, sku = input.Sku, price }, cancellationToken: ct).ConfigureAwait(false);
                    return output;
                }

                [SpiderOperation("price.slow", IsOpenApi = true)]
                public async ValueTask<SlowOutput> PriceSlowAsync(SlowInput input, SpiderContext context, CancellationToken ct)
                {
                    await Task.Delay(Math.Max(50, input.DelayMs), ct).ConfigureAwait(false);
                    SlowOutput output = new(input.Label, true);
                    await context.EmitResultAsync(output, businessKey: input.Label, cancellationToken: ct).ConfigureAwait(false);
                    return output;
                }

                [SpiderOperation("order.submit", IsOpenApi = true, IsRetryable = false)]
                public async ValueTask<SlowOutput> SubmitOrderAsync(SlowInput input, SpiderContext context, CancellationToken ct)
                {
                    RequestSpec req = RequestSpecExtensions.Get(
                        $"{{workload.BaseUri}}api/conditional-product/NONRETRY-{input.Label}",
                        context.DefaultSourceId,
                        context.DefaultAuthorizationScope);
                    using SpiderResponse _ = await context.Http.SendAsync(req, ct).ConfigureAwait(false);
                    throw new HttpRequestException($"Non-retryable synthetic failure for {input.Label}");
                }

                [SpiderOperation("internal.secret", IsOpenApi = false)]
                public ValueTask<SlowOutput> InternalSecretAsync(SlowInput input, SpiderContext context, CancellationToken ct) =>
                    ValueTask.FromResult(new SlowOutput(input.Label, true));

                [SpiderOperation("sku.fetch", IsOpenApi = true)]
                public async ValueTask<PriceOutput> FetchSkuAsync(PriceInput input, SpiderContext context, CancellationToken ct)
                {
                    if (string.Equals(input.Sku, "SKU-FAIL", StringComparison.Ordinal))
                    {
                        RequestSpec flakyReq = RequestSpecExtensions.Get(
                            $"{{workload.BaseUri}}api/flaky/SKU-FAIL?failures=4",
                            context.DefaultSourceId,
                            context.DefaultAuthorizationScope);
                        using SpiderResponse flakyResp = await context.Http.SendAsync(flakyReq, ct).ConfigureAwait(false);
                        if (flakyResp.StatusCode >= 400)
                        {
                            throw new HttpRequestException($"Flaky SKU failed with HTTP {flakyResp.StatusCode}");
                        }

                        PriceOutput recovered = new(input.Sku, 999.00m, "recovered");
                        await context.EmitResultAsync(recovered, businessKey: input.Sku, cancellationToken: ct).ConfigureAwait(false);
                        return recovered;
                    }

                    return await PriceFastAsync(input, context, ct).ConfigureAwait(false);
                }
            }

            internal static class RequestSpecExtensions
            {
                public static RequestSpec Get(string url, string sourceId, string authScope) =>
                    new("GET", new Uri(url, UriKind.Absolute), RequestTarget.ForSource(sourceId, url, authorizationScope: authScope));
            }
            """;

        DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
            pluginWorkDir,
            assemblyName: "D09CatalogPlugin",
            packageId: "d09.catalog",
            version: "1.0.0",
            spiderId: "catalog",
            operationId: "price.fast",
            sourceCode: pluginSource);

        // Fix spider.json to declare all 3 operations (CompileSpiderPluginRoslyn defaults to single operationId).
        SpiderPackageManifest fullManifest = new()
        {
            ManifestVersion = 1,
            PackageId = "d09.catalog",
            Version = "1.0.0",
            SdkVersion = "1.0.0",
            Runtime = "managed",
            EntryAssembly = "D09CatalogPlugin.dll",
            EntryType = "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_D09CatalogPlugin",
            Spiders = [new SpiderManifestEntry("catalog", ["price.fast", "price.slow", "sku.fetch", "order.submit", "internal.secret"])],
            Capabilities = ["http"],
        };
        await File.WriteAllTextAsync(Path.Combine(pluginWorkDir, "spider.json"), fullManifest.ToJson(), ct);

        string archivePath = Path.Combine(distDir, "d09.catalog-1.0.0.spider");
        SpiderPackagePacker.PackDirectory(pluginWorkDir, archivePath);

        string tokenA = "d09-token-tenant-a";
        string tokenB = "d09-token-tenant-b";
        string apiKeysEncoded = $"{tokenA}=tenant-a:true:spiders:write,policies:write,cluster:write,runs:write,secrets:write;{tokenB}=tenant-b:false:";

        HostProcessHandle? hostProc = null;
        try
        {
            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: "postgres",
                connectionString: pgConn,
                packagesRoot: packagesRoot,
                apiKeysEncoded: apiKeysEncoded,
                allowLoopbackAuthority: workload.Authority,
                allowLoopbackWebhooks: true);

            (string clientExe, string[] clientArgs, string clientKind) = await PrepareOutOfProcessD09ClientAsync(tempRoot, ct);

            ProcessStartInfo clientPsi = new(clientExe)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            foreach (string arg in clientArgs)
            {
                clientPsi.ArgumentList.Add(arg);
            }

            clientPsi.Environment["MAGUIRE_URL"] = hostProc.HttpUrl;
            clientPsi.Environment["TOKEN_A"] = tokenA;
            clientPsi.Environment["TOKEN_B"] = tokenB;
            clientPsi.Environment["SPIDER_ARCHIVE"] = archivePath;
            clientPsi.Environment["WEBHOOK_URL"] = $"{workload.BaseUri}api/webhook-receiver";

            using Process clientProc = Process.Start(clientPsi)!;
            Task<string> clientOutTask = clientProc.StandardOutput.ReadToEndAsync(ct);
            Task<string> clientErrTask = clientProc.StandardError.ReadToEndAsync(ct);
            await clientProc.WaitForExitAsync(ct).WaitAsync(TimeSpan.FromSeconds(60), ct);

            string pyOut = await clientOutTask;
            string pyErr = await clientErrTask;
            Assert.True(clientProc.ExitCode == 0, $"Out-of-process {clientKind} D09 client failed (exit={clientProc.ExitCode}):\nSTDOUT:\n{pyOut}\nSTDERR:\n{pyErr}");

            using JsonDocument summary = JsonDocument.Parse(pyOut);
            JsonElement root = summary.RootElement;
            Assert.True(root.GetProperty("ok").GetBoolean());
            Assert.Equal(2, root.GetProperty("replayAttemptsCount").GetInt32());
            Assert.True(root.GetProperty("sseResumeVerified").GetBoolean());
            Assert.True(root.GetProperty("tenantIsolationVerified").GetBoolean());
            Assert.True(root.GetProperty("metricsLowCardinalityVerified").GetBoolean());
            Assert.True(root.GetProperty("concurrentIdempotencyVerified").GetBoolean());
            Assert.True(root.GetProperty("nonRetryableVerified").GetBoolean());
            Assert.True(root.GetProperty("internalOperationBlocked").GetBoolean());
            Assert.True(workload.Stats.WebhookDeliveries.Count >= 1);
            Assert.All(workload.Stats.WebhookDeliveries, static d => Assert.True(d.SignatureValid));
            Assert.Contains(workload.Stats.CapturedRequests, static r => r.Path == "/api/conditional-product/SKU-1");
            Assert.Equal(1, workload.Stats.CapturedRequests.Count(static r => r.Path == "/api/conditional-product/NONRETRY-q06"));

            await using (NpgsqlConnection audit = new(pgConn))
            {
                await audit.OpenAsync(ct);

                await using NpgsqlCommand qIdem = new("""
                    SELECT
                        (SELECT count(*) FROM runtime.invocation WHERE idempotency_key = 'concurrent-review'),
                        count(DISTINCT run_id),
                        count(*)
                    FROM runtime.task
                    WHERE business_key = 'bk-concurrent-review';
                    """, audit);
                await using (NpgsqlDataReader r = await qIdem.ExecuteReaderAsync(ct))
                {
                    Assert.True(await r.ReadAsync(ct));
                    Assert.Equal(1L, r.GetInt64(0));
                    Assert.Equal(1L, r.GetInt64(1));
                    Assert.Equal(1L, r.GetInt64(2));
                }

                await using NpgsqlCommand qConflict = new("""
                    SELECT
                        (SELECT count(*) FROM runtime.invocation WHERE idempotency_key = 'concurrent-conflict'),
                        count(DISTINCT run_id),
                        count(*)
                    FROM runtime.task
                    WHERE business_key = 'bk-concurrent-conflict';
                    """, audit);
                await using (NpgsqlDataReader r = await qConflict.ExecuteReaderAsync(ct))
                {
                    Assert.True(await r.ReadAsync(ct));
                    Assert.Equal(1L, r.GetInt64(0));
                    Assert.Equal(1L, r.GetInt64(1));
                    Assert.Equal(1L, r.GetInt64(2));
                }

                await using NpgsqlCommand qRunCreate = new("""
                    SELECT count(*)
                    FROM runtime.run
                    WHERE idempotency_key = 'tenant-a:concurrent-run-create';
                    """, audit);
                Assert.Equal(1L, (long)(await qRunCreate.ExecuteScalarAsync(ct))!);

                await using NpgsqlCommand qRetry = new("""
                    SELECT attempt_count, state
                    FROM runtime.task
                    WHERE business_key = 'bk-nonretry-q06';
                    """, audit);
                await using (NpgsqlDataReader r = await qRetry.ExecuteReaderAsync(ct))
                {
                    Assert.True(await r.ReadAsync(ct));
                    Assert.Equal(1, r.GetInt32(0));
                    Assert.Equal((int)TaskState.Dead, r.GetInt32(1));
                }
            }
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            NpgsqlConnection.ClearAllPools();
            await DropEphemeralPgDatabaseAsync(dbName);
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task RemoteMaguireClient_GrpcClusterControl_And_MaguireHost_Cli_Work_EndToEnd()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_cli_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        string dbPath = Path.Combine(tempRoot, "maguire_cli.db");
        string sqliteConn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
        string packagesRoot = Path.Combine(tempRoot, "packages");
        string scaffoldDir = Path.Combine(tempRoot, "scaffold");
        string distDir = Path.Combine(tempRoot, "dist");
        Directory.CreateDirectory(packagesRoot);

        string hostDll = FindMaguireHostDll();
        string sdkDir = Path.GetDirectoryName(hostDll)!;

        // 1. CLI: new spider -> pack -> test -> migrate -> doctor (outside repoRoot!)
        CliRunResult newRes = await RunHostCliAsync(hostDll, ["new", "spider", "cli-demo", "--output", scaffoldDir, "--sdk-dir", sdkDir]);
        Assert.True(newRes.ExitCode == 0, $"new spider failed: {newRes.Stdout}\n{newRes.Stderr}");
        using (JsonDocument doc = JsonDocument.Parse(newRes.Stdout))
        {
            Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
        }

        string csprojPath = Path.Combine(scaffoldDir, "CliDemo.csproj");
        CliRunResult packRes = await RunHostCliAsync(hostDll, ["pack", "--project", csprojPath, "--configuration", "Release", "--output", distDir]);
        Assert.True(packRes.ExitCode == 0, $"pack failed: {packRes.Stdout}\n{packRes.Stderr}");
        string archivePath;
        using (JsonDocument doc = JsonDocument.Parse(packRes.Stdout))
        {
            Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
            archivePath = doc.RootElement.GetProperty("archivePath").GetString()!;
            Assert.True(File.Exists(archivePath));
        }

        CliRunResult testRes = await RunHostCliAsync(hostDll, ["test", "--spider", "cli-demo", "--operation", "ping", "--input", "{\"message\":\"hello-cli\"}", "--package", archivePath]);
        Assert.True(testRes.ExitCode == 0, $"test failed: {testRes.Stdout}\n{testRes.Stderr}");
        using (JsonDocument doc = JsonDocument.Parse(testRes.Stdout))
        {
            Assert.True(doc.RootElement.GetProperty("ok").GetBoolean());
            Assert.Equal("Succeeded", doc.RootElement.GetProperty("outcome").GetString());
            Assert.Equal("hello-cli", doc.RootElement.GetProperty("output").GetProperty("message").GetString());
        }

        CliRunResult migRes = await RunHostCliAsync(hostDll, ["migrate", "--storage", "sqlite", "--connection", sqliteConn]);
        Assert.True(migRes.ExitCode == 0, $"migrate failed: {migRes.Stdout}\n{migRes.Stderr}");
        CliRunResult docRes = await RunHostCliAsync(hostDll, ["doctor", "--storage", "sqlite", "--connection", sqliteConn]);
        Assert.True(docRes.ExitCode == 0, $"doctor failed: {docRes.Stdout}\n{docRes.Stderr}");

        string token = "cli-sdk-token";
        string limitedToken = "cli-limited-token";
        HostProcessHandle? hostProc = null;
        try
        {
            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: "sqlite",
                connectionString: sqliteConn,
                packagesRoot: packagesRoot,
                apiKeysEncoded: $"{token}=tenant-cli:true:spiders:write,policies:write,cluster:write;{limitedToken}=tenant-cli:false:",
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            // 2. CLI: install --activate --api <url>
            CliRunResult installRes = await RunHostCliAsync(hostDll, ["install", archivePath, "--activate", "--api", hostProc.HttpUrl, "--token", token]);
            Assert.True(installRes.ExitCode == 0, $"install via API failed: {installRes.Stdout}\n{installRes.Stderr}");

            // 3. RemoteMaguireClient (IRuntimeClient + SSE)
            using RemoteMaguireClient remote = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                BearerToken = token,
            });

            JsonElement caps = await remote.GetCapabilitiesAsync(ct);
            Assert.Equal("Maguire.Framework", caps.GetProperty("product").GetString());
            Assert.Equal(14, caps.GetProperty("schemaVersion").GetInt32());

            RemoteSpiderOperationsResponse ops = await remote.GetSpiderOperationsAsync("cli-demo", ct: ct);
            Assert.Contains(ops.Operations, static o => o.OperationId == "ping");

            InvocationStatus inv = await remote.InvokeOperationAsync(new InvocationRequest(
                new TenantId("tenant-cli"),
                new SolutionId("sol-cli"),
                new SpiderId("cli-demo"),
                "ping",
                Encoding.UTF8.GetBytes("{\"message\":\"via-remote-sdk\"}"),
                "bk-ping",
                "sdk-idem-1",
                TimeSpan.FromSeconds(5)), ct);

            Assert.Equal(TaskState.Succeeded, inv.State);
            Assert.NotNull(inv.ResultUtf8Json);
            using (JsonDocument resDoc = JsonDocument.Parse(inv.ResultUtf8Json!.Value))
            {
                Assert.Equal("via-remote-sdk", resDoc.RootElement.GetProperty("message").GetString());
            }

            List<RemoteRunSseEvent> sseEvents = [];
            await foreach (RemoteRunSseEvent ev in remote.StreamRunEventsAsync(inv.RunId, lastEventId: 0, once: true, ct: ct))
            {
                sseEvents.Add(ev);
            }

            Assert.NotEmpty(sseEvents);
            Assert.Equal("snapshot", sseEvents[0].EventType);

            // 4. gRPC MaguireClusterControl client: verify unauthenticated & insufficient-scope rejections first (Q08)
            using GrpcChannel channel = GrpcChannel.ForAddress(hostProc.GrpcUrl!);
            MaguireClusterControl.MaguireClusterControlClient grpcClient = new(channel);

            RpcException unauthCapsEx = await Assert.ThrowsAsync<RpcException>(() =>
                grpcClient.GetCapabilitiesAsync(new GetCapabilitiesRequest(), cancellationToken: ct).ResponseAsync);
            Assert.Equal(StatusCode.Unauthenticated, unauthCapsEx.StatusCode);

            RpcException unauthRegEx = await Assert.ThrowsAsync<RpcException>(() =>
                grpcClient.RegisterWorkerAsync(new RegisterWorkerRequest { WorkerId = "unauth-worker", Incarnation = 1 }, cancellationToken: ct).ResponseAsync);
            Assert.Equal(StatusCode.Unauthenticated, unauthRegEx.StatusCode);

            Metadata limitedHeaders = new() { { "Authorization", $"Bearer {limitedToken}" } };
            RpcException deniedRegEx = await Assert.ThrowsAsync<RpcException>(() =>
                grpcClient.RegisterWorkerAsync(new RegisterWorkerRequest { WorkerId = "limited-worker", Incarnation = 1 }, limitedHeaders, cancellationToken: ct).ResponseAsync);
            Assert.Equal(StatusCode.PermissionDenied, deniedRegEx.StatusCode);

            Metadata authHeaders = new() { { "Authorization", $"Bearer {token}" } };

            GetCapabilitiesReply grpcCaps = await grpcClient.GetCapabilitiesAsync(new GetCapabilitiesRequest(), authHeaders, cancellationToken: ct);
            Assert.Equal("Maguire.Framework", grpcCaps.ProductName);

            RegisterWorkerReply regReply = await grpcClient.RegisterWorkerAsync(new RegisterWorkerRequest
            {
                WorkerId = "grpc-worker-1",
                Incarnation = 1,
                PluginVersions = { "cli-demo@1.0.0@sha256:test" },
            }, authHeaders, cancellationToken: ct);
            Assert.Equal("Active", regReply.State);

            HeartbeatReply hbReply = await grpcClient.HeartbeatAsync(new HeartbeatRequest
            {
                WorkerId = "grpc-worker-1",
                Incarnation = 1,
                TelemetrySequence = 1,
            }, authHeaders, cancellationToken: ct);
            Assert.True(hbReply.Accepted);

            // Partition 0 is actively owned by the host's own Worker hosted service; Partition 7 is idle and acquirable.
            AcquirePartitionReply occupiedReply = await grpcClient.AcquirePartitionAsync(new AcquirePartitionRequest
            {
                PartitionId = 0,
                WorkerId = "grpc-worker-1",
                Incarnation = 1,
                LeaseDurationMs = 15_000,
            }, authHeaders, cancellationToken: ct);
            Assert.False(occupiedReply.Acquired);

            AcquirePartitionReply acqReply = await grpcClient.AcquirePartitionAsync(new AcquirePartitionRequest
            {
                PartitionId = 7,
                WorkerId = "grpc-worker-1",
                Incarnation = 1,
                LeaseDurationMs = 15_000,
            }, authHeaders, cancellationToken: ct);
            Assert.True(acqReply.Acquired);
            Assert.Equal("grpc-worker-1", acqReply.OwnerWorkerId);

            RenewPartitionReply renewReply = await grpcClient.RenewPartitionAsync(new RenewPartitionRequest
            {
                PartitionId = 7,
                WorkerId = "grpc-worker-1",
                Incarnation = 1,
                ExpectedEpoch = acqReply.OwnerEpoch,
                LeaseExtensionMs = 15_000,
            }, authHeaders, cancellationToken: ct);
            Assert.True(renewReply.Renewed);
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GetOrCreateAtomicInvocationAsync_And_Run_EightWayConcurrentBarrier_Produces_Exactly_One_Run_And_Task_R02(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string? pgDbName = null;
        string? pgConn = null;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q02_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            IOpenControlStore store;
            IAsyncDisposable disposableStore;
            string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q02.db")};Mode=ReadWriteCreate;Cache=Shared";

            if (usePostgres)
            {
                pgDbName = $"maguire_q02_{Guid.NewGuid():N}";
                pgConn = await CreateEphemeralPgDatabaseAsync(pgDbName);
                PostgresOpenControlStore pgStore = new(pgConn);
                await pgStore.InitializeAsync(ct);
                store = pgStore;
                disposableStore = pgStore;
            }
            else
            {
                SqliteOpenControlStore sqStore = new(sqliteConn);
                await sqStore.InitializeAsync(ct);
                store = sqStore;
                disposableStore = sqStore;
            }

            await using (disposableStore)
            {
                TenantId tenant = new("tenant-q02");
                SolutionId solution = new("sol-q02");
                SpiderId spider = new("spider-q02");
                SpiderVersionId version = new("pkg.q02", "1.0.0", "sha256:q02");

                byte[] payloadA = Encoding.UTF8.GetBytes("{\"sku\":\"A\"}");
                byte[] payloadB = Encoding.UTF8.GetBytes("{\"sku\":\"B\"}");
                string hashA = Convert.ToHexStringLower(SHA256.HashData(payloadA));
                string hashB = Convert.ToHexStringLower(SHA256.HashData(payloadB));

                // 1. 8-way concurrent identical invoke barrier -> 1 Invocation, 1 Run, 1 Task
                using Barrier barrier1 = new(8);
                Task<AtomicInvocationResult>[] sameTasks = Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
                {
                    barrier1.SignalAndWait(ct);
                    return await store.GetOrCreateAtomicInvocationAsync(
                        new AtomicInvocationRequest(
                            tenant,
                            solution,
                            spider,
                            version,
                            "price.fast",
                            "default-source",
                            "tenant:tenant-q02",
                            "bk-same",
                            payloadA,
                            "idem-8way-same",
                            hashA,
                            MaxAttempts: 3),
                        ct);
                }, ct)).ToArray();

                AtomicInvocationResult[] sameResults = await Task.WhenAll(sameTasks);
                Assert.Equal(1, sameResults.Count(static r => r.CreatedNew));
                Assert.Equal(7, sameResults.Count(static r => !r.CreatedNew));
                InvocationId expectedInvId = sameResults[0].Invocation.InvocationId;
                Assert.All(sameResults, r =>
                {
                    Assert.Equal(expectedInvId, r.Invocation.InvocationId);
                    Assert.Equal(sameResults[0].Invocation.RunId, r.Invocation.RunId);
                    Assert.Equal(sameResults[0].Invocation.RootTaskId, r.Invocation.RootTaskId);
                });

                // 2. 8-way concurrent conflicting payload barrier -> 4 matching succeed, 4 conflicting throw IdempotencyConflictException
                using Barrier barrier2 = new(8);
                int successes = 0;
                int conflicts = 0;
                HashSet<long> winningInvIds = [];
                Task[] conflictTasks = Enumerable.Range(0, 8).Select(i => Task.Run(async () =>
                {
                    bool isA = (i % 2) == 0;
                    barrier2.SignalAndWait(ct);
                    try
                    {
                        AtomicInvocationResult res = await store.GetOrCreateAtomicInvocationAsync(
                            new AtomicInvocationRequest(
                                tenant,
                                solution,
                                spider,
                                version,
                                "price.fast",
                                "default-source",
                                "tenant:tenant-q02",
                                isA ? "bk-a" : "bk-b",
                                isA ? payloadA : payloadB,
                                "idem-8way-conflict",
                                isA ? hashA : hashB,
                                MaxAttempts: 3),
                            ct);
                        Interlocked.Increment(ref successes);
                        lock (winningInvIds)
                        {
                            winningInvIds.Add(res.Invocation.InvocationId.Value);
                        }
                    }
                    catch (IdempotencyConflictException)
                    {
                        Interlocked.Increment(ref conflicts);
                    }
                }, ct)).ToArray();

                await Task.WhenAll(conflictTasks);
                Assert.Equal(4, successes);
                Assert.Equal(4, conflicts);
                Assert.Single(winningInvIds);

                // 3. 8-way concurrent POST /v1/runs barrier -> 1 Run created
                using Barrier barrier3 = new(8);
                Task<AtomicRunResult>[] runTasks = Enumerable.Range(0, 8).Select(_ => Task.Run(async () =>
                {
                    barrier3.SignalAndWait(ct);
                    return await store.GetOrCreateAtomicRunAsync(
                        new AtomicRunRequest(
                            tenant,
                            solution,
                            spider,
                            version,
                            RunState.Running,
                            SealInput: true,
                            "idem-8way-run",
                            hashA),
                        ct);
                }, ct)).ToArray();

                AtomicRunResult[] runResults = await Task.WhenAll(runTasks);
                Assert.Equal(1, runResults.Count(static r => r.CreatedNew));
                Assert.Equal(7, runResults.Count(static r => !r.CreatedNew));
                Assert.All(runResults, r => Assert.Equal(runResults[0].Run.RunId, r.Run.RunId));
            }
        }
        finally
        {
            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task NonRetryable_Operation_Never_AutoRetries_In_ExecutionEngine_Q06()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q06_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string source = """
                using System.Net.Http;
                using System.Threading;
                using System.Threading.Tasks;
                using Maguire.Sdk;

                namespace Q06Plugin;

                [Spider("q06-spider")]
                public sealed class Q06Spider : Spider
                {
                    [SpiderOperation("op.nonretry", IsOpenApi = true, IsRetryable = false)]
                    public ValueTask<string> NonRetryAsync(SpiderContext ctx, CancellationToken ct) =>
                        throw new HttpRequestException("Simulated transient failure on non-retryable operation.");
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "Q06Plugin",
                "q06.pkg",
                "1.0.0",
                "q06-spider",
                "op.nonretry",
                source);

            string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q06.db")};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore frontierStore = new(sqliteConn);
            await frontierStore.InitializeAsync(ct);

            using Maguire.Hosting.Plugins.Loading.CollectibleAlcPluginLoader loader = new();
            SpiderPackageInstaller installer = new();
            InstalledSpiderPackage installed = await installer.InstallFromDirectoryAsync(pkgDir, Path.Combine(tempRoot, "staged"), ct: ct);
            await loader.LoadPackageAsync(installed, ct);

            await using TestRuntimeStack stack = new([]);
            ISpiderPackageExecutor pkgExec = loader.CreatePackageExecutor(stack.Executor);
            ExecutionEngine engine = new(pkgExec, stack.Executor, stack.Sessions, stack.Governor, stack.Pipeline, frontierStore);

            TenantId tenant = new("t-q06");
            SolutionId solution = new("sol-q06");
            SpiderId spider = new("q06-spider");
            RunRecord run = await frontierStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, installed.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                ct);

            // Even if caller supplies MaxAttempts=3 on TaskSpec, ExecutionEngine MUST classify IsRetryable=false as PermanentFailure!
            TaskSpec spec = new(
                TaskKind.Operation,
                spider,
                installed.VersionId,
                "op.nonretry",
                "void",
                ReadOnlyMemory<byte>.Empty,
                null,
                null,
                "bk-q06",
                tenant,
                solution,
                "default-source",
                "tenant:t-q06",
                retryPolicy: new RetryPolicy(MaxAttempts: 3, TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(50)));

            IReadOnlyList<TaskSubmissionReceipt> receipts = await frontierStore.SubmitAsync(
                run.RunId,
                [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))],
                ct);
            await frontierStore.SealInputAsync(run.RunId, ct);

            IReadOnlyList<LeasedTask> claimed = await frontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("q06-w"), 1), 1),
                TimeSpan.FromSeconds(30),
                ct);
            LeasedTask leased = Assert.Single(claimed);

            AttemptOutcome outcome = await engine.ExecuteTaskAsync(run.RunId, leased, run.Generation, ct);
            Assert.Equal(AttemptOutcomeKind.PermanentFailure, outcome.Kind);

            TaskQueryRecord? finalTask = await frontierStore.QueryTaskAsync(receipts[0].TaskId, ct);
            Assert.Equal(TaskState.Dead, finalTask!.State);
            IReadOnlyList<TaskAttemptRecord> attempts = await frontierStore.QueryAttemptsAsync(receipts[0].TaskId, ct);
            Assert.Single(attempts);
            Assert.Equal(AttemptOutcomeKind.PermanentFailure, attempts[0].Outcome);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    private static string BuildPythonD09Script() =>
        """
        import http.client
        import json
        import os
        import time
        import urllib.error
        import urllib.parse
        import urllib.request

        BASE_URL = os.environ["MAGUIRE_URL"].rstrip("/")
        TOKEN_A = os.environ["TOKEN_A"]
        TOKEN_B = os.environ["TOKEN_B"]
        SPIDER_ARCHIVE = os.environ["SPIDER_ARCHIVE"]
        WEBHOOK_URL = os.environ["WEBHOOK_URL"]

        def req(method, path, body=None, token=None, headers=None):
            h = {}
            if token:
                h["Authorization"] = f"Bearer {token}"
            if headers:
                h.update(headers)
            data = None
            if body is not None:
                data = json.dumps(body).encode("utf-8")
                h["Content-Type"] = "application/json"
            r = urllib.request.Request(f"{BASE_URL}{path}", data=data, headers=h, method=method)
            try:
                with urllib.request.urlopen(r, timeout=15) as resp:
                    raw = resp.read().decode("utf-8")
                    ct = resp.headers.get("Content-Type", "")
                    return resp.status, (json.loads(raw) if "json" in ct and raw else raw), dict(resp.headers)
            except urllib.error.HTTPError as e:
                raw = e.read().decode("utf-8")
                try:
                    parsed = json.loads(raw) if raw else {}
                except Exception:
                    parsed = raw
                return e.code, parsed, dict(e.headers)

        # 1. Unauthenticated /v1/* -> 401 ProblemDetails
        status, body, _ = req("GET", "/v1/capabilities")
        assert status == 401, f"Expected 401, got {status}: {body}"

        # 2. Health, OpenAPI, Capabilities
        s, live, _ = req("GET", "/health/live")
        assert s == 200 and live["status"] == "live", (s, live)
        s, ready, _ = req("GET", "/health/ready")
        assert s == 200 and ready["status"] == "ready", (s, ready)
        s, openapi, _ = req("GET", "/openapi/v1.json")
        assert s == 200 and "paths" in openapi, (s, openapi)
        s, caps, _ = req("GET", "/v1/capabilities", token=TOKEN_A)
        assert s == 200 and caps["product"] == "Maguire.Framework", (s, caps)

        # 3. Install & inspect Spider + Operations (IsOpenApi=false MUST be hidden & 403 on invoke)
        s, inst, _ = req("POST", "/v1/spiders", {"sourcePath": SPIDER_ARCHIVE, "activate": True}, token=TOKEN_A)
        assert s in (200, 201) and inst["state"] == "Active", (s, inst)
        s, ops, _ = req("GET", "/v1/spiders/catalog/operations", token=TOKEN_A)
        op_ids = [o["operationId"] for o in ops["operations"]]
        assert s == 200 and "price.fast" in op_ids and "internal.secret" not in op_ids, (s, ops)
        s_sec, body_sec, _ = req("POST", "/v1/spiders/catalog/operations/internal.secret/invoke", {"input": {"label": "x", "delayMs": 50}}, token=TOKEN_A)
        assert s_sec == 403, f"Expected 403 Forbidden for IsOpenApi=false, got {s_sec}: {body_sec}"

        # 3b. Concurrent idempotency barriers (identical, conflicting payload, and POST /v1/runs)
        import concurrent.futures, threading
        barrier_same = threading.Barrier(2)
        def invoke_same(_):
            barrier_same.wait()
            return req("POST", "/v1/spiders/catalog/operations/price.slow/invoke", {"input": {"label": "concurrent-review", "delayMs": 80}, "businessKey": "bk-concurrent-review", "waitTimeoutMs": 5000}, token=TOKEN_A, headers={"Idempotency-Key": "concurrent-review"})
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            res_same = list(pool.map(invoke_same, range(2)))
        assert all(r[0] == 200 for r in res_same), res_same
        assert res_same[0][1]["invocationId"] == res_same[1][1]["invocationId"], res_same

        barrier_conflict = threading.Barrier(2)
        def invoke_conflict(idx):
            barrier_conflict.wait()
            payload = {"input": {"label": f"conflict-{idx}", "delayMs": 80}, "businessKey": "bk-concurrent-conflict", "waitTimeoutMs": 5000}
            return req("POST", "/v1/spiders/catalog/operations/price.slow/invoke", payload, token=TOKEN_A, headers={"Idempotency-Key": "concurrent-conflict"})
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            res_conflict = list(pool.map(invoke_conflict, range(2)))
        statuses_conflict = sorted(r[0] for r in res_conflict)
        assert statuses_conflict == [200, 409], res_conflict
        conflict_detail = json.dumps(next(r[1] for r in res_conflict if r[0] == 409))
        assert "ux_runtime" not in conflict_detail and "PostgresException" not in conflict_detail, conflict_detail

        barrier_runs = threading.Barrier(2)
        def create_run_concurrent(_):
            barrier_runs.wait()
            return req("POST", "/v1/runs", {"spiderId": "catalog", "sealInput": True}, token=TOKEN_A, headers={"Idempotency-Key": "concurrent-run-create"})
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            res_runs = list(pool.map(create_run_concurrent, range(2)))
        assert all(r[0] in (200, 201) for r in res_runs), res_runs
        assert res_runs[0][1]["runId"] == res_runs[1][1]["runId"], res_runs

        # 3c. Non-retryable [SpiderOperation(IsRetryable = false)] failing with HttpRequestException -> strictly 1 attempt -> Dead
        s_nr, nr_body, _ = req("POST", "/v1/spiders/catalog/operations/order.submit/invoke", {"input": {"label": "q06", "delayMs": 50}, "businessKey": "bk-nonretry-q06", "waitTimeoutMs": 5000}, token=TOKEN_A, headers={"Idempotency-Key": "nonretry-q06"})
        assert s_nr == 200 and nr_body["state"] == "Dead", (s_nr, nr_body)
        s_nr_att, nr_att_body, _ = req("GET", f"/v1/tasks/{nr_body['rootTaskId']}/attempts", token=TOKEN_A)
        assert s_nr_att == 200 and len(nr_att_body["items"]) == 1, (s_nr_att, nr_att_body)

        # 4. Fast synchronous invoke (200 OK) + Idempotency replay + 409 Conflict
        fast_payload = {"input": {"sku": "SKU-1"}, "businessKey": "SKU-1", "waitTimeoutMs": 5000}
        s, inv1, _ = req("POST", "/v1/spiders/catalog/operations/price.fast/invoke", fast_payload, token=TOKEN_A, headers={"Idempotency-Key": "py-idem-1"})
        assert s == 200 and inv1["state"] == "Succeeded" and float(inv1["result"]["price"]) == 101.25, (s, inv1)

        s, inv_replay, _ = req("POST", "/v1/spiders/catalog/operations/price.fast/invoke", fast_payload, token=TOKEN_A, headers={"Idempotency-Key": "py-idem-1"})
        assert s == 200 and inv_replay["invocationId"] == inv1["invocationId"], (s, inv_replay)

        diff_payload = {"input": {"sku": "SKU-2"}, "businessKey": "SKU-2", "waitTimeoutMs": 5000}
        s, conflict, _ = req("POST", "/v1/spiders/catalog/operations/price.fast/invoke", diff_payload, token=TOKEN_A, headers={"Idempotency-Key": "py-idem-1"})
        assert s == 409, f"Expected 409 Conflict, got {s}: {conflict}"

        # 5. Slow invoke -> 202 Accepted -> client disconnects -> poll GET /v1/invocations/{id}
        slow_payload = {"input": {"label": "SLOW-1", "delayMs": 180}, "businessKey": "SLOW-1", "waitTimeoutMs": 20}
        s, slow_acc, _ = req("POST", "/v1/spiders/catalog/operations/price.slow/invoke", slow_payload, token=TOKEN_A, headers={"Idempotency-Key": "py-slow-1"})
        assert s == 202 and "invocationId" in slow_acc, (s, slow_acc)
        slow_id = slow_acc["invocationId"]
        deadline = time.time() + 15.0
        slow_done = None
        while time.time() < deadline:
            s, cur, _ = req("GET", f"/v1/invocations/{slow_id}", token=TOKEN_A)
            assert s == 200, (s, cur)
            if cur["state"] == "Succeeded":
                slow_done = cur
                break
            time.sleep(0.05)
        assert slow_done is not None and slow_done["result"]["completed"] is True, slow_done

        # 6. Store webhook signing secret in TenantSecretVault + register Webhook subscription
        s, sec, _ = req("PUT", "/v1/secrets/d09-webhook-ref", {
            "tenantId": "tenant-a",
            "value": "d09-webhook-secret"
        }, token=TOKEN_A)
        assert s == 200 and sec["stored"] is True, (s, sec)

        s, sub, _ = req("POST", "/v1/subscriptions", {
            "subscriptionId": "sub-d09-webhook",
            "kind": "Webhook",
            "destination": WEBHOOK_URL,
            "secretRef": "d09-webhook-ref",
            "eventTypeFilter": "catalog.price.updated"
        }, token=TOKEN_A)
        assert s == 201, (s, sub)

        # 7. Batch Run -> partial submit (unsealed) -> progress has NO fake % -> pause/resume -> final submit + seal
        s, run, _ = req("POST", "/v1/runs", {"spiderId": "catalog", "sealInput": False}, token=TOKEN_A)
        assert s == 201, (s, run)
        run_id = run["runId"]

        s, sub1, _ = req("POST", f"/v1/runs/{run_id}/tasks", {
            "seal": False,
            "tasks": [
                {"kind": "Operation", "targetName": "sku.fetch", "input": {"sku": "SKU-1"}, "businessKey": "SKU-1", "maxAttempts": 1},
                {"kind": "Operation", "targetName": "sku.fetch", "input": {"sku": "SKU-2"}, "businessKey": "SKU-2", "maxAttempts": 1},
            ]
        }, token=TOKEN_A)
        assert s == 200 and sub1["acceptedNewCount"] == 2, (s, sub1)

        s, prog1, _ = req("GET", f"/v1/runs/{run_id}/progress", token=TOKEN_A)
        assert s == 200 and prog1["isInputSealed"] is False and prog1.get("completionPercentage") is None, (s, prog1)

        # Pause + Resume with expectedRevision
        s, cur_run, _ = req("GET", f"/v1/runs/{run_id}", token=TOKEN_A)
        rev = cur_run["commandRevision"]
        s, paused, _ = req("POST", f"/v1/runs/{run_id}/pause", {"mode": "Drain", "expectedRevision": rev}, token=TOKEN_A)
        assert s == 200, (s, paused)
        # Wait briefly for barrier if pausing
        rchk = None
        for _ in range(100):
            s, rchk, _ = req("GET", f"/v1/runs/{run_id}", token=TOKEN_A)
            if rchk["state"] == "Paused":
                rev = rchk["commandRevision"]
                break
            time.sleep(0.05)
        assert rchk is not None and rchk["state"] == "Paused", rchk
        s, resumed, _ = req("POST", f"/v1/runs/{run_id}/resume", {"expectedRevision": rev}, token=TOKEN_A)
        assert s == 200 and resumed["state"] == "Running", (s, resumed)

        s, sub2, _ = req("POST", f"/v1/runs/{run_id}/tasks", {
            "seal": True,
            "tasks": [
                {"kind": "Operation", "targetName": "sku.fetch", "input": {"sku": "SKU-3"}, "businessKey": "SKU-3", "maxAttempts": 1},
                {"kind": "Operation", "targetName": "sku.fetch", "input": {"sku": "SKU-FAIL"}, "businessKey": "SKU-FAIL", "maxAttempts": 1},
            ]
        }, token=TOKEN_A)
        assert s == 200 and sub2["isInputSealed"] is True, (s, sub2)

        # Wait until CompletedWithErrors
        deadline = time.time() + 15.0
        while time.time() < deadline:
            s, rstate, _ = req("GET", f"/v1/runs/{run_id}", token=TOKEN_A)
            if rstate["state"] == "CompletedWithErrors":
                break
            time.sleep(0.05)
        assert rstate["state"] == "CompletedWithErrors", rstate

        # Query results with keyset cursor & businessKey filter
        s, page1, _ = req("GET", f"/v1/runs/{run_id}/results?limit=2", token=TOKEN_A)
        assert s == 200 and len(page1["items"]) == 2 and page1["hasMore"] is True, (s, page1)
        s, page2, _ = req("GET", f"/v1/runs/{run_id}/results?limit=2&cursor={page1['nextCursor']}", token=TOKEN_A)
        assert s == 200 and len(page2["items"]) == 1 and page2["hasMore"] is False, (s, page2)
        s, bk_res, _ = req("GET", f"/v1/runs/{run_id}/results?businessKey=SKU-1", token=TOKEN_A)
        assert s == 200 and len(bk_res["items"]) == 1 and bk_res["items"][0]["businessKey"] == "SKU-1", (s, bk_res)

        # Inspect Dead task -> attempts -> Replay -> Verify 2 attempts preserved & Run Succeeded
        s, dead_tasks, _ = req("GET", f"/v1/runs/{run_id}/tasks?state=Dead", token=TOKEN_A)
        assert s == 200 and len(dead_tasks["items"]) == 1, (s, dead_tasks)
        failed_task_id = dead_tasks["items"][0]["taskId"]

        s, att_before, _ = req("GET", f"/v1/tasks/{failed_task_id}/attempts", token=TOKEN_A)
        assert s == 200 and len(att_before["items"]) == 1 and att_before["items"][0]["outcome"] in ("RetryableFailure", "PermanentFailure"), (s, att_before)

        s, replayed, _ = req("POST", f"/v1/tasks/{failed_task_id}/replay", {"reason": "transient upstream fixed"}, token=TOKEN_A)
        assert s == 200 and replayed["currentState"] == "Ready" and replayed["runReopened"] is True, (s, replayed)

        deadline = time.time() + 15.0
        while time.time() < deadline:
            s, rstate, _ = req("GET", f"/v1/runs/{run_id}", token=TOKEN_A)
            if rstate["state"] == "Succeeded":
                break
            time.sleep(0.05)
        assert rstate["state"] == "Succeeded", rstate

        s, att_after, _ = req("GET", f"/v1/tasks/{failed_task_id}/attempts", token=TOKEN_A)
        assert s == 200 and len(att_after["items"]) == 2, (s, att_after)
        assert att_after["items"][0]["outcome"] in ("RetryableFailure", "PermanentFailure") and att_after["items"][1]["outcome"] == "Succeeded", att_after

        # 8. SSE Last-Event-ID delta resume check
        def fetch_sse(last_id=None):
            parsed = urllib.parse.urlparse(BASE_URL)
            conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
            hdrs = {"Authorization": f"Bearer {TOKEN_A}", "Accept": "text/event-stream"}
            if last_id is not None:
                hdrs["Last-Event-ID"] = str(last_id)
            conn.request("GET", f"/v1/runs/{run_id}/events?once=true", headers=hdrs)
            resp = conn.getresponse()
            assert resp.status == 200
            raw = resp.read().decode("utf-8")
            conn.close()
            frames = []
            for block in raw.strip().split("\n\n"):
                if not block.strip():
                    continue
                ev_id, ev_name, ev_data = None, None, None
                for line in block.splitlines():
                    if line.startswith("id:"):
                        ev_id = int(line[3:].strip())
                    elif line.startswith("event:"):
                        ev_name = line[6:].strip()
                    elif line.startswith("data:"):
                        ev_data = line[5:].strip()
                if ev_name:
                    frames.append((ev_id, ev_name, ev_data))
            return frames

        all_frames = fetch_sse()
        delta_frames = [f for f in all_frames if f[1] != "snapshot"]
        assert len(delta_frames) >= 3, all_frames
        resume_cursor = delta_frames[1][0]
        resumed_frames = fetch_sse(last_id=resume_cursor)
        resumed_deltas = [f for f in resumed_frames if f[1] != "snapshot"]
        assert all(f[0] > resume_cursor for f in resumed_deltas), (resume_cursor, resumed_deltas)
        assert len(resumed_deltas) == len(delta_frames) - 2, (len(resumed_deltas), len(delta_frames))

        # 9. Webhook delivery audit verification
        deadline = time.time() + 10.0
        deliveries = []
        while time.time() < deadline:
            s, del_resp, _ = req("GET", "/v1/subscriptions/sub-d09-webhook/deliveries", token=TOKEN_A)
            if s == 200 and len(del_resp["items"]) >= 1:
                deliveries = del_resp["items"]
                break
            time.sleep(0.05)
        assert len(deliveries) >= 1 and deliveries[0]["status"] == "Succeeded", deliveries

        # 10. Multi-tenant isolation: Tenant B MUST be rejected (403)
        s_run, _, _ = req("GET", f"/v1/runs/{run_id}", token=TOKEN_B)
        s_res, _, _ = req("GET", f"/v1/runs/{run_id}/results", token=TOKEN_B)
        s_inv, _, _ = req("GET", f"/v1/invocations/{slow_id}", token=TOKEN_B)
        s_sse, _, _ = req("GET", f"/v1/runs/{run_id}/events?once=true", token=TOKEN_B)
        assert s_run == 403 and s_res == 403 and s_inv == 403 and s_sse == 403, (s_run, s_res, s_inv, s_sse)

        # 11. Prometheus /metrics auth hardening + low-cardinality verification
        s_unauth, _, _ = req("GET", "/metrics")
        assert s_unauth == 401, f"Expected 401 on unauthenticated /metrics, got {s_unauth}"
        s_forbid, _, _ = req("GET", "/metrics", token=TOKEN_B)
        assert s_forbid == 403, f"Expected 403 on non-admin /metrics, got {s_forbid}"
        s, metrics_text, _ = req("GET", "/metrics", token=TOKEN_A)
        assert s == 200 and "maguire_executions_completed_total" in metrics_text, (s, metrics_text)
        assert "task_id=" not in metrics_text and "run_id=" not in metrics_text and "tenant_id=" not in metrics_text, metrics_text

        print(json.dumps({
            "ok": True,
            "runId": run_id,
            "replayAttemptsCount": len(att_after["items"]),
            "sseDeltaCount": len(delta_frames),
            "sseResumeVerified": True,
            "tenantIsolationVerified": True,
            "metricsLowCardinalityVerified": True,
            "concurrentIdempotencyVerified": True,
            "nonRetryableVerified": True,
            "internalOperationBlocked": True,
        }))
        """;

    private static async Task<(string Executable, string[] Arguments, string Kind)> PrepareOutOfProcessD09ClientAsync(
        string tempRoot,
        CancellationToken ct)
    {
        (string Exe, string[] ProbeArgs, string[] ScriptPrefix)[] pythonCandidates =
        [
            ("python3", ["--version"], []),
            ("python", ["--version"], []),
            ("py", ["-3", "--version"], ["-3"]),
        ];

        foreach ((string exe, string[] probeArgs, string[] scriptPrefix) in pythonCandidates)
        {
            if (await TryProbePython3Async(exe, probeArgs, ct))
            {
                string pyPath = Path.Combine(tempRoot, "d09_client.py");
                await File.WriteAllTextAsync(pyPath, BuildPythonD09Script(), ct);
                return (exe, [.. scriptPrefix, pyPath], $"Python ({exe})");
            }
        }

        string psPath = Path.Combine(tempRoot, "d09_client.ps1");
        await File.WriteAllTextAsync(psPath, BuildPowerShellD09Script(), ct);
        string psExe = OperatingSystem.IsWindows() ? "powershell.exe" : "pwsh";
        return (psExe, ["-NoProfile", "-ExecutionPolicy", "Bypass", "-File", psPath], $"PowerShell ({psExe})");
    }

    private static async Task<bool> TryProbePython3Async(string exe, string[] args, CancellationToken ct)
    {
        try
        {
            ProcessStartInfo psi = new(exe)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            foreach (string a in args)
            {
                psi.ArgumentList.Add(a);
            }

            using Process? proc = Process.Start(psi);
            if (proc is null)
            {
                return false;
            }

            Task<string> outTask = proc.StandardOutput.ReadToEndAsync(ct);
            Task<string> errTask = proc.StandardError.ReadToEndAsync(ct);
            await proc.WaitForExitAsync(ct).WaitAsync(TimeSpan.FromSeconds(5), ct);
            string combined = ((await outTask) + "\n" + (await errTask)).Trim();
            return proc.ExitCode == 0 && combined.Contains("Python 3.", StringComparison.OrdinalIgnoreCase);
        }
        catch
        {
            return false;
        }
    }

    private static string BuildPowerShellD09Script() => """
        $ErrorActionPreference = 'Stop'
        Add-Type -AssemblyName System.Net.Http

        $BASE_URL = $env:MAGUIRE_URL.TrimEnd('/')
        $TOKEN_A = $env:TOKEN_A
        $TOKEN_B = $env:TOKEN_B
        $SPIDER_ARCHIVE = $env:SPIDER_ARCHIVE
        $WEBHOOK_URL = $env:WEBHOOK_URL

        $http = New-Object System.Net.Http.HttpClient
        $http.Timeout = [TimeSpan]::FromSeconds(15)

        function Assert-True([bool]$Cond, [string]$Msg) {
            if (-not $Cond) {
                throw "ASSERTION FAILED: $Msg"
            }
        }

        function Invoke-Api {
            param(
                [string]$Method,
                [string]$Path,
                $Body = $null,
                [string]$Token = $null,
                [hashtable]$Headers = @{}
            )
            $req = New-Object System.Net.Http.HttpRequestMessage((New-Object System.Net.Http.HttpMethod($Method)), "$BASE_URL$Path")
            if ($Token) {
                $req.Headers.Authorization = New-Object System.Net.Http.Headers.AuthenticationHeaderValue('Bearer', $Token)
            }
            foreach ($k in $Headers.Keys) {
                $null = $req.Headers.TryAddWithoutValidation($k, [string]$Headers[$k])
            }
            if ($null -ne $Body) {
                $json = $Body | ConvertTo-Json -Depth 12 -Compress
                $req.Content = New-Object System.Net.Http.StringContent($json, [System.Text.Encoding]::UTF8, 'application/json')
            }
            $resp = $http.SendAsync($req).GetAwaiter().GetResult()
            $raw = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
            $ct = if ($resp.Content.Headers.ContentType) { $resp.Content.Headers.ContentType.MediaType } else { '' }
            $parsed = $raw
            if ($raw -and ($ct -like '*json*')) {
                try { $parsed = $raw | ConvertFrom-Json } catch { $parsed = $raw }
            }
            return @{ Status = [int]$resp.StatusCode; Body = $parsed; Raw = $raw }
        }

        # 1. Unauthenticated /v1/* -> 401
        $r = Invoke-Api -Method GET -Path '/v1/capabilities'
        Assert-True ($r.Status -eq 401) "Expected 401 on /v1/capabilities, got $($r.Status)"

        # 2. Health, OpenAPI, Capabilities
        $r = Invoke-Api -Method GET -Path '/health/live'
        Assert-True ($r.Status -eq 200 -and $r.Body.status -eq 'live') "health/live failed: $($r.Status)"
        $r = Invoke-Api -Method GET -Path '/health/ready'
        Assert-True ($r.Status -eq 200 -and $r.Body.status -eq 'ready') "health/ready failed: $($r.Status)"
        $r = Invoke-Api -Method GET -Path '/openapi/v1.json'
        Assert-True ($r.Status -eq 200 -and $null -ne $r.Body.paths) "openapi failed: $($r.Status)"
        $r = Invoke-Api -Method GET -Path '/v1/capabilities' -Token $TOKEN_A
        Assert-True ($r.Status -eq 200 -and $r.Body.product -eq 'Maguire.Framework') "capabilities failed: $($r.Status)"

        # 3. Install & inspect Spider + Operations (IsOpenApi=false hidden & 403)
        $r = Invoke-Api -Method POST -Path '/v1/spiders' -Body @{ sourcePath = $SPIDER_ARCHIVE; activate = $true } -Token $TOKEN_A
        Assert-True (($r.Status -in 200,201) -and $r.Body.state -eq 'Active') "install failed: $($r.Status) $($r.Raw)"
        $r = Invoke-Api -Method GET -Path '/v1/spiders/catalog/operations' -Token $TOKEN_A
        $opIds = @($r.Body.operations | ForEach-Object { $_.operationId })
        Assert-True ($r.Status -eq 200 -and ($opIds -contains 'price.fast') -and -not ($opIds -contains 'internal.secret')) "ops check failed: $($r.Raw)"
        $r = Invoke-Api -Method POST -Path '/v1/spiders/catalog/operations/internal.secret/invoke' -Body @{ input = @{ label = 'x'; delayMs = 50 } } -Token $TOKEN_A
        Assert-True ($r.Status -eq 403) "Expected 403 for internal.secret, got $($r.Status)"

        # 3b. Concurrent idempotency barriers (identical, conflicting, POST /v1/runs)
        function Invoke-ConcurrentPair([string]$Path, [string]$Body0, [string]$Body1, [string]$IdemKey) {
            $barrier = New-Object System.Threading.Barrier(2)
            $pool = [RunspaceFactory]::CreateRunspacePool(1, 2)
            $pool.Open()
            $script = {
                param($url, $path, $tok, $bodyJson, $idem, $bar)
                Add-Type -AssemblyName System.Net.Http
                $c = New-Object System.Net.Http.HttpClient
                $c.Timeout = [TimeSpan]::FromSeconds(15)
                $req = New-Object System.Net.Http.HttpRequestMessage([System.Net.Http.HttpMethod]::Post, "$url$path")
                $req.Headers.Authorization = New-Object System.Net.Http.Headers.AuthenticationHeaderValue('Bearer', $tok)
                $null = $req.Headers.TryAddWithoutValidation('Idempotency-Key', $idem)
                $req.Content = New-Object System.Net.Http.StringContent($bodyJson, [System.Text.Encoding]::UTF8, 'application/json')
                $bar.SignalAndWait()
                $resp = $c.SendAsync($req).GetAwaiter().GetResult()
                $raw = $resp.Content.ReadAsStringAsync().GetAwaiter().GetResult()
                $c.Dispose()
                return @{ Status = [int]$resp.StatusCode; Raw = $raw; Body = ($raw | ConvertFrom-Json) }
            }
            $ps0 = [PowerShell]::Create(); $ps0.RunspacePool = $pool
            $null = $ps0.AddScript($script).AddArgument($BASE_URL).AddArgument($Path).AddArgument($TOKEN_A).AddArgument($Body0).AddArgument($IdemKey).AddArgument($barrier)
            $ps1 = [PowerShell]::Create(); $ps1.RunspacePool = $pool
            $null = $ps1.AddScript($script).AddArgument($BASE_URL).AddArgument($Path).AddArgument($TOKEN_A).AddArgument($Body1).AddArgument($IdemKey).AddArgument($barrier)
            $h0 = $ps0.BeginInvoke()
            $h1 = $ps1.BeginInvoke()
            $res0 = $ps0.EndInvoke($h0)[0]
            $res1 = $ps1.EndInvoke($h1)[0]
            $ps0.Dispose(); $ps1.Dispose(); $pool.Close(); $pool.Dispose(); $barrier.Dispose()
            return @($res0, $res1)
        }

        $sameJson = (@{ input = @{ label = 'concurrent-review'; delayMs = 80 }; businessKey = 'bk-concurrent-review'; waitTimeoutMs = 5000 } | ConvertTo-Json -Compress)
        $resSame = Invoke-ConcurrentPair '/v1/spiders/catalog/operations/price.slow/invoke' $sameJson $sameJson 'concurrent-review'
        Assert-True ($resSame[0].Status -eq 200 -and $resSame[1].Status -eq 200) "concurrent same failed"
        Assert-True ($resSame[0].Body.invocationId -eq $resSame[1].Body.invocationId) "concurrent same invocationId mismatch"

        $conf0 = (@{ input = @{ label = 'conflict-0'; delayMs = 80 }; businessKey = 'bk-concurrent-conflict'; waitTimeoutMs = 5000 } | ConvertTo-Json -Compress)
        $conf1 = (@{ input = @{ label = 'conflict-1'; delayMs = 80 }; businessKey = 'bk-concurrent-conflict'; waitTimeoutMs = 5000 } | ConvertTo-Json -Compress)
        $resConf = Invoke-ConcurrentPair '/v1/spiders/catalog/operations/price.slow/invoke' $conf0 $conf1 'concurrent-conflict'
        $confStatuses = @($resConf[0].Status, $resConf[1].Status) | Sort-Object
        Assert-True ($confStatuses[0] -eq 200 -and $confStatuses[1] -eq 409) "concurrent conflict expected [200,409], got $($confStatuses -join ',')"
        $conf409 = ($resConf | Where-Object { $_.Status -eq 409 })[0].Raw
        Assert-True (-not $conf409.Contains('ux_runtime') -and -not $conf409.Contains('PostgresException')) "conflict detail leaked internals: $conf409"

        $runJson = (@{ spiderId = 'catalog'; sealInput = $true } | ConvertTo-Json -Compress)
        $resRuns = Invoke-ConcurrentPair '/v1/runs' $runJson $runJson 'concurrent-run-create'
        Assert-True (($resRuns[0].Status -in 200,201) -and ($resRuns[1].Status -in 200,201)) "concurrent runs failed"
        Assert-True ($resRuns[0].Body.runId -eq $resRuns[1].Body.runId) "concurrent runs runId mismatch"

        # 3c. Non-retryable operation -> strictly 1 attempt -> Dead
        $rNr = Invoke-Api -Method POST -Path '/v1/spiders/catalog/operations/order.submit/invoke' -Body @{ input = @{ label = 'q06'; delayMs = 50 }; businessKey = 'bk-nonretry-q06'; waitTimeoutMs = 5000 } -Token $TOKEN_A -Headers @{ 'Idempotency-Key' = 'nonretry-q06' }
        Assert-True ($rNr.Status -eq 200 -and $rNr.Body.state -eq 'Dead') "non-retryable failed: $($rNr.Raw)"
        $rNrAtt = Invoke-Api -Method GET -Path "/v1/tasks/$($rNr.Body.rootTaskId)/attempts" -Token $TOKEN_A
        Assert-True ($rNrAtt.Status -eq 200 -and $rNrAtt.Body.items.Count -eq 1) "non-retryable attempts count != 1"

        # 4. Fast synchronous invoke + replay + 409 conflict
        $fastPayload = @{ input = @{ sku = 'SKU-1' }; businessKey = 'SKU-1'; waitTimeoutMs = 5000 }
        $rFast = Invoke-Api -Method POST -Path '/v1/spiders/catalog/operations/price.fast/invoke' -Body $fastPayload -Token $TOKEN_A -Headers @{ 'Idempotency-Key' = 'py-idem-1' }
        Assert-True ($rFast.Status -eq 200 -and $rFast.Body.state -eq 'Succeeded' -and [double]$rFast.Body.result.price -eq 101.25) "fast invoke failed: $($rFast.Raw)"
        $rReplay = Invoke-Api -Method POST -Path '/v1/spiders/catalog/operations/price.fast/invoke' -Body $fastPayload -Token $TOKEN_A -Headers @{ 'Idempotency-Key' = 'py-idem-1' }
        Assert-True ($rReplay.Status -eq 200 -and $rReplay.Body.invocationId -eq $rFast.Body.invocationId) "fast replay mismatch"
        $rDiff = Invoke-Api -Method POST -Path '/v1/spiders/catalog/operations/price.fast/invoke' -Body @{ input = @{ sku = 'SKU-2' }; businessKey = 'SKU-2'; waitTimeoutMs = 5000 } -Token $TOKEN_A -Headers @{ 'Idempotency-Key' = 'py-idem-1' }
        Assert-True ($rDiff.Status -eq 409) "expected 409 conflict, got $($rDiff.Status)"

        # 5. Slow invoke -> 202 Accepted -> poll GET /v1/invocations/{id}
        $rSlow = Invoke-Api -Method POST -Path '/v1/spiders/catalog/operations/price.slow/invoke' -Body @{ input = @{ label = 'SLOW-1'; delayMs = 180 }; businessKey = 'SLOW-1'; waitTimeoutMs = 20 } -Token $TOKEN_A -Headers @{ 'Idempotency-Key' = 'py-slow-1' }
        Assert-True ($rSlow.Status -eq 202 -and $null -ne $rSlow.Body.invocationId) "slow invoke expected 202, got $($rSlow.Status)"
        $slowId = $rSlow.Body.invocationId
        $slowDone = $null
        $deadline = [DateTimeOffset]::UtcNow.AddSeconds(15)
        while ([DateTimeOffset]::UtcNow -lt $deadline) {
            $cur = Invoke-Api -Method GET -Path "/v1/invocations/$slowId" -Token $TOKEN_A
            Assert-True ($cur.Status -eq 200) "poll slow failed"
            if ($cur.Body.state -eq 'Succeeded') { $slowDone = $cur.Body; break }
            Start-Sleep -Milliseconds 50
        }
        Assert-True ($null -ne $slowDone -and $slowDone.result.completed -eq $true) "slow invoke did not complete"

        # 6. TenantSecretVault + Webhook subscription
        $rSec = Invoke-Api -Method PUT -Path '/v1/secrets/d09-webhook-ref' -Body @{ tenantId = 'tenant-a'; value = 'd09-webhook-secret' } -Token $TOKEN_A
        Assert-True ($rSec.Status -eq 200 -and $rSec.Body.stored -eq $true) "secret store failed"
        $rSub = Invoke-Api -Method POST -Path '/v1/subscriptions' -Body @{ subscriptionId = 'sub-d09-webhook'; kind = 'Webhook'; destination = $WEBHOOK_URL; secretRef = 'd09-webhook-ref'; eventTypeFilter = 'catalog.price.updated' } -Token $TOKEN_A
        Assert-True ($rSub.Status -eq 201) "subscription create failed: $($rSub.Status)"

        # 7. Batch Run -> unsealed progress null % -> pause/resume -> final submit + seal
        $rRun = Invoke-Api -Method POST -Path '/v1/runs' -Body @{ spiderId = 'catalog'; sealInput = $false } -Token $TOKEN_A
        Assert-True ($rRun.Status -eq 201) "create run failed"
        $runId = $rRun.Body.runId

        $rSub1 = Invoke-Api -Method POST -Path "/v1/runs/$runId/tasks" -Body @{
            seal = $false
            tasks = @(
                @{ kind = 'Operation'; targetName = 'sku.fetch'; input = @{ sku = 'SKU-1' }; businessKey = 'SKU-1'; maxAttempts = 1 },
                @{ kind = 'Operation'; targetName = 'sku.fetch'; input = @{ sku = 'SKU-2' }; businessKey = 'SKU-2'; maxAttempts = 1 }
            )
        } -Token $TOKEN_A
        Assert-True ($rSub1.Status -eq 200 -and $rSub1.Body.acceptedNewCount -eq 2) "sub1 failed"

        $rProg1 = Invoke-Api -Method GET -Path "/v1/runs/$runId/progress" -Token $TOKEN_A
        Assert-True ($rProg1.Status -eq 200 -and $rProg1.Body.isInputSealed -eq $false -and $null -eq $rProg1.Body.completionPercentage) "prog1 unsealed check failed"

        $rCur = Invoke-Api -Method GET -Path "/v1/runs/$runId" -Token $TOKEN_A
        $rev = $rCur.Body.commandRevision
        $rPause = Invoke-Api -Method POST -Path "/v1/runs/$runId/pause" -Body @{ mode = 'Drain'; expectedRevision = $rev } -Token $TOKEN_A
        Assert-True ($rPause.Status -eq 200) "pause failed"
        $rchk = $null
        for ($i = 0; $i -lt 100; $i++) {
            $tmp = Invoke-Api -Method GET -Path "/v1/runs/$runId" -Token $TOKEN_A
            $rchk = $tmp.Body
            if ($rchk.state -eq 'Paused') { $rev = $rchk.commandRevision; break }
            Start-Sleep -Milliseconds 50
        }
        Assert-True ($null -ne $rchk -and $rchk.state -eq 'Paused') "run did not pause"
        $rResume = Invoke-Api -Method POST -Path "/v1/runs/$runId/resume" -Body @{ expectedRevision = $rev } -Token $TOKEN_A
        Assert-True ($rResume.Status -eq 200 -and $rResume.Body.state -eq 'Running') "resume failed"

        $rSub2 = Invoke-Api -Method POST -Path "/v1/runs/$runId/tasks" -Body @{
            seal = $true
            tasks = @(
                @{ kind = 'Operation'; targetName = 'sku.fetch'; input = @{ sku = 'SKU-3' }; businessKey = 'SKU-3'; maxAttempts = 1 },
                @{ kind = 'Operation'; targetName = 'sku.fetch'; input = @{ sku = 'SKU-FAIL' }; businessKey = 'SKU-FAIL'; maxAttempts = 1 }
            )
        } -Token $TOKEN_A
        Assert-True ($rSub2.Status -eq 200 -and $rSub2.Body.isInputSealed -eq $true) "sub2 failed"

        $rstate = $null
        $deadline = [DateTimeOffset]::UtcNow.AddSeconds(15)
        while ([DateTimeOffset]::UtcNow -lt $deadline) {
            $rstate = (Invoke-Api -Method GET -Path "/v1/runs/$runId" -Token $TOKEN_A).Body
            if ($rstate.state -eq 'CompletedWithErrors') { break }
            Start-Sleep -Milliseconds 50
        }
        Assert-True ($rstate.state -eq 'CompletedWithErrors') "expected CompletedWithErrors, got $($rstate.state)"

        $p1 = Invoke-Api -Method GET -Path "/v1/runs/$runId/results?limit=2" -Token $TOKEN_A
        Assert-True ($p1.Status -eq 200 -and $p1.Body.items.Count -eq 2 -and $p1.Body.hasMore -eq $true) "page1 failed"
        $p2 = Invoke-Api -Method GET -Path "/v1/runs/$runId/results?limit=2&cursor=$($p1.Body.nextCursor)" -Token $TOKEN_A
        Assert-True ($p2.Status -eq 200 -and $p2.Body.items.Count -eq 1 -and $p2.Body.hasMore -eq $false) "page2 failed"
        $bk = Invoke-Api -Method GET -Path "/v1/runs/$runId/results?businessKey=SKU-1" -Token $TOKEN_A
        Assert-True ($bk.Status -eq 200 -and $bk.Body.items.Count -eq 1 -and $bk.Body.items[0].businessKey -eq 'SKU-1') "bk filter failed"

        $dead = Invoke-Api -Method GET -Path "/v1/runs/$runId/tasks?state=Dead" -Token $TOKEN_A
        Assert-True ($dead.Status -eq 200 -and $dead.Body.items.Count -eq 1) "dead tasks failed"
        $failedTaskId = $dead.Body.items[0].taskId

        $attBefore = Invoke-Api -Method GET -Path "/v1/tasks/$failedTaskId/attempts" -Token $TOKEN_A
        Assert-True ($attBefore.Status -eq 200 -and $attBefore.Body.items.Count -eq 1 -and ($attBefore.Body.items[0].outcome -in 'RetryableFailure','PermanentFailure')) "att before failed"

        $replayed = Invoke-Api -Method POST -Path "/v1/tasks/$failedTaskId/replay" -Body @{ reason = 'transient upstream fixed' } -Token $TOKEN_A
        Assert-True ($replayed.Status -eq 200 -and $replayed.Body.currentState -eq 'Ready' -and $replayed.Body.runReopened -eq $true) "replay failed"

        $deadline = [DateTimeOffset]::UtcNow.AddSeconds(15)
        while ([DateTimeOffset]::UtcNow -lt $deadline) {
            $rstate = (Invoke-Api -Method GET -Path "/v1/runs/$runId" -Token $TOKEN_A).Body
            if ($rstate.state -eq 'Succeeded') { break }
            Start-Sleep -Milliseconds 50
        }
        Assert-True ($rstate.state -eq 'Succeeded') "replayed run did not succeed"

        $attAfter = Invoke-Api -Method GET -Path "/v1/tasks/$failedTaskId/attempts" -Token $TOKEN_A
        Assert-True ($attAfter.Status -eq 200 -and $attAfter.Body.items.Count -eq 2) "att after count != 2"
        Assert-True (($attAfter.Body.items[0].outcome -in 'RetryableFailure','PermanentFailure') -and $attAfter.Body.items[1].outcome -eq 'Succeeded') "att after outcomes mismatch"

        # 8. SSE Last-Event-ID delta resume check
        function Fetch-Sse($LastId = $null) {
            $hdrs = @{ 'Accept' = 'text/event-stream' }
            if ($null -ne $LastId) { $hdrs['Last-Event-ID'] = [string]$LastId }
            $res = Invoke-Api -Method GET -Path "/v1/runs/$runId/events?once=true" -Token $TOKEN_A -Headers $hdrs
            Assert-True ($res.Status -eq 200) "SSE status $($res.Status)"
            $frames = @()
            $blocks = ($res.Raw -replace "`r`n","`n").Trim() -split "`n`n"
            foreach ($b in $blocks) {
                if (-not $b.Trim()) { continue }
                $evId = $null; $evName = $null; $evData = $null
                foreach ($line in ($b -split "`n")) {
                    if ($line.StartsWith('id:')) { $evId = [long]$line.Substring(3).Trim() }
                    elseif ($line.StartsWith('event:')) { $evName = $line.Substring(6).Trim() }
                    elseif ($line.StartsWith('data:')) { $evData = $line.Substring(5).Trim() }
                }
                if ($evName) { $frames += ,@($evId, $evName, $evData) }
            }
            return ,$frames
        }

        $allFrames = Fetch-Sse
        $deltaFrames = @($allFrames | Where-Object { $_[1] -ne 'snapshot' })
        Assert-True ($deltaFrames.Count -ge 3) "expected >= 3 SSE delta frames, got $($deltaFrames.Count)"
        $resumeCursor = $deltaFrames[1][0]
        $resumedFrames = Fetch-Sse -LastId $resumeCursor
        $resumedDeltas = @($resumedFrames | Where-Object { $_[1] -ne 'snapshot' })
        Assert-True ($resumedDeltas.Count -eq ($deltaFrames.Count - 2)) "resumed delta count mismatch: $($resumedDeltas.Count) vs $($deltaFrames.Count - 2)"
        foreach ($f in $resumedDeltas) { Assert-True ($f[0] -gt $resumeCursor) "resumed frame id <= cursor" }

        # 9. Webhook delivery audit verification
        $deliveries = @()
        $deadline = [DateTimeOffset]::UtcNow.AddSeconds(10)
        while ([DateTimeOffset]::UtcNow -lt $deadline) {
            $delResp = Invoke-Api -Method GET -Path '/v1/subscriptions/sub-d09-webhook/deliveries' -Token $TOKEN_A
            if ($delResp.Status -eq 200 -and $delResp.Body.items.Count -ge 1) {
                $deliveries = @($delResp.Body.items)
                break
            }
            Start-Sleep -Milliseconds 50
        }
        Assert-True ($deliveries.Count -ge 1 -and $deliveries[0].status -eq 'Succeeded') "webhook delivery check failed"

        # 10. Multi-tenant isolation: Tenant B MUST be rejected (403)
        Assert-True ((Invoke-Api -Method GET -Path "/v1/runs/$runId" -Token $TOKEN_B).Status -eq 403) "tenant B run not 403"
        Assert-True ((Invoke-Api -Method GET -Path "/v1/runs/$runId/results" -Token $TOKEN_B).Status -eq 403) "tenant B results not 403"
        Assert-True ((Invoke-Api -Method GET -Path "/v1/invocations/$slowId" -Token $TOKEN_B).Status -eq 403) "tenant B invocation not 403"
        Assert-True ((Invoke-Api -Method GET -Path "/v1/runs/$runId/events?once=true" -Token $TOKEN_B).Status -eq 403) "tenant B sse not 403"

        # 11. Prometheus /metrics auth hardening + low-cardinality verification
        Assert-True ((Invoke-Api -Method GET -Path '/metrics').Status -eq 401) "unauthenticated /metrics expected 401"
        Assert-True ((Invoke-Api -Method GET -Path '/metrics' -Token $TOKEN_B).Status -eq 403) "non-admin /metrics expected 403"
        $m = Invoke-Api -Method GET -Path '/metrics' -Token $TOKEN_A
        Assert-True ($m.Status -eq 200 -and $m.Raw.Contains('maguire_executions_completed_total')) "metrics missing counter: $($m.Status)"
        Assert-True (-not $m.Raw.Contains('task_id=') -and -not $m.Raw.Contains('run_id=') -and -not $m.Raw.Contains('tenant_id=')) "metrics leaked high-cardinality label"

        $http.Dispose()

        $summary = [ordered]@{
            ok = $true
            runId = $runId
            replayAttemptsCount = $attAfter.Body.items.Count
            sseDeltaCount = $deltaFrames.Count
            sseResumeVerified = $true
            tenantIsolationVerified = $true
            metricsLowCardinalityVerified = $true
            concurrentIdempotencyVerified = $true
            nonRetryableVerified = $true
            internalOperationBlocked = $true
        }
        Write-Output ($summary | ConvertTo-Json -Compress)
        """;

    [Fact]
    public async Task SplitRole_Coordinator_Worker_Api_ThreeProcesses_DynamicPluginInstall_And_WorkerDrain_Q07()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q07_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string packagesRoot = Path.Combine(tempRoot, "packages");
        Directory.CreateDirectory(packagesRoot);

        string? pgDbName = null;
        HostProcessHandle? coordProc = null;
        HostProcessHandle? workerProc = null;
        HostProcessHandle? apiProc = null;

        try
        {
            pgDbName = $"maguire_q07_{Guid.NewGuid():N}"[..24];
            string pgConn = await CreateEphemeralPgDatabaseAsync(pgDbName);

            string archivePath = await CreateAndPackD09SpiderArchiveAsync(tempRoot, ct);
            string tokenA = "q07-token-a";
            string apiKeysEncoded = $"{tokenA}=tenant-a:true:spiders:write,policies:write,cluster:write";

            // Start Coordinator & Worker BEFORE API installs any plugin!
            coordProc = await StartMaguireHostProcessAsync(
                role: "coordinator",
                storage: "postgres",
                connectionString: pgConn,
                packagesRoot: packagesRoot,
                apiKeysEncoded: apiKeysEncoded,
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true,
                workerId: "split-coord-1");

            workerProc = await StartMaguireHostProcessAsync(
                role: "worker",
                storage: "postgres",
                connectionString: pgConn,
                packagesRoot: packagesRoot,
                apiKeysEncoded: apiKeysEncoded,
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true,
                workerId: "split-worker-1");

            // Give coordinator + worker 1 second alive with 0 loaded plugins before API installs plugin.
            await Task.Delay(TimeSpan.FromSeconds(1), ct);

            apiProc = await StartMaguireHostProcessAsync(
                role: "api",
                storage: "postgres",
                connectionString: pgConn,
                packagesRoot: packagesRoot,
                apiKeysEncoded: apiKeysEncoded,
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true,
                workerId: "split-api-1");

            using HttpClient http = new()
            {
                BaseAddress = new Uri(apiProc.HttpUrl, UriKind.Absolute),
                Timeout = TimeSpan.FromSeconds(20),
            };
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", tokenA);

            // 1. Install with activate=false -> must stay Loaded and reject new invocations/runs with 409 Conflict!
            using HttpResponseMessage installLoaded = await http.PostAsJsonAsync(
                "/v1/spiders",
                new { sourcePath = archivePath, activate = false },
                ct);
            Assert.True(installLoaded.IsSuccessStatusCode, await installLoaded.Content.ReadAsStringAsync(ct));

            using HttpResponseMessage unactivatedInvoke = await http.PostAsJsonAsync(
                "/v1/spiders/catalog/operations/price.fast/invoke",
                new { spiderVersion = "1.0.0", input = new { sku = "SKU-NO" }, waitTimeoutMs = 2000 },
                ct);
            Assert.Equal(HttpStatusCode.Conflict, unactivatedInvoke.StatusCode);

            using HttpResponseMessage unactivatedRun = await http.PostAsJsonAsync(
                "/v1/runs",
                new { spiderId = "catalog", spiderVersion = "1.0.0", sealInput = true },
                ct);
            Assert.Equal(HttpStatusCode.Conflict, unactivatedRun.StatusCode);

            // 2. Activate version on API process -> split Worker discovers watermark change dynamically & executes!
            using HttpResponseMessage activateResp = await http.PostAsJsonAsync(
                "/v1/spiders/catalog/versions/1.0.0/activate",
                new { activationMode = "GracefulDrain" },
                ct);
            Assert.True(activateResp.IsSuccessStatusCode, await activateResp.Content.ReadAsStringAsync(ct));

            using HttpResponseMessage fastInvoke = await http.PostAsJsonAsync(
                "/v1/spiders/catalog/operations/price.fast/invoke",
                new { input = new { sku = "SPLIT-1" }, businessKey = "SPLIT-1", waitTimeoutMs = 10_000 },
                ct);
            Assert.Equal(HttpStatusCode.OK, fastInvoke.StatusCode);
            using (JsonDocument fastDoc = JsonDocument.Parse(await fastInvoke.Content.ReadAsStringAsync(ct)))
            {
                Assert.Equal("Succeeded", fastDoc.RootElement.GetProperty("state").GetString());
            }

            // 3. Batch Run across split roles -> all Succeeded, zero Dead tasks from unloaded plugin!
            using HttpResponseMessage runResp = await http.PostAsJsonAsync(
                "/v1/runs",
                new
                {
                    spiderId = "catalog",
                    sealInput = true,
                    tasks = new[]
                    {
                        new { kind = "Operation", targetName = "sku.fetch", input = new { sku = "SPLIT-A" }, businessKey = "SPLIT-A", maxAttempts = 1 },
                        new { kind = "Operation", targetName = "sku.fetch", input = new { sku = "SPLIT-B" }, businessKey = "SPLIT-B", maxAttempts = 1 },
                    },
                },
                ct);
            string runRespBody = await runResp.Content.ReadAsStringAsync(ct);
            if (runResp.StatusCode != HttpStatusCode.Created)
            {
                string apiErr = await apiProc.TryReadStderrSoFarAsync();
                Assert.Fail($"POST /v1/runs failed ({runResp.StatusCode}): {runRespBody}\nAPI STDERR:\n{apiErr}");
            }
            string splitRunId;
            using (JsonDocument runDoc = JsonDocument.Parse(await runResp.Content.ReadAsStringAsync(ct)))
            {
                splitRunId = runDoc.RootElement.GetProperty("runId").GetString()!;
            }

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(15);
            string finalRunState = string.Empty;
            while (DateTimeOffset.UtcNow < deadline)
            {
                using HttpResponseMessage rget = await http.GetAsync($"/v1/runs/{splitRunId}", ct);
                Assert.Equal(HttpStatusCode.OK, rget.StatusCode);
                using JsonDocument rdoc = JsonDocument.Parse(await rget.Content.ReadAsStringAsync(ct));
                finalRunState = rdoc.RootElement.GetProperty("state").GetString()!;
                if (finalRunState == "Succeeded")
                {
                    break;
                }

                await Task.Delay(50, ct);
            }

            Assert.Equal("Succeeded", finalRunState);

            // 4. Drain worker via REST -> transitions to Offline and refuses claiming subsequent tasks!
            using HttpResponseMessage drainResp = await http.PostAsync("/v1/workers/split-worker-1/drain", content: null, ct);
            Assert.Equal(HttpStatusCode.OK, drainResp.StatusCode);

            DateTimeOffset drainDeadline = DateTimeOffset.UtcNow.AddSeconds(10);
            string workerState = string.Empty;
            while (DateTimeOffset.UtcNow < drainDeadline)
            {
                using HttpResponseMessage wlist = await http.GetAsync("/v1/workers", ct);
                Assert.Equal(HttpStatusCode.OK, wlist.StatusCode);
                using JsonDocument wdoc = JsonDocument.Parse(await wlist.Content.ReadAsStringAsync(ct));
                foreach (JsonElement item in wdoc.RootElement.GetProperty("items").EnumerateArray())
                {
                    if (item.GetProperty("workerId").GetString() == "split-worker-1")
                    {
                        workerState = item.GetProperty("state").GetString()!;
                    }
                }

                if (workerState == "Offline")
                {
                    break;
                }

                await Task.Delay(50, ct);
            }

            Assert.Equal("Offline", workerState);

            using HttpResponseMessage afterDrainRun = await http.PostAsJsonAsync(
                "/v1/runs",
                new
                {
                    spiderId = "catalog",
                    sealInput = true,
                    tasks = new[]
                    {
                        new { kind = "Operation", targetName = "sku.fetch", input = new { sku = "AFTER-DRAIN" }, businessKey = "AFTER-DRAIN", maxAttempts = 1 },
                    },
                },
                ct);
            Assert.Equal(HttpStatusCode.Created, afterDrainRun.StatusCode);
            string afterDrainRunId;
            using (JsonDocument afterDoc = JsonDocument.Parse(await afterDrainRun.Content.ReadAsStringAsync(ct)))
            {
                afterDrainRunId = afterDoc.RootElement.GetProperty("runId").GetString()!;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            using HttpResponseMessage afterTasks = await http.GetAsync($"/v1/runs/{afterDrainRunId}/tasks", ct);
            Assert.Equal(HttpStatusCode.OK, afterTasks.StatusCode);
            using JsonDocument tdoc = JsonDocument.Parse(await afterTasks.Content.ReadAsStringAsync(ct));
            JsonElement firstTask = tdoc.RootElement.GetProperty("items")[0];
            Assert.Equal("Ready", firstTask.GetProperty("state").GetString());
        }
        finally
        {
            if (apiProc is not null)
            {
                await apiProc.DisposeAsync();
            }

            if (workerProc is not null)
            {
                await workerProc.DisposeAsync();
            }

            if (coordProc is not null)
            {
                await coordProc.DisposeAsync();
            }

            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task GrpcClusterControl_With_No_ApiKeys_Fails_Closed_Unauthenticated_Q08()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q08_grpc_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q08.db")};Mode=ReadWriteCreate;Cache=Shared";
        await SqliteDatabaseMigrator.MigrateAsync(sqliteConn, ct);

        HostProcessHandle? apiProc = null;
        try
        {
            apiProc = await StartMaguireHostProcessAsync(
                role: "api",
                storage: "sqlite",
                connectionString: sqliteConn,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: string.Empty,
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            using GrpcChannel channel = GrpcChannel.ForAddress(apiProc.GrpcUrl!);
            MaguireClusterControl.MaguireClusterControlClient client = new(channel);

            RpcException capsEx = await Assert.ThrowsAsync<RpcException>(() =>
                client.GetCapabilitiesAsync(new GetCapabilitiesRequest(), cancellationToken: ct).ResponseAsync);
            Assert.Equal(StatusCode.Unauthenticated, capsEx.StatusCode);

            RpcException regEx = await Assert.ThrowsAsync<RpcException>(() =>
                client.RegisterWorkerAsync(new RegisterWorkerRequest { WorkerId = "anon", Incarnation = 1 }, cancellationToken: ct).ResponseAsync);
            Assert.Equal(StatusCode.Unauthenticated, regEx.StatusCode);
        }
        finally
        {
            if (apiProc is not null)
            {
                await apiProc.DisposeAsync();
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task ScheduledPlan_Via_HttpApi_Fires_And_Executes_Operation_EndToEnd_Q09()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q09_plan_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q09_plan.db")};Mode=ReadWriteCreate;Cache=Shared";
        await SqliteDatabaseMigrator.MigrateAsync(sqliteConn, ct);

        HostProcessHandle? hostProc = null;
        try
        {
            string archivePath = await CreateAndPackD09SpiderArchiveAsync(tempRoot, ct);
            string token = "q09-plan-token";
            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: "sqlite",
                connectionString: sqliteConn,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: $"{token}=tenant-a:true:spiders:write,policies:write",
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            using HttpClient http = new()
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                Timeout = TimeSpan.FromSeconds(15),
            };
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

            using HttpResponseMessage inst = await http.PostAsJsonAsync(
                "/v1/spiders",
                new { sourcePath = archivePath, activate = true },
                ct);
            Assert.True(inst.IsSuccessStatusCode, await inst.Content.ReadAsStringAsync(ct));

            using HttpResponseMessage planResp = await http.PostAsJsonAsync(
                "/v1/plans",
                new
                {
                    planId = "plan-q09-oneshot",
                    spiderId = "catalog",
                    oneShotAtUtc = DateTimeOffset.UtcNow.AddMilliseconds(150),
                    targetOperation = "price.fast",
                    input = new { sku = "PLAN-42" },
                    sealInput = true,
                },
                ct);
            Assert.Equal(HttpStatusCode.Created, planResp.StatusCode);

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(15);
            string? runId = null;
            string runState = string.Empty;
            while (DateTimeOffset.UtcNow < deadline)
            {
                if (runId is null)
                {
                    using HttpResponseMessage pget = await http.GetAsync("/v1/plans/plan-q09-oneshot", ct);
                    Assert.Equal(HttpStatusCode.OK, pget.StatusCode);
                    using JsonDocument pdoc = JsonDocument.Parse(await pget.Content.ReadAsStringAsync(ct));
                    if (pdoc.RootElement.TryGetProperty("activeRunId", out JsonElement ar) &&
                        ar.ValueKind != JsonValueKind.Null)
                    {
                        runId = ar.ValueKind == JsonValueKind.Object && ar.TryGetProperty("value", out JsonElement v)
                            ? v.GetInt64().ToString(CultureInfo.InvariantCulture)
                            : ar.ToString();
                    }
                }
                else
                {
                    using HttpResponseMessage rget = await http.GetAsync($"/v1/runs/{runId}", ct);
                    Assert.Equal(HttpStatusCode.OK, rget.StatusCode);
                    using JsonDocument rdoc = JsonDocument.Parse(await rget.Content.ReadAsStringAsync(ct));
                    runState = rdoc.RootElement.GetProperty("state").GetString()!;
                    if (runState == "Succeeded")
                    {
                        break;
                    }
                }

                await Task.Delay(50, ct);
            }

            Assert.NotNull(runId);
            Assert.Equal("Succeeded", runState);

            using HttpResponseMessage resResp = await http.GetAsync($"/v1/runs/{runId}/results", ct);
            Assert.Equal(HttpStatusCode.OK, resResp.StatusCode);
            string resJson = await resResp.Content.ReadAsStringAsync(ct);
            Assert.Contains("PLAN-42", resJson, StringComparison.Ordinal);
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task Coordinator_AutoExpands_L3_Cold_Block_And_Worker_Executes_To_Succeeded_Q09()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q09_l3_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string archivePath = await CreateAndPackD09SpiderArchiveAsync(tempRoot, ct);
            string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q09_l3.db")};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore frontierStore = new(sqliteConn);
            await frontierStore.InitializeAsync(ct);
            await using SqlitePluginRegistryStore pluginStore = new(sqliteConn);
            await using SqliteOpenControlStore openControlStore = new(sqliteConn);

            using CollectibleAlcPluginLoader loader = new();
            AuthoritativePluginRegistry registry = new(pluginStore, loader);
            PluginVersionRecord installed = await registry.InstallAndLoadAsync(archivePath, Path.Combine(tempRoot, "packages"), ct: ct);
            await registry.ActivateVersionAsync(installed.VersionId, PluginActivationMode.GracefulDrain, ct);

            await using TestRuntimeStack runtime = new([]);
            ISpiderPackageExecutor pkgExec = loader.CreatePackageExecutor(runtime.Executor);
            WorkerIdentity worker = new(new WorkerId("q09-l3-worker"), 1);
            ExecutionEngine engine = new(
                pkgExec, runtime.Executor, runtime.Sessions, runtime.Governor, runtime.Pipeline,
                frontierStore: frontierStore, observer: runtime.Recorder, workerIdentity: worker);

            LocalSegmentStore segmentStore = new(new LocalSegmentStoreOptions { RootDirectory = Path.Combine(tempRoot, "segments") });
            SegmentStoreL3BlockTaskSource taskSource = new((manifest, _) =>
                ValueTask.FromResult<IL3ByteRangeSource>(
                    new SegmentStoreByteRangeSource(segmentStore, manifest.SegmentId, manifest.ByteLength)));

            TenantId tenant = new("tenant-l3");
            SolutionId solution = new("sol-l3");
            SpiderId spider = new("catalog");

            RunRecord run = await frontierStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, installed.VersionId, IsInputSealed: true, InitialState: RunState.Running),
                ct);

            TaskSpec[] coldTasks = Enumerable.Range(1, 3).Select(i => new TaskSpec(
                TaskKind.Operation,
                spider,
                installed.VersionId,
                "sku.fetch",
                "json",
                Encoding.UTF8.GetBytes($"{{\"sku\":\"L3-{i}\"}}"),
                null,
                null,
                $"L3-{i}",
                tenant,
                solution,
                "l3-source",
                $"tenant:{tenant.Value}")).ToArray();

            SegmentId segId = new(7001);
            using MemoryStream segMs = new();
            await L3SegmentWriter.WriteExplicitAsync(segId, 0, coldTasks, segMs, run.RunId, ct: ct);
            segMs.Position = 0;
            SegmentManifest segManifest = await L3SegmentWriter.WriteToSegmentStoreAsync(
                segmentStore, segId, coldTasks.Length, segMs, publishManifest: true, ct);

            await frontierStore.RegisterSegmentAndBlockAsync(
                new RegisterBlockRequest(
                    new BlockId(8001),
                    run.RunId,
                    PartitionId: 0,
                    segId,
                    L3TaskLayoutKind.ExplicitTask,
                    StartOrdinal: 0,
                    EndOrdinalExclusive: coldTasks.Length,
                    Priority: 10,
                    DueAtUtc: null,
                    segManifest.Checksum,
                    "local-segment",
                    LocalSegmentStore.GetSegmentObjectKey(segId),
                    L3SegmentFormat.FormatVersion,
                    segManifest.ByteLength,
                    segManifest.SealedAtUtc),
                ct);

            RunCompletionNotifier notifier = new();
            MaguireServerOptions serverOptions = new()
            {
                WorkerId = worker.WorkerId.Value,
                WorkerIncarnation = worker.Incarnation,
                WorkerConcurrency = 2,
                CoordinatorSweepInterval = TimeSpan.FromMilliseconds(20),
                IdlePollInterval = TimeSpan.FromMilliseconds(10),
            };
            TestClusterCoordinator coord = new();

            using MaguireCoordinatorHostedService coordinator = new(
                frontierStore,
                frontierStore,
                openControlStore,
                notifier,
                serverOptions,
                NullLogger<MaguireCoordinatorHostedService>.Instance,
                l3BlockStore: frontierStore,
                l3BlockTaskSource: taskSource,
                observer: runtime.Recorder,
                sessionManager: runtime.Sessions);
            using MaguireWorkerHostedService workerSvc = new(
                frontierStore,
                frontierStore,
                openControlStore,
                engine,
                registry,
                coord,
                notifier,
                serverOptions,
                NullLogger<MaguireWorkerHostedService>.Instance,
                observer: runtime.Recorder,
                sessionManager: runtime.Sessions);

            await coordinator.StartAsync(ct);
            await workerSvc.StartAsync(ct);

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(10);
            RunRecord? latest = null;
            while (DateTimeOffset.UtcNow < deadline)
            {
                latest = await frontierStore.GetRunAsync(run.RunId, ct);
                if (latest?.State == RunState.Succeeded)
                {
                    break;
                }

                await Task.Delay(30, ct);
            }

            await workerSvc.StopAsync(ct);
            await coordinator.StopAsync(ct);

            Assert.NotNull(latest);
            Assert.Equal(RunState.Succeeded, latest!.State);
            IReadOnlyList<CommittedResultRecord> results = await frontierStore.QueryResultsAsync(run.RunId, ct: ct);
            Assert.Equal(3, results.Count);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task BarrierScan_With_210_Active_Runs_Pauses_Run205_Without_Starvation_Q11()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q11_barrier_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q11.db")};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore frontierStore = new(sqliteConn);
            await frontierStore.InitializeAsync(ct);
            await using SqliteOpenControlStore openControlStore = new(sqliteConn);

            SpiderVersionId version = new("q11.pkg", "1.0.0", "sha256:q11");
            List<RunRecord> runs = new(210);
            for (int i = 0; i < 210; i++)
            {
                RunRecord r = await frontierStore.CreateRunAsync(
                    new CreateRunRequest(
                        new TenantId("t-q11"),
                        new SolutionId("sol-q11"),
                        new SpiderId("sp-q11"),
                        version,
                        IsInputSealed: false,
                        InitialState: RunState.Running),
                    ct);
                runs.Add(r);
            }

            RunId targetRunId = runs[204].RunId;
            await using TestRuntimeStack runtime = new([]);

            // Simulate Run #205 having an active leased task during RequestPauseAsync -> enters RunState.Pausing!
            TaskSpec spec = new(
                TaskKind.Operation, new SpiderId("sp-q11"), version, "op", "void",
                "{}"u8.ToArray(), null, null, "bk", new TenantId("t-q11"), new SolutionId("sol-q11"), "src", "scope");
            IReadOnlyList<TaskSubmissionReceipt> recs = await frontierStore.SubmitAsync(
                targetRunId,
                [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(targetRunId, spec))],
                ct);
            LeasedTask leased = Assert.Single(await frontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("q11-w"), 1), 1, RunId: targetRunId),
                TimeSpan.FromSeconds(30),
                ct));

            PauseBarrierResult pauseStart = await frontierStore.RequestPauseAsync(targetRunId, PauseMode.Drain, ct: ct);
            Assert.Equal(RunState.Pausing, pauseStart.State);
            Assert.False(pauseStart.IsBarrierCompleted);

            // Commit the active task so active_leases == 0 -> Run #205 is now drain-ready while 204 earlier Running runs sit ahead of it!
            await frontierStore.CommitBatchAsync(
                [new CommitBatchItem(leased.TaskId, leased.AttemptEpoch, runs[204].Generation, new AttemptOutcome(AttemptOutcomeKind.Succeeded, TaskEffects.Empty))],
                ct);

            using MaguireCoordinatorHostedService coordinator = new(
                frontierStore,
                frontierStore,
                openControlStore,
                new RunCompletionNotifier(),
                new MaguireServerOptions { CoordinatorSweepInterval = TimeSpan.FromMilliseconds(20) },
                NullLogger<MaguireCoordinatorHostedService>.Instance);

            await coordinator.StartAsync(ct);

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(5);
            RunRecord? pausedRun = null;
            while (DateTimeOffset.UtcNow < deadline)
            {
                pausedRun = await frontierStore.GetRunAsync(targetRunId, ct);
                if (pausedRun?.State == RunState.Paused)
                {
                    break;
                }

                await Task.Delay(25, ct);
            }

            await coordinator.StopAsync(ct);

            Assert.NotNull(pausedRun);
            Assert.Equal(RunState.Paused, pausedRun!.State);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task ExecutionObserver_Records_PostCommit_LeaseLost_And_Run_Stage_Completion_Q10()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q10_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string sqliteConn = $"Data Source={Path.Combine(tempRoot, "q10.db")};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore frontierStore = new(sqliteConn);
            await frontierStore.InitializeAsync(ct);

            await using TestRuntimeStack runtime = new([]);
            SpiderVersionId version = new("q10.pkg", "1.0.0", "sha256:q10");
            WorkerIdentity worker = new(new WorkerId("q10-w"), 1);

            DelegateOpExec pkgExec = new();
            ExecutionEngine engine = new(
                pkgExec, runtime.Executor, runtime.Sessions, runtime.Governor, runtime.Pipeline,
                frontierStore: frontierStore, observer: runtime.Recorder, workerIdentity: worker);

            RunRecord run = await frontierStore.CreateRunAsync(
                new CreateRunRequest(new TenantId("t-q10"), new SolutionId("sol-q10"), new SpiderId("sp-q10"), version, IsInputSealed: false, InitialState: RunState.Running),
                ct);

            TaskSpec spec = new(
                TaskKind.Operation, new SpiderId("sp-q10"), version, "op", "void",
                "{}"u8.ToArray(), null, null, "bk-q10", new TenantId("t-q10"), new SolutionId("sol-q10"), "src", "scope");
            await frontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))], ct);
            await frontierStore.SealInputAsync(run.RunId, ct);

            LeasedTask leased = Assert.Single(await frontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker, 1), TimeSpan.FromSeconds(30), ct));

            bool observedDuringCommit = false;
            AttemptOutcome outcome = await engine.ExecuteWithCommitAsync(
                run.RunId,
                leased,
                run.Generation,
                (item, _) =>
                {
                    // OnCompleted MUST NOT have fired before commit completes!
                    observedDuringCommit = runtime.Recorder.Completed.Any(c => c.Stage == ExecutionStage.TaskAttempt);
                    return ValueTask.FromResult(new CommitItemResult(item.TaskId, item.AttemptEpoch, Committed: false, "Epoch fenced"));
                },
                ct);

            Assert.False(observedDuringCommit);
            Assert.Equal(AttemptOutcomeKind.LeaseLost, outcome.Kind);
            ExecutionOutcome attemptObs = Assert.Single(runtime.Recorder.Completed, c => c.Stage == ExecutionStage.TaskAttempt);
            Assert.Equal(ExecutionOutcomeKind.LeaseLost, attemptObs.Outcome);

            // Now verify Coordinator finalizes sealed Run and emits ExecutionStage.Run OnCompleted once!
            await using SqliteOpenControlStore openControlStore = new(sqliteConn);
            RunRecord finalizableRun = await frontierStore.CreateRunAsync(
                new CreateRunRequest(new TenantId("t-q10"), new SolutionId("sol-q10"), new SpiderId("sp-q10"), version, IsInputSealed: true, InitialState: RunState.Running),
                ct);
            using MaguireCoordinatorHostedService coordinator = new(
                frontierStore,
                frontierStore,
                openControlStore,
                new RunCompletionNotifier(),
                new MaguireServerOptions { CoordinatorSweepInterval = TimeSpan.FromMilliseconds(20) },
                NullLogger<MaguireCoordinatorHostedService>.Instance,
                observer: runtime.Recorder,
                sessionManager: runtime.Sessions);

            await coordinator.StartAsync(ct);
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(5);
            while (DateTimeOffset.UtcNow < deadline &&
                   !runtime.Recorder.Completed.Any(c => c.Stage == ExecutionStage.Run && c.RunId == finalizableRun.RunId))
            {
                await Task.Delay(25, ct);
            }

            await coordinator.StopAsync(ct);

            ExecutionOutcome runObs = Assert.Single(runtime.Recorder.Completed, c => c.Stage == ExecutionStage.Run && c.RunId == finalizableRun.RunId);
            Assert.Equal(ExecutionOutcomeKind.Succeeded, runObs.Outcome);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task ExternalApi_IdempotentReplay_After_Drain_And_Admission_Guards_Work_EndToEnd_Q02_Q07_Q08()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_q02_q08_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string packagesRoot = Path.Combine(tempRoot, "packages");
        Directory.CreateDirectory(packagesRoot);

        string pluginWorkDir = Path.Combine(tempRoot, "plugin_src");
        string distDir = Path.Combine(tempRoot, "dist");
        Directory.CreateDirectory(pluginWorkDir);
        Directory.CreateDirectory(distDir);

        string source = """
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;

            namespace Q08AdmissionPlugin;

            public sealed record ProbeInput(string Key);
            public sealed record ProbeOutput(string Key, bool Ok);

            [Spider("catalog")]
            public sealed class CatalogSpider : Spider
            {
                [SpiderOperation("price.fast", IsOpenApi = true)]
                public ValueTask<ProbeOutput> PriceFastAsync(ProbeInput input, SpiderContext context, CancellationToken ct) =>
                    ValueTask.FromResult(new ProbeOutput(input.Key, true));

                [SpiderOperation("internal.secret", IsOpenApi = false)]
                public ValueTask<ProbeOutput> InternalSecretAsync(ProbeInput input, SpiderContext context, CancellationToken ct) =>
                    ValueTask.FromResult(new ProbeOutput(input.Key, false));
            }
            """;

        DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
            pluginWorkDir,
            assemblyName: "Q08AdmissionPlugin",
            packageId: "q08.catalog",
            version: "1.0.0",
            spiderId: "catalog",
            operationId: "price.fast",
            sourceCode: source);

        SpiderPackageManifest manifest = new()
        {
            ManifestVersion = 1,
            PackageId = "q08.catalog",
            Version = "1.0.0",
            SdkVersion = "1.0.0",
            Runtime = "managed",
            EntryAssembly = "Q08AdmissionPlugin.dll",
            EntryType = "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_Q08AdmissionPlugin",
            Spiders = [new SpiderManifestEntry("catalog", ["price.fast", "internal.secret"])],
            Capabilities = ["http"],
        };
        await File.WriteAllTextAsync(Path.Combine(pluginWorkDir, "spider.json"), manifest.ToJson(), ct);
        string archivePath = Path.Combine(distDir, "q08.catalog-1.0.0.spider");
        SpiderPackagePacker.PackDirectory(pluginWorkDir, archivePath);

        string dbPath = Path.Combine(tempRoot, "open_api_q08.db");
        string sqliteConn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
        string tokenA = "q08-token-tenant-a";
        string tokenB = "q08-token-tenant-b";
        string apiKeysEncoded = $"{tokenA}=tenant-a:true:spiders:write,policies:write;{tokenB}=tenant-b:false:";

        HostProcessHandle? hostProc = null;
        try
        {
            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: "sqlite",
                connectionString: sqliteConn,
                packagesRoot: packagesRoot,
                apiKeysEncoded: apiKeysEncoded,
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: false);

            using HttpClient httpA = new()
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                Timeout = TimeSpan.FromSeconds(15),
            };
            httpA.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", tokenA);

            using HttpClient httpB = new()
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                Timeout = TimeSpan.FromSeconds(15),
            };
            httpB.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", tokenB);

            using HttpResponseMessage installResp = await httpA.PostAsJsonAsync(
                "/v1/spiders",
                new { sourcePath = archivePath, activate = true },
                ct);
            Assert.True(installResp.IsSuccessStatusCode, await installResp.Content.ReadAsStringAsync(ct));

            // 1. Create idempotent invoke + run while plugin is Active.
            using HttpRequestMessage invReq1 = new(HttpMethod.Post, "/v1/spiders/catalog/operations/price.fast/invoke")
            {
                Content = JsonContent.Create(new { input = new { key = "k-1" }, businessKey = "bk-1", waitTimeoutMs = 5000 }),
            };
            invReq1.Headers.Add("Idempotency-Key", "idem-invoke-q02");
            using HttpResponseMessage invResp1 = await httpA.SendAsync(invReq1, ct);
            Assert.Equal(HttpStatusCode.OK, invResp1.StatusCode);
            using JsonDocument invDoc1 = JsonDocument.Parse(await invResp1.Content.ReadAsStringAsync(ct));
            string originalInvocationId = invDoc1.RootElement.GetProperty("invocationId").GetString()!;

            using HttpRequestMessage runReq1 = new(HttpMethod.Post, "/v1/runs")
            {
                Content = JsonContent.Create(new { spiderId = "catalog", targetOperation = "price.fast", sealInput = false }),
            };
            runReq1.Headers.Add("Idempotency-Key", "idem-run-q02");
            using HttpResponseMessage runResp1 = await httpA.SendAsync(runReq1, ct);
            Assert.Equal(HttpStatusCode.Created, runResp1.StatusCode);
            using JsonDocument runDoc1 = JsonDocument.Parse(await runResp1.Content.ReadAsStringAsync(ct));
            string originalRunId = runDoc1.RootElement.GetProperty("runId").GetString()!;

            // 2. IsOpenApi == false rejected with 403 on POST /v1/runs, POST /v1/plans, and POST /v1/runs/{id}/tasks.
            using HttpResponseMessage internalRunResp = await httpA.PostAsJsonAsync(
                "/v1/runs",
                new
                {
                    spiderId = "catalog",
                    sealInput = true,
                    tasks = new[]
                    {
                        new { kind = "Operation", targetName = "internal.secret", input = new { key = "x" } },
                    },
                },
                ct);
            Assert.Equal(HttpStatusCode.Forbidden, internalRunResp.StatusCode);

            using HttpResponseMessage internalPlanResp = await httpA.PostAsJsonAsync(
                "/v1/plans",
                new { planId = "plan-internal-op", spiderId = "catalog", oneShotAtUtc = DateTimeOffset.UtcNow.AddMinutes(5), targetOperation = "internal.secret" },
                ct);
            Assert.Equal(HttpStatusCode.Forbidden, internalPlanResp.StatusCode);

            using HttpResponseMessage internalTaskResp = await httpA.PostAsJsonAsync(
                $"/v1/runs/{originalRunId}/tasks",
                new { seal = false, tasks = new[] { new { kind = "Operation", targetName = "internal.secret", input = new { key = "x" } } } },
                ct);
            Assert.Equal(HttpStatusCode.Forbidden, internalTaskResp.StatusCode);

            // 3. Plan tenant ownership protection: tenant-a owns plan-shared-q08; tenant-b gets 403 Forbidden.
            using HttpResponseMessage planAResp = await httpA.PostAsJsonAsync(
                "/v1/plans",
                new { planId = "plan-shared-q08", spiderId = "catalog", oneShotAtUtc = DateTimeOffset.UtcNow.AddMinutes(10), targetOperation = "price.fast" },
                ct);
            Assert.Equal(HttpStatusCode.Created, planAResp.StatusCode);

            using HttpResponseMessage planBResp = await httpB.PostAsJsonAsync(
                "/v1/plans",
                new { planId = "plan-shared-q08", spiderId = "catalog", oneShotAtUtc = DateTimeOffset.UtcNow.AddMinutes(10), targetOperation = "price.fast" },
                ct);
            Assert.Equal(HttpStatusCode.Forbidden, planBResp.StatusCode);

            // 4. Create sealed run and verify POST /v1/runs/{id}/tasks is rejected with 409 Conflict immediately.
            using HttpResponseMessage sealedRunResp = await httpA.PostAsJsonAsync(
                "/v1/runs",
                new { spiderId = "catalog", targetOperation = "price.fast", sealInput = true },
                ct);
            Assert.Equal(HttpStatusCode.Created, sealedRunResp.StatusCode);
            using JsonDocument sealedRunDoc = JsonDocument.Parse(await sealedRunResp.Content.ReadAsStringAsync(ct));
            string sealedRunId = sealedRunDoc.RootElement.GetProperty("runId").GetString()!;

            using HttpResponseMessage appendToSealedResp = await httpA.PostAsJsonAsync(
                $"/v1/runs/{sealedRunId}/tasks",
                new { seal = false, tasks = new[] { new { kind = "Operation", targetName = "price.fast", input = new { key = "late" } } } },
                ct);
            Assert.Equal(HttpStatusCode.Conflict, appendToSealedResp.StatusCode);

            // 5. Transition plugin 1.0.0 to Draining.
            using HttpResponseMessage drainResp = await httpA.PostAsJsonAsync(
                "/v1/spiders/q08.catalog/versions/1.0.0/drain",
                new { reason = "q02-q07-test" },
                ct);
            Assert.Equal(HttpStatusCode.OK, drainResp.StatusCode);

            // 6. Idempotent replays with same keys SUCCEED (200) and preserve original receipts, while NEW keys get 409!
            using HttpRequestMessage invReplayReq = new(HttpMethod.Post, "/v1/spiders/catalog/operations/price.fast/invoke")
            {
                Content = JsonContent.Create(new { input = new { key = "k-1" }, businessKey = "bk-1", waitTimeoutMs = 5000 }),
            };
            invReplayReq.Headers.Add("Idempotency-Key", "idem-invoke-q02");
            using HttpResponseMessage invReplayResp = await httpA.SendAsync(invReplayReq, ct);
            Assert.Equal(HttpStatusCode.OK, invReplayResp.StatusCode);
            using JsonDocument invReplayDoc = JsonDocument.Parse(await invReplayResp.Content.ReadAsStringAsync(ct));
            Assert.Equal(originalInvocationId, invReplayDoc.RootElement.GetProperty("invocationId").GetString());

            using HttpRequestMessage invNewReq = new(HttpMethod.Post, "/v1/spiders/catalog/operations/price.fast/invoke")
            {
                Content = JsonContent.Create(new { input = new { key = "k-1" }, businessKey = "bk-1", waitTimeoutMs = 5000 }),
            };
            invNewReq.Headers.Add("Idempotency-Key", "idem-invoke-after-drain");
            using HttpResponseMessage invNewResp = await httpA.SendAsync(invNewReq, ct);
            Assert.Equal(HttpStatusCode.Conflict, invNewResp.StatusCode);

            using HttpRequestMessage runReplayReq = new(HttpMethod.Post, "/v1/runs")
            {
                Content = JsonContent.Create(new { spiderId = "catalog", targetOperation = "price.fast", sealInput = false }),
            };
            runReplayReq.Headers.Add("Idempotency-Key", "idem-run-q02");
            using HttpResponseMessage runReplayResp = await httpA.SendAsync(runReplayReq, ct);
            Assert.Equal(HttpStatusCode.OK, runReplayResp.StatusCode);
            using JsonDocument runReplayDoc = JsonDocument.Parse(await runReplayResp.Content.ReadAsStringAsync(ct));
            Assert.Equal(originalRunId, runReplayDoc.RootElement.GetProperty("runId").GetString());

            using HttpRequestMessage runNewReq = new(HttpMethod.Post, "/v1/runs")
            {
                Content = JsonContent.Create(new { spiderId = "catalog", targetOperation = "price.fast", sealInput = false }),
            };
            runNewReq.Headers.Add("Idempotency-Key", "idem-run-after-drain");
            using HttpResponseMessage runNewResp = await httpA.SendAsync(runNewReq, ct);
            Assert.Equal(HttpStatusCode.Conflict, runNewResp.StatusCode);

            // 7. POST /v1/plans and POST /v1/runs/{unsealedRunId}/tasks also fail with 409 once version is Draining!
            using HttpResponseMessage planAfterDrainResp = await httpA.PostAsJsonAsync(
                "/v1/plans",
                new { planId = "plan-after-drain", spiderId = "catalog", spiderVersion = "1.0.0", oneShotAtUtc = DateTimeOffset.UtcNow.AddMinutes(5), targetOperation = "price.fast" },
                ct);
            Assert.Equal(HttpStatusCode.Conflict, planAfterDrainResp.StatusCode);

            using HttpResponseMessage tasksAfterDrainResp = await httpA.PostAsJsonAsync(
                $"/v1/runs/{originalRunId}/tasks",
                new { seal = false, tasks = new[] { new { kind = "Operation", targetName = "price.fast", input = new { key = "k2" } } } },
                ct);
            Assert.Equal(HttpStatusCode.Conflict, tasksAfterDrainResp.StatusCode);
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TriggerStore_Skips_Materialization_When_Plugin_Drained_And_Protects_Plan_Tenant_Q07_Q08(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_trig_q08_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string? pgDbName = null;

        try
        {
            IPluginRegistryStore pluginStore;
            ITriggerStore triggerStore;
            IAsyncDisposable? frontierDisposable;

            if (usePostgres)
            {
                pgDbName = $"maguire_trig_{Guid.NewGuid():N}"[..27];
                string pgConn = await CreateEphemeralPgDatabaseAsync(pgDbName);
                PostgresFrontierStore pgFrontier = new(pgConn);
                await pgFrontier.InitializeAsync(ct);
                PostgresPluginRegistryStore pgPlugin = new(pgConn);
                await pgPlugin.InitializeAsync(ct);
                PostgresTriggerStore pgTrigger = new(pgConn);
                await pgTrigger.InitializeAsync(ct);

                pluginStore = pgPlugin;
                triggerStore = pgTrigger;
                frontierDisposable = pgFrontier;
            }
            else
            {
                string sqConn = $"Data Source={Path.Combine(tempRoot, "trig.db")};Mode=ReadWriteCreate;Cache=Shared";
                SqliteFrontierStore sqFrontier = new(sqConn);
                await sqFrontier.InitializeAsync(ct);
                SqlitePluginRegistryStore sqPlugin = new(sqConn);
                await sqPlugin.InitializeAsync(ct);
                SqliteTriggerStore sqTrigger = new(sqConn);
                await sqTrigger.InitializeAsync(ct);

                pluginStore = sqPlugin;
                triggerStore = sqTrigger;
                frontierDisposable = sqFrontier;
            }

            await using (frontierDisposable)
            {
                SpiderVersionId v1 = new("trig.q08", "1.0.0", "sha256:trig-q08");
                await pluginStore.RegisterVersionAsync(
                    new PluginVersionRegistration(
                        v1,
                        "1.0.0",
                        "Trig.dll",
                        "Trig.Entry",
                        "{}",
                        tempRoot,
                        [new SpiderId("trig-spider")]),
                    ct);
                await pluginStore.TransitionStateAsync(v1, PluginLifecycleState.Loaded, "loaded", ct: ct);
                await pluginStore.ActivateVersionAsync(v1, ct: ct);

                DateTimeOffset now = DateTimeOffset.UtcNow;
                TriggerPlanSpec planA = new(
                    "plan-q08-guard",
                    new TenantId("tenant-a"),
                    new SpiderId("trig-spider"),
                    CronExpression: null,
                    Interval: null,
                    TimeZoneId: "UTC",
                    Enabled: true,
                    SolutionId: new SolutionId("default"),
                    SpiderVersion: v1,
                    OneShotAtUtc: now.AddSeconds(-1),
                    MisfirePolicy: MisfirePolicy.FireOnceCoalesced,
                    OverlapPolicy: OverlapPolicy.Allow,
                    TargetOperation: "price.fast",
                    InputUtf8Json: "{}"u8.ToArray(),
                    SealInput: true);
                await triggerStore.UpsertPlanAsync(planA, now.AddSeconds(-1), ct);

                // Cross-tenant overwrite with same PlanId must throw UnauthorizedAccessException.
                TriggerPlanSpec planB = planA with { TenantId = new TenantId("tenant-b") };
                await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                    triggerStore.UpsertPlanAsync(planB, now.AddSeconds(-1), ct).AsTask());

                // Drain plugin BEFORE scheduled trigger fires.
                await pluginStore.TransitionStateAsync(v1, PluginLifecycleState.Draining, "drain-before-fire", ct: ct);

                TriggeredOccurrenceRecord? fireResult = await triggerStore.TryFireOccurrenceAsync(
                    new TriggerFireRequest(
                        planA.PlanId,
                        planA.ScheduleRevision,
                        now.AddSeconds(-1),
                        NextFireAtUtc: null,
                        FiredAtUtc: now,
                        RunRequest: new CreateRunRequest(
                            planA.TenantId,
                            planA.SolutionId!.Value,
                            planA.SpiderId,
                            v1,
                            IsInputSealed: true,
                            InitialState: RunState.Running),
                        OverlapPolicy: OverlapPolicy.Allow,
                        MarkPlanCompleted: true),
                    ct);

                Assert.NotNull(fireResult);
                Assert.Equal("SkippedPluginNotActive", fireResult.Status);
                Assert.Null(fireResult.CreatedRunId);
            }
        }
        finally
        {
            if (pgDbName is not null)
            {
                Npgsql.NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    private sealed class DelegateOpExec : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<RequestSpec> SeedAsync(SpiderSeedExecutionRequest request, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }

        public ValueTask<SpiderExecutionResult> ExecuteOperationAsync(SpiderExecutionRequest request, CancellationToken ct = default) =>
            ValueTask.FromResult(new SpiderExecutionResult(TaskEffects.Empty, "{}"u8.ToArray()));

        public ValueTask<TaskEffects> ExecuteHandlerAsync(SpiderExecutionRequest request, TransportResponse response, CancellationToken ct = default) =>
            ValueTask.FromResult(TaskEffects.Empty);
    }

    private sealed class TestClusterCoordinator : IClusterCoordinator
    {
        public ValueTask<WorkerState> RegisterWorkerAsync(WorkerIdentity worker, IReadOnlyList<SpiderVersionId> pluginVersions, CancellationToken ct = default, string? zone = null) =>
            ValueTask.FromResult(WorkerState.Active);

        public ValueTask<bool> HeartbeatAsync(WorkerIdentity worker, long telemetrySequence, CancellationToken ct = default) =>
            ValueTask.FromResult(true);

        public ValueTask<PartitionOwnership?> AcquirePartitionAsync(PartitionId partitionId, WorkerIdentity candidateOwner, TimeSpan leaseDuration, CancellationToken ct = default) =>
            ValueTask.FromResult<PartitionOwnership?>(
                new PartitionOwnership(partitionId, candidateOwner.WorkerId, new OwnerEpoch(1), DateTimeOffset.UtcNow + leaseDuration, RebalancePhase.Active));

        public ValueTask<PartitionOwnership?> RenewPartitionAsync(PartitionId partitionId, WorkerIdentity currentOwner, OwnerEpoch expectedEpoch, TimeSpan leaseExtension, CancellationToken ct = default) =>
            ValueTask.FromResult<PartitionOwnership?>(
                new PartitionOwnership(partitionId, currentOwner.WorkerId, expectedEpoch, DateTimeOffset.UtcNow + leaseExtension, RebalancePhase.Active));

        public ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<PartitionOwnership>>(Array.Empty<PartitionOwnership>());
    }

    private static async Task<string> CreateAndPackD09SpiderArchiveAsync(string tempRoot, CancellationToken ct)
    {
        string pluginWorkDir = Path.Combine(tempRoot, "plugin_src_" + Guid.NewGuid().ToString("N"));
        string distDir = Path.Combine(tempRoot, "dist_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(pluginWorkDir);
        Directory.CreateDirectory(distDir);

        string source = """
            using System;
            using System.Threading;
            using System.Threading.Tasks;
            using Maguire.Sdk;

            namespace Q07CatalogPlugin;

            public sealed record PriceInput(string Sku);
            public sealed record PriceOutput(string Sku, decimal Price, string Source);
            public sealed record SlowInput(string Label, int DelayMs);
            public sealed record SlowOutput(string Label, bool Completed);

            [Spider("catalog")]
            public sealed class CatalogSpider : Spider
            {
                [SpiderOperation("price.fast", IsOpenApi = true)]
                public ValueTask<PriceOutput> PriceFastAsync(PriceInput input, SpiderContext context, CancellationToken ct) =>
                    ValueTask.FromResult(new PriceOutput(input.Sku, 101.25m, "fast"));

                [SpiderOperation("price.slow", IsOpenApi = true)]
                public async ValueTask<SlowOutput> PriceSlowAsync(SlowInput input, SpiderContext context, CancellationToken ct)
                {
                    await Task.Delay(Math.Max(10, input.DelayMs), ct).ConfigureAwait(false);
                    return new SlowOutput(input.Label, true);
                }

                [SpiderOperation("sku.fetch", IsOpenApi = true)]
                public async ValueTask<PriceOutput> FetchSkuAsync(PriceInput input, SpiderContext context, CancellationToken ct)
                {
                    PriceOutput output = new(input.Sku, 42.0m, "batch");
                    await context.EmitResultAsync(output, businessKey: input.Sku, cancellationToken: ct).ConfigureAwait(false);
                    return output;
                }
            }
            """;

        DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
            pluginWorkDir,
            assemblyName: "Q07CatalogPlugin",
            packageId: "q07.catalog",
            version: "1.0.0",
            spiderId: "catalog",
            operationId: "price.fast",
            sourceCode: source);

        SpiderPackageManifest fullManifest = new()
        {
            ManifestVersion = 1,
            PackageId = "q07.catalog",
            Version = "1.0.0",
            SdkVersion = "1.0.0",
            Runtime = "managed",
            EntryAssembly = "Q07CatalogPlugin.dll",
            EntryType = "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_Q07CatalogPlugin",
            Spiders = [new SpiderManifestEntry("catalog", ["price.fast", "price.slow", "sku.fetch"])],
            Capabilities = ["http"],
        };
        await File.WriteAllTextAsync(Path.Combine(pluginWorkDir, "spider.json"), fullManifest.ToJson(), ct);

        string archivePath = Path.Combine(distDir, "q07.catalog-1.0.0.spider");
        SpiderPackagePacker.PackDirectory(pluginWorkDir, archivePath);
        return archivePath;
    }

    private static async Task<HostProcessHandle> StartMaguireHostProcessAsync(
        string role,
        string storage,
        string connectionString,
        string packagesRoot,
        string apiKeysEncoded,
        string? allowLoopbackAuthority,
        bool allowLoopbackWebhooks,
        string workerId = "host-worker-1",
        string? secretMasterKeyBase64 = null)
    {
        string hostDll = FindMaguireHostDll();
        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("exec");
        psi.ArgumentList.Add(hostDll);
        psi.ArgumentList.Add("serve");
        psi.ArgumentList.Add("--role");
        psi.ArgumentList.Add(role);
        psi.ArgumentList.Add("--storage");
        psi.ArgumentList.Add(storage);
        psi.ArgumentList.Add("--connection");
        psi.ArgumentList.Add(connectionString);
        psi.ArgumentList.Add("--packages-root");
        psi.ArgumentList.Add(packagesRoot);
        psi.ArgumentList.Add("--port");
        psi.ArgumentList.Add("0");
        psi.ArgumentList.Add("--grpc-port");
        psi.ArgumentList.Add("0");
        psi.ArgumentList.Add("--api-keys");
        psi.ArgumentList.Add(apiKeysEncoded);
        psi.ArgumentList.Add("--worker-id");
        psi.ArgumentList.Add(workerId);
        psi.ArgumentList.Add("--print-ready-json");
        string? effectiveMasterKey = !string.IsNullOrWhiteSpace(secretMasterKeyBase64)
            ? secretMasterKeyBase64
            : string.Equals(storage, "postgres", StringComparison.OrdinalIgnoreCase)
                ? Convert.ToBase64String(System.Security.Cryptography.SHA256.HashData(Encoding.UTF8.GetBytes("d09-test-persistent-master-key")))
                : null;
        if (!string.IsNullOrWhiteSpace(effectiveMasterKey))
        {
            psi.ArgumentList.Add("--secret-master-key");
            psi.ArgumentList.Add(effectiveMasterKey);
        }
        if (!string.IsNullOrWhiteSpace(allowLoopbackAuthority))
        {
            psi.ArgumentList.Add("--allow-loopback");
            psi.ArgumentList.Add(allowLoopbackAuthority);
        }

        if (allowLoopbackWebhooks)
        {
            psi.ArgumentList.Add("--allow-loopback-webhooks");
        }

        Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start Maguire.Host process.");
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync();

        using CancellationTokenSource cts = new(TimeSpan.FromSeconds(20));
        string? readyLine = await proc.StandardOutput.ReadLineAsync(cts.Token);
        if (string.IsNullOrWhiteSpace(readyLine))
        {
            string err = await stderrTask;
            throw new InvalidOperationException($"Maguire.Host exited before emitting ready JSON. Stderr: {err}");
        }

        using JsonDocument doc = JsonDocument.Parse(readyLine);
        string httpUrl = doc.RootElement.GetProperty("httpUrl").GetString()!;
        string? grpcUrl = doc.RootElement.TryGetProperty("grpcUrl", out JsonElement g) ? g.GetString() : null;
        return new HostProcessHandle(proc, httpUrl, grpcUrl, stderrTask);
    }

    private static async Task<CliRunResult> RunHostCliAsync(string hostDll, IReadOnlyList<string> args)
    {
        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        psi.ArgumentList.Add("exec");
        psi.ArgumentList.Add(hostDll);
        foreach (string a in args)
        {
            psi.ArgumentList.Add(a);
        }

        using Process proc = Process.Start(psi)!;
        Task<string> outTask = proc.StandardOutput.ReadToEndAsync();
        Task<string> errTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(30));
        return new CliRunResult(proc.ExitCode, await outTask, await errTask);
    }

    private static string FindMaguireHostDll()
    {
        string repoRoot = DynamicPluginBuildHelper.FindRepoRoot();
        string releaseDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Release", "net11.0", "Maguire.Host.dll");
        if (File.Exists(releaseDll))
        {
            return releaseDll;
        }

        string debugDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Debug", "net11.0", "Maguire.Host.dll");
        if (File.Exists(debugDll))
        {
            return debugDll;
        }

        throw new FileNotFoundException($"Could not find compiled Maguire.Host.dll at '{releaseDll}' or '{debugDll}'.");
    }

    private static async Task<string> CreateEphemeralPgDatabaseAsync(string dbName)
    {
        string adminConn = await GetPgConnectionBaseAsync().ConfigureAwait(false);
        await using NpgsqlConnection conn = new(adminConn);
        await conn.OpenAsync();
        await using NpgsqlCommand cmd = new($"CREATE DATABASE \"{dbName}\";", conn);
        await cmd.ExecuteNonQueryAsync();

        NpgsqlConnectionStringBuilder csb = new(adminConn) { Database = dbName };
        await PostgresDatabaseMigrator.MigrateAsync(csb.ConnectionString);
        return csb.ConnectionString;
    }

    private static async Task DropEphemeralPgDatabaseAsync(string dbName)
    {
        try
        {
            NpgsqlConnection.ClearAllPools();
            await using NpgsqlConnection conn = new(await GetPgConnectionBaseAsync().ConfigureAwait(false));
            await conn.OpenAsync();
            await using NpgsqlCommand cmd = new($"DROP DATABASE IF EXISTS \"{dbName}\" WITH (FORCE);", conn);
            await cmd.ExecuteNonQueryAsync();
        }
        catch
        {
        }
    }

    private static void TryDeleteDirectory(string path)
    {
        if (Directory.Exists(path))
        {
            try
            {
                Directory.Delete(path, recursive: true);
            }
            catch
            {
            }
        }
    }

    private sealed record CliRunResult(int ExitCode, string Stdout, string Stderr);

    private sealed class HostProcessHandle(Process process, string httpUrl, string? grpcUrl, Task<string> stderrTask) : IAsyncDisposable
    {
        public string HttpUrl { get; } = httpUrl;
        public string? GrpcUrl { get; } = grpcUrl;

        public async Task<string> TryReadStderrSoFarAsync()
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                }

                return await stderrTask;
            }
            catch
            {
                return string.Empty;
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    await process.WaitForExitAsync().WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
            catch
            {
            }
            finally
            {
                process.Dispose();
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ScheduledPlan_NonRetryable_Operation_Persists_MaxAttempts_1_And_Never_Retries_L2B_Scheduled(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_l2b_sched_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string? pgDbName = null;
        HostProcessHandle? hostProc = null;

        try
        {
            string storage;
            string connStr;
            if (usePostgres)
            {
                pgDbName = $"maguire_l2b_sch_{Guid.NewGuid():N}"[..27];
                storage = "postgres";
                connStr = await CreateEphemeralPgDatabaseAsync(pgDbName);
            }
            else
            {
                storage = "sqlite";
                connStr = $"Data Source={Path.Combine(tempRoot, "l2b_sched.db")};Mode=ReadWriteCreate;Cache=Shared";
                await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);
            }

            string spiderSrc = """
                using System.Net.Http;
                using Maguire.Sdk;

                namespace L2bSchedPlugin;

                public sealed record SchedFailIn(string Key);

                [Spider("sched-nonretry")]
                public sealed class SchedNonRetrySpider : Spider
                {
                    [SpiderOperation("op.nonretry", IsOpenApi = true, IsRetryable = false)]
                    public ValueTask RunAsync(SchedFailIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        throw new HttpRequestException($"Simulated transient failure for {input.Key}");
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "L2bSchedPkg",
                "l2b.sched.pkg",
                "1.0.0",
                "sched-nonretry",
                "op.nonretry",
                spiderSrc);
            string archivePath = Path.Combine(tempRoot, "l2b.sched.1.0.0.mspider");
            SpiderPackagePacker.PackDirectory(pkgDir, archivePath);

            const string token = "l2b-sched-token";
            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: storage,
                connectionString: connStr,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: $"{token}=tenant-a:true:spiders:write,runs:write,policies:write",
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            using HttpClient http = new() { BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute), Timeout = TimeSpan.FromSeconds(15) };
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

            using HttpResponseMessage instResp = await http.PostAsJsonAsync("/v1/spiders", new { sourcePath = archivePath, activate = true }, ct);
            Assert.True(instResp.IsSuccessStatusCode, await instResp.Content.ReadAsStringAsync(ct));

            using HttpResponseMessage planResp = await http.PostAsJsonAsync(
                "/v1/plans",
                new
                {
                    planId = "plan-l2b-nonretry",
                    spiderId = "sched-nonretry",
                    oneShotAtUtc = DateTimeOffset.UtcNow.AddMilliseconds(100),
                    targetOperation = "op.nonretry",
                    input = new { key = "nr-1" },
                    sealInput = true,
                },
                ct);
            Assert.Equal(HttpStatusCode.Created, planResp.StatusCode);

            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(15);
            string? runId = null;
            string runState = string.Empty;
            while (DateTimeOffset.UtcNow < deadline)
            {
                if (runId is null)
                {
                    using HttpResponseMessage pget = await http.GetAsync("/v1/plans/plan-l2b-nonretry", ct);
                    using JsonDocument pdoc = JsonDocument.Parse(await pget.Content.ReadAsStringAsync(ct));
                    if (pdoc.RootElement.TryGetProperty("activeRunId", out JsonElement ar) && ar.ValueKind != JsonValueKind.Null)
                    {
                        runId = ar.ValueKind == JsonValueKind.Object && ar.TryGetProperty("value", out JsonElement v)
                            ? v.GetInt64().ToString(CultureInfo.InvariantCulture)
                            : ar.ToString();
                    }
                }
                else
                {
                    using HttpResponseMessage rget = await http.GetAsync($"/v1/runs/{runId}", ct);
                    using JsonDocument rdoc = JsonDocument.Parse(await rget.Content.ReadAsStringAsync(ct));
                    runState = rdoc.RootElement.GetProperty("state").GetString()!;
                    if (runState == "CompletedWithErrors")
                    {
                        break;
                    }
                }

                await Task.Delay(50, ct);
            }

            Assert.NotNull(runId);
            Assert.Equal("CompletedWithErrors", runState);

            long runIdNum = long.Parse(runId, CultureInfo.InvariantCulture);
            if (usePostgres)
            {
                await using NpgsqlConnection pg = new(connStr);
                await pg.OpenAsync(ct);
                await using NpgsqlCommand cmd = new("SELECT max_attempts, attempt_count, state FROM runtime.task WHERE run_id = @r;", pg);
                cmd.Parameters.AddWithValue("@r", runIdNum);
                await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal(1, reader.GetInt32(0));
                Assert.Equal(1, reader.GetInt32(1));
                Assert.Equal((int)TaskState.Dead, reader.GetInt32(2));
            }
            else
            {
                await using Microsoft.Data.Sqlite.SqliteConnection sq = new(connStr);
                await sq.OpenAsync(ct);
                await using Microsoft.Data.Sqlite.SqliteCommand cmd = sq.CreateCommand();
                cmd.CommandText = "SELECT max_attempts, attempt_count, state FROM runtime_task WHERE run_id = @r;";
                cmd.Parameters.AddWithValue("@r", runIdNum);
                await using Microsoft.Data.Sqlite.SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal(1, reader.GetInt32(0));
                Assert.Equal(1, reader.GetInt32(1));
                Assert.Equal((int)TaskState.Dead, reader.GetInt32(2));
            }
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task TenantSecretVault_PutSecret_And_SpiderContext_ResolveSecretAsync_EncryptsAtRest_And_EnforcesTenantIsolation_P0_3()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_vault_p03_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string pgDbName = $"maguire_vault_{Guid.NewGuid():N}"[..27];
        HostProcessHandle? hostProc = null;

        try
        {
            string connStr = await CreateEphemeralPgDatabaseAsync(pgDbName);
            string masterKeyB64 = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
            const string synthSecretA = "SYNTH_SECRET_MARKER_ALPHA_987654";
            const string synthSecretB = "SYNTH_SECRET_MARKER_BETA_123456";

            string spiderSrc = """
                using System;
                using Maguire.Sdk;

                namespace VaultSpiderPkg;

                public sealed record VaultProbeIn(string SecretRef, string? ProbeEnvRef);
                public sealed record VaultProbeOut(string ResolvedPrefix, int ResolvedLength, bool EnvRejected);

                [Spider("vault-spider")]
                public sealed class VaultProbeSpider : Spider
                {
                    [SpiderOperation("vault.probe", IsOpenApi = true)]
                    public async ValueTask<VaultProbeOut> ProbeAsync(VaultProbeIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        string? resolved = await ctx.ResolveSecretAsync(input.SecretRef, ct);
                        bool envRejected = false;
                        if (!string.IsNullOrEmpty(input.ProbeEnvRef))
                        {
                            try
                            {
                                _ = await ctx.ResolveSecretAsync(input.ProbeEnvRef, ct);
                            }
                            catch (ArgumentException)
                            {
                                envRejected = true;
                            }
                        }

                        string prefix = resolved is { Length: >= 10 } ? resolved[..10] : (resolved ?? "<null>");
                        return new VaultProbeOut(prefix, resolved?.Length ?? 0, envRejected);
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "VaultPkg",
                "vault.pkg",
                "1.0.0",
                "vault-spider",
                "vault.probe",
                spiderSrc);
            string archivePath = Path.Combine(tempRoot, "vault.1.0.0.mspider");
            SpiderPackagePacker.PackDirectory(pkgDir, archivePath);

            const string adminToken = "vault-admin-tok";
            const string tenantAToken = "vault-ta-tok";
            const string tenantBToken = "vault-tb-tok";
            const string readOnlyToken = "vault-ro-tok";
            string apiKeys = string.Join(";", [
                $"{adminToken}=tenant-admin:true:spiders:write,runs:write",
                $"{tenantAToken}=tenant-a:false:runs:write",
                $"{tenantBToken}=tenant-b:false:runs:write",
                $"{readOnlyToken}=tenant-a:false:runs:read",
            ]);

            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: "postgres",
                connectionString: connStr,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: apiKeys,
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true,
                secretMasterKeyBase64: masterKeyB64);

            using RemoteMaguireClient adminClient = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                BearerToken = adminToken,
            });
            using HttpClient rawHttp = new() { BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute) };
            rawHttp.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", adminToken);

            using HttpResponseMessage instResp = await rawHttp.PostAsJsonAsync("/v1/spiders", new { sourcePath = archivePath, activate = true }, ct);
            Assert.True(instResp.IsSuccessStatusCode, await instResp.Content.ReadAsStringAsync(ct));

            // Scope & cross-tenant rejection checks on PUT /v1/secrets/{secretRef}
            using RemoteMaguireClient roClient = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                BearerToken = readOnlyToken,
            });
            MaguireApiException roEx = await Assert.ThrowsAsync<MaguireApiException>(() =>
                roClient.PutSecretAsync("tenant-a", "signing-key", synthSecretA, ct).AsTask());
            Assert.Equal(HttpStatusCode.Forbidden, roEx.StatusCode);

            using RemoteMaguireClient taClient = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                BearerToken = tenantAToken,
            });
            MaguireApiException crossEx = await Assert.ThrowsAsync<MaguireApiException>(() =>
                taClient.PutSecretAsync("tenant-b", "signing-key", synthSecretB, ct).AsTask());
            Assert.Equal(HttpStatusCode.Forbidden, crossEx.StatusCode);

            // Store tenant-a and tenant-b secrets under same secretRef
            await taClient.PutSecretAsync("tenant-a", "signing-key", synthSecretA, ct);
            using RemoteMaguireClient tbClient = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute),
                BearerToken = tenantBToken,
            });
            await tbClient.PutSecretAsync("tenant-b", "signing-key", synthSecretB, ct);

            // Execute vault.probe for tenant-a (passing only secretRef, NEVER plaintext secret!)
            InvocationStatus invA = await taClient.InvokeOperationAsync(
                new InvocationRequest(
                    new TenantId("tenant-a"),
                    new SolutionId("sol"),
                    new SpiderId("vault-spider"),
                    "vault.probe",
                    Encoding.UTF8.GetBytes("{\"secretRef\":\"signing-key\",\"probeEnvRef\":\"env:PATH\"}"),
                    "bk-va",
                    "idem-va",
                    TimeSpan.FromSeconds(10)),
                ct);
            Assert.Equal(TaskState.Succeeded, invA.State);
            using (JsonDocument resDoc = JsonDocument.Parse(invA.ResultUtf8Json!.Value))
            {
                Assert.Equal(synthSecretA[..10], resDoc.RootElement.GetProperty("resolvedPrefix").GetString());
                Assert.Equal(synthSecretA.Length, resDoc.RootElement.GetProperty("resolvedLength").GetInt32());
                Assert.True(resDoc.RootElement.GetProperty("envRejected").GetBoolean());
            }

            // Execute vault.probe for tenant-b -> MUST receive tenant-b's secret, never tenant-a's!
            InvocationStatus invB = await tbClient.InvokeOperationAsync(
                new InvocationRequest(
                    new TenantId("tenant-b"),
                    new SolutionId("sol"),
                    new SpiderId("vault-spider"),
                    "vault.probe",
                    Encoding.UTF8.GetBytes("{\"secretRef\":\"signing-key\"}"),
                    "bk-vb",
                    "idem-vb",
                    TimeSpan.FromSeconds(10)),
                ct);
            Assert.Equal(TaskState.Succeeded, invB.State);
            using (JsonDocument resDoc = JsonDocument.Parse(invB.ResultUtf8Json!.Value))
            {
                Assert.Equal(synthSecretB[..10], resDoc.RootElement.GetProperty("resolvedPrefix").GetString());
            }

            // Verify PostgreSQL runtime.tenant_secret & runtime.task contain ZERO plaintext secret bytes!
            await using NpgsqlConnection pg = new(connStr);
            await pg.OpenAsync(ct);

            await using (NpgsqlCommand secCmd = new("SELECT ciphertext FROM runtime.tenant_secret WHERE tenant_id = 'tenant-a' AND secret_ref = 'signing-key';", pg))
            {
                byte[] ciphertext = (byte[])(await secCmd.ExecuteScalarAsync(ct))!;
                Assert.NotEmpty(ciphertext);
                Assert.DoesNotContain(synthSecretA, Encoding.UTF8.GetString(ciphertext), StringComparison.Ordinal);
            }

            await using (NpgsqlCommand taskCmd = new("SELECT COUNT(*) FROM runtime.task WHERE convert_from(spec_json, 'UTF8') LIKE @pat;", pg))
            {
                taskCmd.Parameters.AddWithValue("@pat", $"%{synthSecretA}%");
                long matches = (long)(await taskCmd.ExecuteScalarAsync(ct))!;
                Assert.Equal(0, matches);
            }
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            NpgsqlConnection.ClearAllPools();
            await DropEphemeralPgDatabaseAsync(pgDbName);
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task CreateRun_IdempotencyReplay_After_PluginDrain_Returns_OriginalRun_Without_ReplayProbe_P1_3()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_idem_p13_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        HostProcessHandle? hostProc = null;

        try
        {
            string sqliteConn = $"Data Source={Path.Combine(tempRoot, "idem_p13.db")};Mode=ReadWriteCreate;Cache=Shared";
            await SqliteDatabaseMigrator.MigrateAsync(sqliteConn, ct);
            string archivePath = await CreateAndPackD09SpiderArchiveAsync(tempRoot, ct);

            const string token = "p13-idem-token";
            hostProc = await StartMaguireHostProcessAsync(
                role: "all",
                storage: "sqlite",
                connectionString: sqliteConn,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: $"{token}=tenant-a:true:spiders:write,runs:write",
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            using HttpClient http = new() { BaseAddress = new Uri(hostProc.HttpUrl, UriKind.Absolute), Timeout = TimeSpan.FromSeconds(15) };
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

            using HttpResponseMessage inst = await http.PostAsJsonAsync("/v1/spiders", new { sourcePath = archivePath, activate = true }, ct);
            Assert.True(inst.IsSuccessStatusCode, await inst.Content.ReadAsStringAsync(ct));

            var payload = new
            {
                spiderId = "catalog",
                sealInput = true,
                idempotencyKey = "run-idem-p13-1",
            };

            using HttpResponseMessage firstResp = await http.PostAsJsonAsync("/v1/runs", payload, ct);
            Assert.Equal(HttpStatusCode.Created, firstResp.StatusCode);
            using JsonDocument firstDoc = JsonDocument.Parse(await firstResp.Content.ReadAsStringAsync(ct));
            string createdRunId = firstDoc.RootElement.GetProperty("runId").GetString()!;

            // Drain plugin version so new run creation would fail admission
            using HttpResponseMessage drainResp = await http.PostAsJsonAsync("/v1/spiders/catalog/versions/1.0.0/drain", new { reason = "upgrade" }, ct);
            Assert.Equal(HttpStatusCode.OK, drainResp.StatusCode);

            // Replay same Idempotency-Key + same payload -> MUST return original Run via read-only TryGetRunIdempotencyAsync!
            using HttpResponseMessage replayResp = await http.PostAsJsonAsync("/v1/runs", payload, ct);
            Assert.Equal(HttpStatusCode.OK, replayResp.StatusCode);
            using JsonDocument replayDoc = JsonDocument.Parse(await replayResp.Content.ReadAsStringAsync(ct));
            Assert.Equal(createdRunId, replayDoc.RootElement.GetProperty("runId").GetString());

            // Conflicting payload with same Idempotency-Key -> MUST return 409 Conflict!
            using HttpResponseMessage conflictResp = await http.PostAsJsonAsync(
                "/v1/runs",
                new { spiderId = "catalog", sealInput = false, idempotencyKey = "run-idem-p13-1" },
                ct);
            Assert.Equal(HttpStatusCode.Conflict, conflictResp.StatusCode);
        }
        finally
        {
            if (hostProc is not null)
            {
                await hostProc.DisposeAsync();
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CrossVersion_UnpinnedPlan_V1Retryable_To_V2NonRetryable_CrashAndLeaseExpiry_NeverReclaims_P0_2(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_p02_retry_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string? pgDbName = null;
        HostProcessHandle? apiHost = null;

        try
        {
            string storage;
            string connStr;
            if (usePostgres)
            {
                pgDbName = $"maguire_p02_r_{Guid.NewGuid():N}"[..27];
                storage = "postgres";
                connStr = await CreateEphemeralPgDatabaseAsync(pgDbName);
            }
            else
            {
                storage = "sqlite";
                connStr = $"Data Source={Path.Combine(tempRoot, "p02_retry.db")};Mode=ReadWriteCreate;Cache=Shared";
                await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);
            }

            string spiderSrcV1 = """
                using Maguire.Sdk;
                namespace CrossVerP02;
                public sealed record JobIn(string Key);
                [Spider("crossver-sched")]
                public sealed class CrossVerSpider : Spider
                {
                    [SpiderOperation("op.cross", IsOpenApi = true, IsRetryable = true)]
                    public ValueTask RunAsync(JobIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
                }
                """;
            string spiderSrcV2 = """
                using Maguire.Sdk;
                namespace CrossVerP02;
                public sealed record JobIn(string Key);
                [Spider("crossver-sched")]
                public sealed class CrossVerSpider : Spider
                {
                    [SpiderOperation("op.cross", IsOpenApi = true, IsRetryable = false)]
                    public ValueTask RunAsync(JobIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
                }
                """;

            string dirV1 = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src_v1"), "CrossVerV1", "crossver.pkg", "1.0.0", "crossver-sched", "op.cross", spiderSrcV1);
            string archV1 = Path.Combine(tempRoot, "crossver-1.0.0.spider");
            SpiderPackagePacker.PackDirectory(dirV1, archV1);

            string dirV2 = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src_v2"), "CrossVerV2", "crossver.pkg", "2.0.0", "crossver-sched", "op.cross", spiderSrcV2);
            string archV2 = Path.Combine(tempRoot, "crossver-2.0.0.spider");
            SpiderPackagePacker.PackDirectory(dirV2, archV2);

            const string token = "p02-cross-token";
            apiHost = await StartMaguireHostProcessAsync(
                role: "api",
                storage: storage,
                connectionString: connStr,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: $"{token}=tenant-a:true:spiders:write,runs:write,policies:write",
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            using HttpClient http = new() { BaseAddress = new Uri(apiHost.HttpUrl, UriKind.Absolute), Timeout = TimeSpan.FromSeconds(15) };
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

            // Install & activate v1.0.0 (IsRetryable = true)
            using (HttpResponseMessage inst1 = await http.PostAsJsonAsync("/v1/spiders", new { sourcePath = archV1, activate = true }, ct))
            {
                Assert.True(inst1.IsSuccessStatusCode, await inst1.Content.ReadAsStringAsync(ct));
            }

            // Create UNPINNED scheduled plan while v1.0.0 is active -> runtime.plan.root_max_attempts == 3
            DateTimeOffset fireAt = DateTimeOffset.UtcNow.AddMilliseconds(-50);
            using (HttpResponseMessage planResp = await http.PostAsJsonAsync(
                "/v1/plans",
                new
                {
                    planId = "plan-p02-crossver",
                    spiderId = "crossver-sched",
                    oneShotAtUtc = fireAt,
                    targetOperation = "op.cross",
                    input = new { key = "cv-1" },
                    sealInput = true,
                },
                ct))
            {
                Assert.Equal(HttpStatusCode.Created, planResp.StatusCode);
            }

            // Install & activate v2.0.0 (IsRetryable = false) BEFORE the plan fires!
            using (HttpResponseMessage inst2 = await http.PostAsJsonAsync("/v1/spiders", new { sourcePath = archV2, activate = true }, ct))
            {
                Assert.True(inst2.IsSuccessStatusCode, await inst2.Content.ReadAsStringAsync(ct));
            }

            await apiHost.DisposeAsync();
            apiHost = null;

            // Fire the due plan using real TriggerStore + CronTriggerEngine, then claim with short lease and let it expire!
            ITriggerStore triggerStore = usePostgres
                ? new PostgresTriggerStore(connStr)
                : new SqliteTriggerStore(connStr);
            IFrontierStore frontierStore = usePostgres
                ? new PostgresFrontierStore(connStr)
                : new SqliteFrontierStore(connStr);
            IRunStore runStore = (IRunStore)frontierStore;

            await using ((IAsyncDisposable)triggerStore)
            await using ((IAsyncDisposable)frontierStore)
            {
                CronTriggerEngine engine = new(triggerStore);
                IReadOnlyList<TriggerFiredRunInfo> fired = await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct);
                TriggerFiredRunInfo runInfo = Assert.Single(fired);
                RunRecord? run = await runStore.GetRunAsync(runInfo.RunId, ct);
                Assert.NotNull(run);
                Assert.Equal("2.0.0", run.SpiderVersion.Version);

                WorkerIdentity worker = new(new WorkerId("p02-worker"), 1);
                IReadOnlyList<LeasedTask> firstClaim = await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 1),
                    TimeSpan.FromMilliseconds(200),
                    ct);
                LeasedTask leased = Assert.Single(firstClaim);
                Assert.Equal(1, leased.Spec.RetryPolicy.MaxAttempts);

                // Simulate worker crash (do NOT complete task; wait for real lease expiration, then recover + re-claim)
                await Task.Delay(350, ct);
                int recovered = await frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 10, ct);
                Assert.Equal(1, recovered);

                IReadOnlyList<LeasedTask> secondClaim = await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 4),
                    TimeSpan.FromSeconds(15),
                    ct);
                Assert.Empty(secondClaim);
                Assert.Equal(RunState.CompletedWithErrors, (await runStore.TryFinalizeRunAsync(runInfo.RunId, ct))?.State);

                if (usePostgres)
                {
                    await using NpgsqlConnection pg = new(connStr);
                    await pg.OpenAsync(ct);
                    await using NpgsqlCommand cmd = new("SELECT max_attempts, attempt_count, state FROM runtime.task WHERE task_id = @tid;", pg);
                    cmd.Parameters.AddWithValue("@tid", leased.TaskId.Value);
                    await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
                    Assert.True(await reader.ReadAsync(ct));
                    Assert.Equal(1, reader.GetInt32(0));
                    Assert.Equal(1, reader.GetInt32(1));
                    Assert.Equal((int)TaskState.Dead, reader.GetInt32(2));
                }
                else
                {
                    await using Microsoft.Data.Sqlite.SqliteConnection sq = new(connStr);
                    await sq.OpenAsync(ct);
                    await using Microsoft.Data.Sqlite.SqliteCommand cmd = sq.CreateCommand();
                    cmd.CommandText = "SELECT max_attempts, attempt_count, state FROM runtime_task WHERE task_id = @tid;";
                    cmd.Parameters.AddWithValue("@tid", leased.TaskId.Value);
                    await using Microsoft.Data.Sqlite.SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct);
                    Assert.True(await reader.ReadAsync(ct));
                    Assert.Equal(1, reader.GetInt32(0));
                    Assert.Equal(1, reader.GetInt32(1));
                    Assert.Equal((int)TaskState.Dead, reader.GetInt32(2));
                }
            }
        }
        finally
        {
            if (apiHost is not null)
            {
                await apiHost.DisposeAsync();
            }

            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CrossVersion_UnpinnedPlan_V1Public_To_V2InternalOrRemoved_RefusesToMaterializeRun_P0_2(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_p02_vis_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string? pgDbName = null;
        HostProcessHandle? apiHost = null;

        try
        {
            string storage;
            string connStr;
            if (usePostgres)
            {
                pgDbName = $"maguire_p02_v_{Guid.NewGuid():N}"[..27];
                storage = "postgres";
                connStr = await CreateEphemeralPgDatabaseAsync(pgDbName);
            }
            else
            {
                storage = "sqlite";
                connStr = $"Data Source={Path.Combine(tempRoot, "p02_vis.db")};Mode=ReadWriteCreate;Cache=Shared";
                await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);
            }

            string spiderSrcV1 = """
                using Maguire.Sdk;
                namespace CrossVerVis;
                public sealed record JobIn(string Key);
                [Spider("crossver-vis")]
                public sealed class CrossVerVisSpider : Spider
                {
                    [SpiderOperation("op.public", IsOpenApi = true, IsRetryable = true)]
                    public ValueTask PublicAsync(JobIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                    [SpiderOperation("op.gone", IsOpenApi = true, IsRetryable = true)]
                    public ValueTask GoneAsync(JobIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
                }
                """;
            string spiderSrcV2 = """
                using Maguire.Sdk;
                namespace CrossVerVis;
                public sealed record JobIn(string Key);
                [Spider("crossver-vis")]
                public sealed class CrossVerVisSpider : Spider
                {
                    [SpiderOperation("op.public", IsOpenApi = false, IsRetryable = true)]
                    public ValueTask PublicNowInternalAsync(JobIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;

                    [SpiderOperation("op.replacement", IsOpenApi = true, IsRetryable = true)]
                    public ValueTask ReplacementAsync(JobIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
                }
                """;

            string dirV1 = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src_v1"), "CrossVisV1", "crossvis.pkg", "1.0.0", "crossver-vis", "op.public", spiderSrcV1);
            await File.WriteAllTextAsync(
                Path.Combine(dirV1, "spider.json"),
                new SpiderPackageManifest
                {
                    ManifestVersion = 1,
                    PackageId = "crossvis.pkg",
                    Version = "1.0.0",
                    SdkVersion = "1.0.0",
                    Runtime = "managed",
                    EntryAssembly = "CrossVisV1.dll",
                    EntryType = "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_CrossVisV1",
                    Spiders = [new SpiderManifestEntry("crossver-vis", ["op.public", "op.gone"])],
                }.ToJson(),
                ct);
            string archV1 = Path.Combine(tempRoot, "crossvis-1.0.0.spider");
            SpiderPackagePacker.PackDirectory(dirV1, archV1);

            string dirV2 = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src_v2"), "CrossVisV2", "crossvis.pkg", "2.0.0", "crossver-vis", "op.replacement", spiderSrcV2);
            await File.WriteAllTextAsync(
                Path.Combine(dirV2, "spider.json"),
                new SpiderPackageManifest
                {
                    ManifestVersion = 1,
                    PackageId = "crossvis.pkg",
                    Version = "2.0.0",
                    SdkVersion = "1.0.0",
                    Runtime = "managed",
                    EntryAssembly = "CrossVisV2.dll",
                    EntryType = "Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_CrossVisV2",
                    Spiders = [new SpiderManifestEntry("crossver-vis", ["op.public", "op.replacement"])],
                }.ToJson(),
                ct);
            string archV2 = Path.Combine(tempRoot, "crossvis-2.0.0.spider");
            SpiderPackagePacker.PackDirectory(dirV2, archV2);

            const string token = "p02-vis-token";
            apiHost = await StartMaguireHostProcessAsync(
                role: "api",
                storage: storage,
                connectionString: connStr,
                packagesRoot: Path.Combine(tempRoot, "packages"),
                apiKeysEncoded: $"{token}=tenant-a:true:spiders:write,runs:write,policies:write",
                allowLoopbackAuthority: null,
                allowLoopbackWebhooks: true);

            using HttpClient http = new() { BaseAddress = new Uri(apiHost.HttpUrl, UriKind.Absolute), Timeout = TimeSpan.FromSeconds(15) };
            http.DefaultRequestHeaders.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("Bearer", token);

            using (HttpResponseMessage inst1 = await http.PostAsJsonAsync("/v1/spiders", new { sourcePath = archV1, activate = true }, ct))
            {
                Assert.True(inst1.IsSuccessStatusCode, await inst1.Content.ReadAsStringAsync(ct));
            }

            DateTimeOffset fireAt = DateTimeOffset.UtcNow.AddMilliseconds(-50);
            using (HttpResponseMessage planInternal = await http.PostAsJsonAsync(
                "/v1/plans",
                new { planId = "plan-became-internal", spiderId = "crossver-vis", oneShotAtUtc = fireAt, targetOperation = "op.public", input = new { key = "k1" } },
                ct))
            {
                Assert.Equal(HttpStatusCode.Created, planInternal.StatusCode);
            }

            using (HttpResponseMessage planRemoved = await http.PostAsJsonAsync(
                "/v1/plans",
                new { planId = "plan-removed-op", spiderId = "crossver-vis", oneShotAtUtc = fireAt, targetOperation = "op.gone", input = new { key = "k2" } },
                ct))
            {
                Assert.Equal(HttpStatusCode.Created, planRemoved.StatusCode);
            }

            // Activate v2.0.0 where op.public -> IsOpenApi=false and op.gone is removed
            using (HttpResponseMessage inst2 = await http.PostAsJsonAsync("/v1/spiders", new { sourcePath = archV2, activate = true }, ct))
            {
                Assert.True(inst2.IsSuccessStatusCode, await inst2.Content.ReadAsStringAsync(ct));
            }

            await apiHost.DisposeAsync();
            apiHost = null;

            ITriggerStore triggerStore = usePostgres
                ? new PostgresTriggerStore(connStr)
                : new SqliteTriggerStore(connStr);
            await using ((IAsyncDisposable)triggerStore)
            {
                CronTriggerEngine engine = new(triggerStore);
                IReadOnlyList<TriggerFiredRunInfo> fired = await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct);
                Assert.Empty(fired);
            }

            if (usePostgres)
            {
                await using NpgsqlConnection pg = new(connStr);
                await pg.OpenAsync(ct);
                await using NpgsqlCommand runCountCmd = new("SELECT COUNT(*) FROM runtime.run;", pg);
                Assert.Equal(0L, (long)(await runCountCmd.ExecuteScalarAsync(ct))!);

                await using NpgsqlCommand occCmd = new("SELECT plan_id, status FROM runtime.plan_occurrence ORDER BY plan_id;", pg);
                await using NpgsqlDataReader reader = await occCmd.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("plan-became-internal", reader.GetString(0));
                Assert.Equal("SkippedOperationNotOpenApi", reader.GetString(1));
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("plan-removed-op", reader.GetString(0));
                Assert.Equal("SkippedOperationNotFound", reader.GetString(1));
            }
            else
            {
                await using Microsoft.Data.Sqlite.SqliteConnection sq = new(connStr);
                await sq.OpenAsync(ct);
                await using Microsoft.Data.Sqlite.SqliteCommand runCountCmd = sq.CreateCommand();
                runCountCmd.CommandText = "SELECT COUNT(*) FROM runtime_run;";
                Assert.Equal(0L, (long)(await runCountCmd.ExecuteScalarAsync(ct))!);

                await using Microsoft.Data.Sqlite.SqliteCommand occCmd = sq.CreateCommand();
                occCmd.CommandText = "SELECT plan_id, status FROM runtime_plan_occurrence ORDER BY plan_id;";
                await using Microsoft.Data.Sqlite.SqliteDataReader reader = await occCmd.ExecuteReaderAsync(ct);
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("plan-became-internal", reader.GetString(0));
                Assert.Equal("SkippedOperationNotOpenApi", reader.GetString(1));
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal("plan-removed-op", reader.GetString(0));
                Assert.Equal("SkippedOperationNotFound", reader.GetString(1));
            }
        }
        finally
        {
            if (apiHost is not null)
            {
                await apiHost.DisposeAsync();
            }

            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LegacyPlanRow_WithDefaultRootMaxAttempts3_And_NonRetryablePlugin_FiresWithMaxAttempts1_P0_2(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_p02_leg_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string? pgDbName = null;

        try
        {
            string connStr;
            IPluginRegistryStore pluginStore;
            ITriggerStore triggerStore;
            IFrontierStore frontierStore;

            if (usePostgres)
            {
                pgDbName = $"maguire_p02_l_{Guid.NewGuid():N}"[..27];
                connStr = await CreateEphemeralPgDatabaseAsync(pgDbName);
                PostgresFrontierStore pgFrontier = new(connStr);
                await pgFrontier.InitializeAsync(ct);
                pluginStore = new PostgresPluginRegistryStore(connStr);
                triggerStore = new PostgresTriggerStore(connStr);
                frontierStore = pgFrontier;
            }
            else
            {
                connStr = $"Data Source={Path.Combine(tempRoot, "p02_leg.db")};Mode=ReadWriteCreate;Cache=Shared";
                SqliteFrontierStore sqFrontier = new(connStr);
                await sqFrontier.InitializeAsync(ct);
                pluginStore = new SqlitePluginRegistryStore(connStr);
                triggerStore = new SqliteTriggerStore(connStr);
                frontierStore = sqFrontier;
            }

            await using ((IAsyncDisposable)pluginStore)
            await using ((IAsyncDisposable)triggerStore)
            await using ((IAsyncDisposable)frontierStore)
            {
                string spiderSrc = """
                    using Maguire.Sdk;
                    namespace LegacyP02;
                    public sealed record LegIn(string Key);
                    [Spider("legacy-spider")]
                    public sealed class LegacySpider : Spider
                    {
                        [SpiderOperation("op.nonretry", IsOpenApi = true, IsRetryable = false)]
                        public ValueTask ExecAsync(LegIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
                    }
                    """;
                string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                    Path.Combine(tempRoot, "src"), "LegacyP02Pkg", "legacy.p02.pkg", "1.0.0", "legacy-spider", "op.nonretry", spiderSrc);
                string archivePath = Path.Combine(tempRoot, "legacy.p02.1.0.0.spider");
                SpiderPackagePacker.PackDirectory(pkgDir, archivePath);

                using CollectibleAlcPluginLoader loader = new();
                AuthoritativePluginRegistry registry = new(pluginStore, loader);
                await registry.InstallAndLoadArchiveAsync(archivePath, Path.Combine(tempRoot, "staged"), activate: true, ct: ct);

                DateTimeOffset dueAt = DateTimeOffset.UtcNow.AddSeconds(-1);
                // Simulate a legacy V8 plan row whose root_max_attempts was backfilled with DEFAULT 3!
                await triggerStore.UpsertPlanAsync(
                    new TriggerPlanSpec(
                        "plan-legacy-v8",
                        new TenantId("tenant-a"),
                        new SpiderId("legacy-spider"),
                        CronExpression: null,
                        Interval: null,
                        TimeZoneId: "UTC",
                        Enabled: true,
                        SolutionId: new SolutionId("default"),
                        SpiderVersion: null,
                        OneShotAtUtc: dueAt,
                        TargetOperation: "op.nonretry",
                        InputUtf8Json: "{\"key\":\"leg-1\"}"u8.ToArray(),
                        SealInput: true,
                        RootMaxAttempts: 3),
                    dueAt,
                    ct);

                CronTriggerEngine engine = new(triggerStore);
                TriggerFiredRunInfo fired = Assert.Single(await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct));

                WorkerIdentity worker = new(new WorkerId("leg-worker"), 1);
                LeasedTask leased = Assert.Single(await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 1),
                    TimeSpan.FromMilliseconds(200),
                    ct));
                Assert.Equal(1, leased.Spec.RetryPolicy.MaxAttempts);

                await Task.Delay(350, ct);
                Assert.Equal(1, await frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 10, ct));
                Assert.Empty(await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 4),
                    TimeSpan.FromSeconds(15),
                    ct));
                Assert.Equal(RunState.CompletedWithErrors, (await ((IRunStore)frontierStore).TryFinalizeRunAsync(fired.RunId, ct))?.State);

                // Verify fail-closed when operations_metadata_json is null and manifest lacks operationMetadata,
                // then verify AuthoritativePluginRegistry.ReconcileOnStartupAsync backfills operations_metadata_json!
                SpiderVersionId installedVer = Assert.Single(await pluginStore.ListVersionsAsync(ct: ct)).VersionId;
                if (usePostgres)
                {
                    await using NpgsqlConnection pg = new(connStr);
                    await pg.OpenAsync(ct);
                    await using NpgsqlCommand clearCmd = new(
                        "UPDATE runtime.plugin_version SET operations_metadata_json = NULL, manifest_json = '{\"manifestVersion\":1,\"packageId\":\"legacy.p02.pkg\",\"version\":\"1.0.0\",\"sdkVersion\":\"1.0.0\",\"entryAssembly\":\"LegacyP02Pkg.dll\",\"entryType\":\"Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_LegacyP02Pkg\",\"spiders\":[{\"id\":\"legacy-spider\",\"operations\":[\"op.nonretry\"]}]}';",
                        pg);
                    await clearCmd.ExecuteNonQueryAsync(ct);
                }
                else
                {
                    await using Microsoft.Data.Sqlite.SqliteConnection sq = new(connStr);
                    await sq.OpenAsync(ct);
                    await using Microsoft.Data.Sqlite.SqliteCommand clearCmd = sq.CreateCommand();
                    clearCmd.CommandText =
                        "UPDATE runtime_plugin_version SET operations_metadata_json = NULL, manifest_json = '{\"manifestVersion\":1,\"packageId\":\"legacy.p02.pkg\",\"version\":\"1.0.0\",\"sdkVersion\":\"1.0.0\",\"entryAssembly\":\"LegacyP02Pkg.dll\",\"entryType\":\"Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_LegacyP02Pkg\",\"spiders\":[{\"id\":\"legacy-spider\",\"operations\":[\"op.nonretry\"]}]}';";
                    await clearCmd.ExecuteNonQueryAsync(ct);
                }

                DateTimeOffset unverifiedDue = DateTimeOffset.UtcNow.AddSeconds(-1);
                await triggerStore.UpsertPlanAsync(
                    new TriggerPlanSpec(
                        "plan-unverified-meta",
                        new TenantId("tenant-a"),
                        new SpiderId("legacy-spider"),
                        CronExpression: null,
                        Interval: null,
                        TimeZoneId: "UTC",
                        Enabled: true,
                        SolutionId: new SolutionId("default"),
                        SpiderVersion: null,
                        OneShotAtUtc: unverifiedDue,
                        TargetOperation: "op.nonretry",
                        InputUtf8Json: "{\"key\":\"leg-2\"}"u8.ToArray(),
                        SealInput: true,
                        RootMaxAttempts: 3),
                    unverifiedDue,
                    ct);
                Assert.Empty(await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct));

                using CollectibleAlcPluginLoader backfillLoader = new();
                AuthoritativePluginRegistry backfillRegistry = new(pluginStore, backfillLoader);
                await backfillRegistry.ReconcileOnStartupAsync(ct);
                PluginVersionRecord? backfilled = await pluginStore.GetVersionAsync(installedVer, ct);
                Assert.NotNull(backfilled);
                Assert.False(string.IsNullOrWhiteSpace(backfilled.OperationsMetadataJson));

                DateTimeOffset verifiedDue = DateTimeOffset.UtcNow.AddSeconds(-1);
                await triggerStore.UpsertPlanAsync(
                    new TriggerPlanSpec(
                        "plan-backfilled-meta",
                        new TenantId("tenant-a"),
                        new SpiderId("legacy-spider"),
                        CronExpression: null,
                        Interval: null,
                        TimeZoneId: "UTC",
                        Enabled: true,
                        SolutionId: new SolutionId("default"),
                        SpiderVersion: null,
                        OneShotAtUtc: verifiedDue,
                        TargetOperation: "op.nonretry",
                        InputUtf8Json: "{\"key\":\"leg-3\"}"u8.ToArray(),
                        SealInput: true,
                        RootMaxAttempts: 3),
                    verifiedDue,
                    ct);
                TriggerFiredRunInfo backfilledFired = Assert.Single(await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct));
                LeasedTask backfilledLeased = Assert.Single(await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 1),
                    TimeSpan.FromSeconds(15),
                    ct));
                Assert.Equal(backfilledFired.RunId, backfilledLeased.RunId);
                Assert.Equal(1, backfilledLeased.Spec.RetryPolicy.MaxAttempts);
            }
        }
        finally
        {
            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(false, "[]")]
    [InlineData(false, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\"}]")]
    [InlineData(false, "[{\"operationId\":\"op.nonretry\",\"isOpenApi\":\"true\",\"isRetryable\":\"false\"}]")]
    [InlineData(false, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":false},{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.other\",\"isOpenApi\":null,\"isRetryable\":false}]")]
    [InlineData(false, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":1}]")]
    [InlineData(false, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":true},{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":false}]")]
    [InlineData(false, "[{\"spiderId\":null,\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":true},{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":false}]")]
    [InlineData(true, null)]
    [InlineData(true, "[]")]
    [InlineData(true, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\"}]")]
    [InlineData(true, "[{\"operationId\":\"op.nonretry\",\"isOpenApi\":\"true\",\"isRetryable\":\"false\"}]")]
    [InlineData(true, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":false},{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.other\",\"isOpenApi\":null,\"isRetryable\":false}]")]
    [InlineData(true, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":1}]")]
    [InlineData(true, "[{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":true},{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":false}]")]
    [InlineData(true, "[{\"spiderId\":null,\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":true},{\"spiderId\":\"legacy-spider\",\"operationId\":\"op.nonretry\",\"isOpenApi\":true,\"isRetryable\":false}]")]
    public async Task CorruptOrIncompleteOperationsMetadata_FailsClosed_And_ReconcileRepairs_Across_Sqlite_And_Pg16(
        bool usePostgres,
        string? corruptOpsMetaJson)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_r5_meta_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string? pgDbName = null;

        try
        {
            string connStr;
            IPluginRegistryStore pluginStore;
            ITriggerStore triggerStore;
            IFrontierStore frontierStore;

            if (usePostgres)
            {
                pgDbName = $"maguire_r5m_{Guid.NewGuid():N}"[..27];
                connStr = await CreateEphemeralPgDatabaseAsync(pgDbName);
                PostgresFrontierStore pgFrontier = new(connStr);
                await pgFrontier.InitializeAsync(ct);
                pluginStore = new PostgresPluginRegistryStore(connStr);
                triggerStore = new PostgresTriggerStore(connStr);
                frontierStore = pgFrontier;
            }
            else
            {
                connStr = $"Data Source={Path.Combine(tempRoot, "r5_meta.db")};Mode=ReadWriteCreate;Cache=Shared";
                SqliteFrontierStore sqFrontier = new(connStr);
                await sqFrontier.InitializeAsync(ct);
                pluginStore = new SqlitePluginRegistryStore(connStr);
                triggerStore = new SqliteTriggerStore(connStr);
                frontierStore = sqFrontier;
            }

            await using ((IAsyncDisposable)pluginStore)
            await using ((IAsyncDisposable)triggerStore)
            await using ((IAsyncDisposable)frontierStore)
            {
                string spiderSrc = """
                    using Maguire.Sdk;
                    namespace Round5MetaPkg;
                    public sealed record R5MetaIn(string Key);
                    [Spider("legacy-spider")]
                    public sealed class Round5MetaSpider : Spider
                    {
                        [SpiderOperation("op.nonretry", IsOpenApi = true, IsRetryable = false)]
                        public ValueTask ExecAsync(R5MetaIn input, SpiderContext ctx, CancellationToken ct) => ValueTask.CompletedTask;
                    }
                    """;
                string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                    Path.Combine(tempRoot, "src"), "Round5MetaPkg", "r5.meta.pkg", "1.0.0", "legacy-spider", "op.nonretry", spiderSrc);
                string archivePath = Path.Combine(tempRoot, "r5.meta.1.0.0.spider");
                SpiderPackagePacker.PackDirectory(pkgDir, archivePath);

                using CollectibleAlcPluginLoader loader = new();
                AuthoritativePluginRegistry registry = new(pluginStore, loader);
                await registry.InstallAndLoadArchiveAsync(archivePath, Path.Combine(tempRoot, "staged"), activate: true, ct: ct);
                SpiderVersionId installedVer = Assert.Single(await pluginStore.ListVersionsAsync(ct: ct)).VersionId;

                const string legacyManifestNoOpMeta =
                    "{\"manifestVersion\":1,\"packageId\":\"r5.meta.pkg\",\"version\":\"1.0.0\",\"sdkVersion\":\"1.0.0\",\"entryAssembly\":\"Round5MetaPkg.dll\",\"entryType\":\"Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_Round5MetaPkg\",\"spiders\":[{\"id\":\"legacy-spider\",\"operations\":[\"op.nonretry\"]}]}";

                if (usePostgres)
                {
                    await using NpgsqlConnection pg = new(connStr);
                    await pg.OpenAsync(ct);
                    await using NpgsqlCommand corruptCmd = new(
                        "UPDATE runtime.plugin_version SET operations_metadata_json = @ops, manifest_json = @manifest;",
                        pg);
                    corruptCmd.Parameters.Add(new NpgsqlParameter("@ops", NpgsqlTypes.NpgsqlDbType.Text) { Value = (object?)corruptOpsMetaJson ?? DBNull.Value });
                    corruptCmd.Parameters.AddWithValue("@manifest", legacyManifestNoOpMeta);
                    await corruptCmd.ExecuteNonQueryAsync(ct);
                }
                else
                {
                    await using Microsoft.Data.Sqlite.SqliteConnection sq = new(connStr);
                    await sq.OpenAsync(ct);
                    await using Microsoft.Data.Sqlite.SqliteCommand corruptCmd = sq.CreateCommand();
                    corruptCmd.CommandText = "UPDATE runtime_plugin_version SET operations_metadata_json = @ops, manifest_json = @manifest;";
                    corruptCmd.Parameters.AddWithValue("@ops", (object?)corruptOpsMetaJson ?? DBNull.Value);
                    corruptCmd.Parameters.AddWithValue("@manifest", legacyManifestNoOpMeta);
                    await corruptCmd.ExecuteNonQueryAsync(ct);
                }

                DateTimeOffset dueCorrupt = DateTimeOffset.UtcNow.AddSeconds(-1);
                await triggerStore.UpsertPlanAsync(
                    new TriggerPlanSpec(
                        "plan-corrupt-meta",
                        new TenantId("tenant-a"),
                        new SpiderId("legacy-spider"),
                        CronExpression: null,
                        Interval: null,
                        TimeZoneId: "UTC",
                        Enabled: true,
                        SolutionId: new SolutionId("default"),
                        SpiderVersion: null,
                        OneShotAtUtc: dueCorrupt,
                        TargetOperation: "op.nonretry",
                        InputUtf8Json: "{\"key\":\"corrupt\"}"u8.ToArray(),
                        SealInput: true,
                        RootMaxAttempts: 3),
                    dueCorrupt,
                    ct);

                CronTriggerEngine engine = new(triggerStore);
                // MUST fail closed: materialize 0 Runs!
                Assert.Empty(await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct));

                // ReconcileOnStartupAsync MUST detect incomplete/corrupt operations_metadata_json and repair it from verified package!
                using CollectibleAlcPluginLoader repairLoader = new();
                AuthoritativePluginRegistry repairRegistry = new(pluginStore, repairLoader);
                await repairRegistry.ReconcileOnStartupAsync(ct);

                PluginVersionRecord? repaired = await pluginStore.GetVersionAsync(installedVer, ct);
                Assert.NotNull(repaired);
                Assert.False(string.IsNullOrWhiteSpace(repaired.OperationsMetadataJson));
                using (JsonDocument repairedDoc = JsonDocument.Parse(repaired.OperationsMetadataJson!))
                {
                    JsonElement entry = Assert.Single(repairedDoc.RootElement.EnumerateArray());
                    Assert.Equal("op.nonretry", entry.GetProperty("operationId").GetString());
                    Assert.True(entry.GetProperty("isOpenApi").GetBoolean());
                    Assert.False(entry.GetProperty("isRetryable").GetBoolean());
                }

                DateTimeOffset dueRepaired = DateTimeOffset.UtcNow.AddSeconds(-1);
                await triggerStore.UpsertPlanAsync(
                    new TriggerPlanSpec(
                        "plan-repaired-meta",
                        new TenantId("tenant-a"),
                        new SpiderId("legacy-spider"),
                        CronExpression: null,
                        Interval: null,
                        TimeZoneId: "UTC",
                        Enabled: true,
                        SolutionId: new SolutionId("default"),
                        SpiderVersion: null,
                        OneShotAtUtc: dueRepaired,
                        TargetOperation: "op.nonretry",
                        InputUtf8Json: "{\"key\":\"repaired\"}"u8.ToArray(),
                        SealInput: true,
                        RootMaxAttempts: 3),
                    dueRepaired,
                    ct);

                TriggerFiredRunInfo fired = Assert.Single(await engine.TriggerDuePlansDetailedAsync(DateTimeOffset.UtcNow, ct));
                WorkerIdentity worker = new(new WorkerId("r5-meta-w"), 1);
                LeasedTask leased = Assert.Single(await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 1),
                    TimeSpan.FromMilliseconds(200),
                    ct));
                Assert.Equal(fired.RunId, leased.RunId);
                Assert.Equal(1, leased.Spec.RetryPolicy.MaxAttempts);

                await Task.Delay(350, ct);
                Assert.Equal(1, await frontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 10, ct));
                Assert.Empty(await frontierStore.ClaimAsync(
                    new TaskClaimRequest(new PartitionId(0), worker, 4),
                    TimeSpan.FromSeconds(15),
                    ct));

                TaskQueryRecord? finalTask = await frontierStore.QueryTaskAsync(leased.TaskId, ct);
                Assert.NotNull(finalTask);
                Assert.Equal(TaskState.Dead, finalTask.State);
                Assert.Equal(RunState.CompletedWithErrors, (await ((IRunStore)frontierStore).TryFinalizeRunAsync(fired.RunId, ct))?.State);
            }
        }
        finally
        {
            if (pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await DropEphemeralPgDatabaseAsync(pgDbName);
            }

            TryDeleteDirectory(tempRoot);
        }
    }
}
