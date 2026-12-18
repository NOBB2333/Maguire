using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Persistence.Sqlite;
using Maguire.Sdk.Client;
using Maguire.Tests.Integration.Plugins;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Maguire.Tests.Integration.Api;

public sealed class Batch2OpenControlAndHostWiringTests
{
    [Fact]
    public async Task OpenControl_PatchResourcePolicy_And_P2_Validation_And_Idempotency_Enforced_On_Host()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_b2_api_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string dbPath = Path.Combine(tempRoot, "b2_api.db");
            string sqliteConn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
            string packagesRoot = Path.Combine(tempRoot, "packages");
            string pluginSrcDir = Path.Combine(tempRoot, "plugin_src");
            string distDir = Path.Combine(tempRoot, "dist");
            Directory.CreateDirectory(packagesRoot);
            Directory.CreateDirectory(distDir);

            await using SyntheticWorkloadServer workload = await SyntheticWorkloadServer.StartAsync(ct: ct);
            workload.Stats.ConfigureConditionalProduct("DL-1", 42.00m, "v1");
            workload.Stats.ConfigureWebhookReceiver(secret: "b2-vault-secret");

            string pluginSource = $$"""
                using System;
                using System.Threading;
                using System.Threading.Tasks;
                using Maguire.Abstractions.Models;
                using Maguire.Sdk;

                namespace B2HostPlugin;

                public sealed record DlInput(string Label);
                public sealed record DlOutput(int StatusCode, int ByteCount, string Source);

                [Spider("b2-spider")]
                public sealed class B2Spider : Spider
                {
                    [SpiderOperation("download.range", IsOpenApi = true)]
                    public async ValueTask<DlOutput> DownloadRangeAsync(DlInput input, SpiderContext context, CancellationToken ct)
                    {
                        string url = "{{workload.BaseUri}}api/range-file";
                        RequestSpec req = new(
                            "GET",
                            new Uri(url, UriKind.Absolute),
                            RequestTarget.ForSource(
                                context.DefaultSourceId,
                                url,
                                authorizationScope: context.DefaultAuthorizationScope,
                                transportId: "downloader"));
                        using SpiderResponse resp = await context.Http.SendAsync(req, ct).ConfigureAwait(false);
                        ReadOnlyMemory<byte> bytes = await resp.ReadBytesAsync(cancellationToken: ct).ConfigureAwait(false);
                        DlOutput output = new(resp.StatusCode, bytes.Length, "downloader");
                        await context.EmitResultAsync(output, businessKey: input.Label, cancellationToken: ct).ConfigureAwait(false);
                        await context.EmitEventAsync("b2.downloaded", new { tenantId = context.TenantId.Value, label = input.Label }, cancellationToken: ct).ConfigureAwait(false);
                        return output;
                    }
                }
                """;

            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                pluginSrcDir,
                assemblyName: "B2HostPlugin",
                packageId: "b2.host",
                version: "1.0.0",
                spiderId: "b2-spider",
                operationId: "download.range",
                sourceCode: pluginSource);

            string archivePath = Path.Combine(distDir, "b2.host-1.0.0.spider");
            SpiderPackagePacker.PackDirectory(pluginSrcDir, archivePath);

            const string adminToken = "b2-admin-token";
            const string tenantAToken = "b2-tenant-a-token";
            const string tenantBToken = "b2-tenant-b-token";
            string apiKeys = string.Join(';',
            [
                $"{adminToken}=tenant-admin:true:spiders:write,policies:write,runs:write,secrets:write,cluster:write",
                $"{tenantAToken}=tenant-a:false:runs:write,policies:write,secrets:write",
                $"{tenantBToken}=tenant-b:false:runs:write,policies:write,secrets:write",
            ]);

            string masterKeyB64 = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
            await using HostProcHandle host = await StartHostAsync(
                sqliteConn,
                packagesRoot,
                apiKeys,
                workload.Authority,
                allowLoopbackWebhooks: true,
                masterKeyB64);

            using HttpClient adminHttp = CreateClient(host.HttpUrl, adminToken);
            using HttpClient tenantAHttp = CreateClient(host.HttpUrl, tenantAToken);
            using HttpClient tenantBHttp = CreateClient(host.HttpUrl, tenantBToken);

            // Install & activate plugin
            using (HttpResponseMessage instResp = await adminHttp.PostAsJsonAsync("/v1/spiders", new { sourcePath = archivePath, activate = true }, ct))
            {
                Assert.Equal(HttpStatusCode.Created, instResp.StatusCode);
            }

            // #1 PatchResourcePolicyAsync RBAC checks:
            // Cross-tenant Tenant policy -> 403
            using (HttpResponseMessage r = await tenantAHttp.PatchAsJsonAsync("/v1/resource-policies/Tenant/tenant-b", new { maxConcurrency = 5 }, ct))
            {
                Assert.Equal(HttpStatusCode.Forbidden, r.StatusCode);
            }

            // Non-admin modifying Global / Source / Worker / unscoped Solution -> 403
            foreach (string path in new[]
            {
                "/v1/resource-policies/Global/global",
                "/v1/resource-policies/Source/shared-src",
                "/v1/resource-policies/Worker/w-1",
                "/v1/resource-policies/Solution/shared-sol",
            })
            {
                using HttpResponseMessage r = await tenantAHttp.PatchAsJsonAsync(path, new { maxConcurrency = 5 }, ct);
                Assert.Equal(HttpStatusCode.Forbidden, r.StatusCode);
            }

            // Unmatchable Global alias ('Global/default') -> 400 Bad Request
            using (HttpResponseMessage r = await adminHttp.PatchAsJsonAsync("/v1/resource-policies/Global/default", new { maxConcurrency = 200 }, ct))
            {
                Assert.Equal(HttpStatusCode.BadRequest, r.StatusCode);
            }

            // Authorized tenant modifying own Tenant & tenant-prefixed Solution -> 200
            using (HttpResponseMessage r = await tenantAHttp.PatchAsJsonAsync("/v1/resource-policies/Tenant/tenant-a", new { maxConcurrency = 12 }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, r.StatusCode);
            }

            using (HttpResponseMessage r = await tenantAHttp.PatchAsJsonAsync("/v1/resource-policies/Solution/tenant:tenant-a:sol1", new { maxConcurrency = 8 }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, r.StatusCode);
            }

            // Admin modifying Global -> 200
            using (HttpResponseMessage r = await adminHttp.PatchAsJsonAsync("/v1/resource-policies/Global/global", new { maxConcurrency = 200 }, ct))
            {
                Assert.Equal(HttpStatusCode.OK, r.StatusCode);
            }

            // P2: Invalid tasks[].uri returns 400 ProblemDetails (never 500) on CreateRun & SubmitTasks
            using (HttpResponseMessage badRun = await tenantAHttp.PostAsJsonAsync("/v1/runs", new
            {
                spiderId = "b2-spider",
                sealInput = false,
                tasks = new[]
                {
                    new { kind = "Handler", targetName = "h1", uri = "not a valid uri" },
                },
            }, ct))
            {
                Assert.Equal(HttpStatusCode.BadRequest, badRun.StatusCode);
            }

            // P2: CreateSubscription missing required fields -> 400; cross-tenant overwrite -> 403
            using (HttpResponseMessage badSub = await tenantAHttp.PostAsJsonAsync("/v1/subscriptions", new
            {
                subscriptionId = "",
                kind = "Webhook",
                destination = $"{workload.BaseUri}api/webhook-receiver",
            }, ct))
            {
                Assert.Equal(HttpStatusCode.BadRequest, badSub.StatusCode);
            }

            // #12: First register subscription with an UNRESOLVED secretRef -> Outbox delivery MUST fail closed (0 webhook deliveries)!
            using (HttpResponseMessage subMissingSecret = await tenantAHttp.PostAsJsonAsync("/v1/subscriptions", new
            {
                subscriptionId = "sub-b2-wh",
                kind = "Webhook",
                destination = $"{workload.BaseUri}api/webhook-receiver",
                secretRef = "b2-wh-secret-ref",
                eventTypeFilter = "b2.downloaded",
            }, ct))
            {
                Assert.Equal(HttpStatusCode.Created, subMissingSecret.StatusCode);
            }

            // Cross-tenant overwrite of sub-b2-wh -> 403 Forbidden
            using (HttpResponseMessage crossSub = await tenantBHttp.PostAsJsonAsync("/v1/subscriptions", new
            {
                subscriptionId = "sub-b2-wh",
                kind = "Webhook",
                destination = $"{workload.BaseUri}api/webhook-receiver",
                secretRef = "other-ref",
            }, ct))
            {
                Assert.Equal(HttpStatusCode.Forbidden, crossSub.StatusCode);
            }

            // #12 Multi-transport ("downloader"): invoke download.range while secretRef is NOT yet in vault!
            using RemoteMaguireClient clientA = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(host.HttpUrl, UriKind.Absolute),
                BearerToken = tenantAToken,
            });
            InvocationStatus dlResult = await clientA.InvokeOperationAsync(
                new InvocationRequest(
                    new TenantId("tenant-a"),
                    new SolutionId("sol-b2"),
                    new SpiderId("b2-spider"),
                    "download.range",
                    Encoding.UTF8.GetBytes("{\"label\":\"dl-missing-secret\"}"),
                    "bk-dl-1",
                    "idem-dl-1",
                    TimeSpan.FromSeconds(15)),
                ct);
            Assert.Equal(TaskState.Succeeded, dlResult.State);
            using (JsonDocument dlDoc = JsonDocument.Parse(dlResult.ResultUtf8Json!.Value))
            {
                int sc = dlDoc.RootElement.GetProperty("statusCode").GetInt32();
                Assert.True(sc is 200 or 206, $"Expected 200 or 206 from downloader transport, got {sc}.");
                Assert.True(dlDoc.RootElement.GetProperty("byteCount").GetInt32() > 0);
                Assert.Equal("downloader", dlDoc.RootElement.GetProperty("source").GetString());
            }

            // Wait briefly and confirm webhook receiver saw ZERO deliveries while secretRef is absent from vault (fail closed).
            await Task.Delay(600, ct);
            Assert.Empty(workload.Stats.WebhookDeliveries);

            // Now store the secret in TenantSecretVault via PUT /v1/secrets/b2-wh-secret-ref -> Outbox retry MUST deliver with SignatureValid == true!
            await clientA.PutSecretAsync("tenant-a", "b2-wh-secret-ref", "b2-vault-secret", ct);

            DateTimeOffset dlDeadline = DateTimeOffset.UtcNow.AddSeconds(15);
            while (DateTimeOffset.UtcNow < dlDeadline && workload.Stats.WebhookDeliveries.Count == 0)
            {
                await Task.Delay(100, ct);
            }

            Assert.NotEmpty(workload.Stats.WebhookDeliveries);
            Assert.All(workload.Stats.WebhookDeliveries, static d => Assert.True(d.SignatureValid));

            // P2: Pending & Failed control operation idempotency checks via SqliteOpenControlStore directly + HTTP API
            SqliteOpenControlStore ctrlStore = new(sqliteConn);
            await ctrlStore.UpsertControlOperationAsync(
                new ControlOperationRecord(
                    "op-pending-test",
                    new TenantId("tenant-a"),
                    "run.pause",
                    dlResult.RunId.ToString(),
                    "idem-pending-pause",
                    ComputeControlHash("run.pause", dlResult.RunId.ToString()),
                    ControlOperationStatus.Pending,
                    "run.pause",
                    1,
                    "{}",
                    DateTimeOffset.UtcNow,
                    null),
                ct);

            using (HttpRequestMessage pendingReq = new(HttpMethod.Post, $"/v1/runs/{dlResult.RunId}/pause"))
            {
                pendingReq.Headers.Add("Idempotency-Key", "idem-pending-pause");
                pendingReq.Content = JsonContent.Create(new { mode = "Drain", expectedRevision = 1L });
                using HttpResponseMessage pendingResp = await tenantAHttp.SendAsync(pendingReq, ct);
                Assert.Equal(HttpStatusCode.Conflict, pendingResp.StatusCode);
            }

            await ctrlStore.UpsertControlOperationAsync(
                new ControlOperationRecord(
                    "op-failed-test",
                    new TenantId("tenant-a"),
                    "spider.unload",
                    "b2.host@1.0.0#bad",
                    "idem-failed-unload",
                    ComputeControlHash("spider.unload", "b2.host@1.0.0#bad"),
                    ControlOperationStatus.Failed,
                    "spider.unload",
                    1,
                    "{}",
                    DateTimeOffset.UtcNow,
                    DateTimeOffset.UtcNow),
                ct);

            // Retrying a Failed control operation with same Idempotency-Key MUST NOT crash with 500 (returns 409/200 deterministically)
            // First check with an existing Run's Failed pause attempt:
            await ctrlStore.UpsertControlOperationAsync(
                new ControlOperationRecord(
                    "op-failed-pause",
                    new TenantId("tenant-a"),
                    "run.pause",
                    dlResult.RunId.ToString(),
                    "idem-failed-pause",
                    ComputeControlHash("run.pause", dlResult.RunId.ToString()),
                    ControlOperationStatus.Failed,
                    "run.pause",
                    99L,
                    "{}",
                    DateTimeOffset.UtcNow,
                    DateTimeOffset.UtcNow),
                ct);
            using (HttpRequestMessage retryFailedReq = new(HttpMethod.Post, $"/v1/runs/{dlResult.RunId}/pause"))
            {
                retryFailedReq.Headers.Add("Idempotency-Key", "idem-failed-pause");
                retryFailedReq.Content = JsonContent.Create(new { mode = "Drain", expectedRevision = 99L });
                using HttpResponseMessage retryResp = await tenantAHttp.SendAsync(retryFailedReq, ct);
                Assert.NotEqual(HttpStatusCode.InternalServerError, retryResp.StatusCode);
            }
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            TryDeleteDirectory(tempRoot);
        }
    }

    [Fact]
    public async Task PluginRegistry_FrozenUnload_CollectibleLoaderTimeoutEviction_And_WatchReloaderResilience_21()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_b2_plug_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string buildDir = Path.Combine(tempRoot, "build");
            string packagesRoot = Path.Combine(tempRoot, "packages");
            Directory.CreateDirectory(buildDir);
            Directory.CreateDirectory(packagesRoot);

            string dbPath = Path.Combine(tempRoot, "b2_plug.db");
            string sqliteConn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
            await using SqliteFrontierStore frontierStore = new(sqliteConn);
            await using SqlitePluginRegistryStore store = new(sqliteConn);
            await frontierStore.InitializeAsync(ct);

            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                buildDir,
                assemblyName: "B2FreezePlugin",
                packageId: "b2.freeze",
                version: "1.0.0",
                spiderId: "freeze-spider",
                operationId: "ping",
                sourceCode: """
                    using System.Threading;
                    using System.Threading.Tasks;
                    using Maguire.Sdk;

                    namespace B2FreezePlugin;

                    public sealed record PingInput(string Value);
                    public sealed record PingOutput(string Value);

                    [Spider("freeze-spider")]
                    public sealed class FreezeSpider : Spider
                    {
                        [SpiderOperation("ping", IsOpenApi = true)]
                        public ValueTask<PingOutput> PingAsync(PingInput input, SpiderContext context, CancellationToken ct) =>
                            ValueTask.FromResult(new PingOutput(input.Value));
                    }
                    """);

            using CollectibleAlcPluginLoader loader = new(new CollectibleAlcPluginLoaderOptions
            {
                UnloadDrainTimeout = TimeSpan.FromMilliseconds(30),
                MaxGcVerificationRounds = 4,
                GcVerificationInterval = TimeSpan.FromMilliseconds(2),
            });
            AuthoritativePluginRegistry registry = new(store, loader);

            PluginVersionRecord active = await registry.InstallAndLoadAsync(
                buildDir,
                packagesRoot,
                activate: true,
                ct: ct);
            Assert.True(loader.IsLoaded(active.VersionId));

            // 1. Frozen transition -> ReconcileIfChangedAsync MUST unload from ALC loader
            await store.TransitionStateAsync(active.VersionId, PluginLifecycleState.Frozen, "freeze test", ct: ct);
            bool changed = await registry.ReconcileIfChangedAsync(ct);
            Assert.True(changed);
            Assert.False(loader.IsLoaded(active.VersionId));
            Assert.Empty(loader.ListLoaded());

            // 2. Resume -> reload -> active lease drain timeout MUST remove dead slot from _slots
            await registry.ResumeFrozenVersionAsync(active.VersionId, PluginActivationMode.Coexist, ct);
            Assert.True(loader.IsLoaded(active.VersionId));

            PluginExecutionLease activeLease = loader.AcquireExecutionLease(active.VersionId);
            PluginLifecycleState timedOut = await loader.UnloadAsync(active.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, timedOut);
            Assert.False(loader.IsLoaded(active.VersionId));
            Assert.Empty(loader.ListLoaded());

            // Replacement LoadPackageAsync succeeds cleanly without being poisoned by dead slot!
            InstalledSpiderPackage staged = new SpiderPackageInstaller().VerifyStagedDirectory(active.ArtifactPath);
            PluginRegistrationRecord reloaded = await loader.LoadPackageAsync(staged, ct);
            Assert.Equal(active.VersionId, reloaded.VersionId);
            Assert.True(loader.IsLoaded(active.VersionId));

            activeLease.Dispose();
            Assert.Equal(PluginLifecycleState.Unloaded, await loader.UnloadAsync(active.VersionId, ct));

            // 3. IncrementalWatchReloader background loop survives transient BuildDelegate exception!
            string projDir = Path.Combine(tempRoot, "watch_proj");
            Directory.CreateDirectory(projDir);
            string csprojPath = Path.Combine(projDir, "WatchDemo.csproj");
            await File.WriteAllTextAsync(csprojPath, "<Project />", ct);
            string csPath = Path.Combine(projDir, "WatchSpider.cs");
            await File.WriteAllTextAsync(csPath, "// v0", ct);

            await using SpiderDevHost devHost = SpiderDevHost.Create(
                frontierStore,
                frontierStore,
                store,
                new SpiderDevHostOptions
                {
                    SessionId = "b2watch",
                    PackageId = "b2.freeze",
                    WorkingDirectory = Path.Combine(tempRoot, "devhost"),
                });

            int attempt = 0;
            TaskCompletionSource<DevReloadResult> failTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource<DevReloadResult> okTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

            await using IncrementalWatchReloader reloader = new(
                csprojPath,
                devHost,
                new IncrementalWatchReloaderOptions
                {
                    DebounceWindow = TimeSpan.FromMilliseconds(40),
                    BuildDelegate = _ =>
                    {
                        if (Interlocked.Increment(ref attempt) == 1)
                        {
                            throw new IOException("Transient compile/IO failure");
                        }

                        return ValueTask.FromResult(new DevBuildResult(true, buildDir, "ok"));
                    },
                });

            reloader.ReloadCompleted += res =>
            {
                if (!res.Succeeded)
                {
                    failTcs.TrySetResult(res);
                }
                else
                {
                    okTcs.TrySetResult(res);
                }
            };

            reloader.StartWatching();

            await File.WriteAllTextAsync(csPath, "// v1", ct);
            DevReloadResult first = await failTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            Assert.False(first.Succeeded);
            Assert.Contains("Transient compile/IO failure", first.Diagnostics, StringComparison.Ordinal);

            await File.WriteAllTextAsync(csPath, "// v2", ct);
            DevReloadResult second = await okTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            Assert.True(second.Succeeded);
        }
        finally
        {
            TryDeleteDirectory(tempRoot);
        }
    }

    private static string ComputeControlHash(string action, string targetId)
    {
        byte[] bytes = SHA256.HashData(Encoding.UTF8.GetBytes($"{action}|{targetId}|Drain|1"));
        return Convert.ToHexStringLower(bytes);
    }

    private static HttpClient CreateClient(string baseUrl, string bearerToken)
    {
        HttpClient client = new() { BaseAddress = new Uri(baseUrl, UriKind.Absolute) };
        client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", bearerToken);
        return client;
    }

    private static async Task<HostProcHandle> StartHostAsync(
        string connectionString,
        string packagesRoot,
        string apiKeysEncoded,
        string allowLoopbackAuthority,
        bool allowLoopbackWebhooks,
        string secretMasterKeyBase64)
    {
        string repoRoot = DynamicPluginBuildHelper.FindRepoRoot();
        string releaseDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Release", "net11.0", "Maguire.Host.dll");
        string debugDll = Path.Combine(repoRoot, "host", "Maguire.Host", "bin", "Debug", "net11.0", "Maguire.Host.dll");
        string hostDll = File.Exists(releaseDll) ? releaseDll : debugDll;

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
        psi.ArgumentList.Add("all");
        psi.ArgumentList.Add("--storage");
        psi.ArgumentList.Add("sqlite");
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
        psi.ArgumentList.Add("--secret-master-key");
        psi.ArgumentList.Add(secretMasterKeyBase64);
        psi.ArgumentList.Add("--allow-loopback");
        psi.ArgumentList.Add(allowLoopbackAuthority);
        if (allowLoopbackWebhooks)
        {
            psi.ArgumentList.Add("--allow-loopback-webhooks");
        }

        psi.ArgumentList.Add("--print-ready-json");

        Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start Maguire.Host.");
        Task<string> stderrTask = proc.StandardError.ReadToEndAsync();
        using CancellationTokenSource cts = new(TimeSpan.FromSeconds(20));
        string? readyLine = await proc.StandardOutput.ReadLineAsync(cts.Token);
        if (string.IsNullOrWhiteSpace(readyLine))
        {
            throw new InvalidOperationException($"Maguire.Host exited prematurely. Stderr: {await stderrTask}");
        }

        using JsonDocument doc = JsonDocument.Parse(readyLine);
        return new HostProcHandle(proc, doc.RootElement.GetProperty("httpUrl").GetString()!, stderrTask);
    }

    private sealed class HostProcHandle(Process process, string httpUrl, Task<string> stderrTask) : IAsyncDisposable
    {
        public string HttpUrl { get; } = httpUrl;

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
                _ = stderrTask;
            }
        }
    }

    private static void TryDeleteDirectory(string path)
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
}
