using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Tests.Integration.Persistence;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Maguire.Tests.Integration.Plugins;

public sealed class D06PluginUnloadAndDrainTests(ITestOutputHelper output)
{
    [Fact]
    public async Task Hundred_Conflicting_PrivateDependency_Plugins_Coexist_And_Isolate_Dependencies_D06()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d06_100_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string privV1Dll = DynamicPluginBuildHelper.CompilePrivateLibraryRoslyn(
                Path.Combine(tempRoot, "priv-v1"),
                "1.0.0.0",
                "priv-v1");
            string privV2Dll = DynamicPluginBuildHelper.CompilePrivateLibraryRoslyn(
                Path.Combine(tempRoot, "priv-v2"),
                "2.0.0.0",
                "priv-v2");

            using CollectibleAlcPluginLoader loader = new();
            SpiderPackageInstaller installer = new();
            string stagedRoot = Path.Combine(tempRoot, "staged");

            List<(SpiderVersionId VersionId, SpiderId SpiderId, string ExpectedBanner, string ExpectedPrivAsmVersion)> plugins = new(100);
            for (int i = 0; i < 100; i++)
            {
                bool useV2 = (i % 2) == 1;
                string privDll = useV2 ? privV2Dll : privV1Dll;
                string expectedBanner = useV2 ? "priv-v2" : "priv-v1";
                string expectedVer = useV2 ? "2.0.0.0" : "1.0.0.0";
                string pkgId = $"conflict.plugin.{i:D3}";
                string spiderId = $"spider-{i:D3}";
                string asmName = $"ConflictPlugin_{i:D3}";

                string src = $$"""
                    using Maguire.Sdk;
                    using PrivateBanner;

                    namespace ConflictPkg_{{i:D3}};

                    public sealed record ProbeOut(int Index, string Banner, string PrivateAssemblyVersion);

                    [Spider("{{spiderId}}")]
                    public sealed class PluginSpider_{{i:D3}} : Spider
                    {
                        [SpiderOperation("probe")]
                        public ValueTask<ProbeOut> ProbeAsync(SpiderContext ctx, CancellationToken ct) =>
                            ValueTask.FromResult(new ProbeOut(
                                {{i}},
                                BannerProvider.GetBanner(),
                                typeof(BannerProvider).Assembly.GetName().Version!.ToString()));
                    }
                    """;

                string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                    Path.Combine(tempRoot, "src", asmName),
                    asmName,
                    pkgId,
                    "1.0.0",
                    spiderId,
                    "probe",
                    src,
                    privDll);

                InstalledSpiderPackage installed = await installer.InstallFromDirectoryAsync(pkgDir, stagedRoot, ct: ct);
                PluginRegistrationRecord loaded = await loader.LoadPackageAsync(installed, ct);
                Assert.Equal(PluginLifecycleState.Loaded, loaded.State);
                plugins.Add((installed.VersionId, new SpiderId(spiderId), expectedBanner, expectedVer));
            }

            Assert.Equal(100, loader.ListLoaded().Count);

            await using TestRuntimeStack stack = new([]);
            ISpiderPackageExecutor executor = loader.CreatePackageExecutor(stack.Executor);
            ISessionHandle session = await stack.Sessions.GetOrCreateAsync(new TenantId("t-d06"), "public", "s-100", ct: ct);

            // Execute all 100 plugins concurrently while all 100 ALCs are loaded side-by-side
            Task[] execTasks = plugins.Select(async (p, idx) =>
            {
                SpiderExecutionResult result = await executor.ExecuteOperationAsync(
                    new SpiderExecutionRequest(
                        new TenantId("t-d06"),
                        new SolutionId("sol-d06"),
                        p.SpiderId,
                        p.VersionId,
                        new RunId(100 + idx),
                        new GlobalTaskId(1000 + idx),
                        new AttemptEpoch(1),
                        new WorkerIdentity(new WorkerId("w-d06"), 1),
                        "probe",
                        ReadOnlyMemory<byte>.Empty,
                        "local",
                        "public",
                        session,
                        ct),
                    ct);

                Assert.NotNull(result.SerializedOutputUtf8Json);
                using JsonDocument doc = JsonDocument.Parse(result.SerializedOutputUtf8Json.Value);
                Assert.Equal(idx, doc.RootElement.GetProperty("index").GetInt32());
                Assert.Equal(p.ExpectedBanner, doc.RootElement.GetProperty("banner").GetString());
                Assert.Equal(p.ExpectedPrivAsmVersion, doc.RootElement.GetProperty("privateAssemblyVersion").GetString());
            }).ToArray();

            await Task.WhenAll(execTasks);

            foreach (var p in plugins)
            {
                PluginLifecycleState unloadState = await loader.UnloadAsync(p.VersionId, ct);
                Assert.Equal(PluginLifecycleState.Unloaded, unloadState);
            }

            output.WriteLine("D06 100-plugin conflicting PrivateBannerLib 1.0.0.0 vs 2.0.0.0 isolation & unload: PASS (100/100)");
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

    [Fact]
    public async Task Thousand_Load_Execute_Unload_Cycles_And_Honest_UnloadFailed_Leak_Detection_D06()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d06_1000_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string source = """
                using System.Diagnostics;
                using Maguire.Sdk;

                namespace CyclePkg;

                public sealed record CycleIn(int Cycle);
                public sealed record CycleOut(int Cycle, string? SourceFile, int SourceLine);

                [Spider("cycle-spider")]
                public sealed class CycleSpider : Spider
                {
                    [SpiderOperation("cycle.op")]
                    public ValueTask<CycleOut> RunAsync(CycleIn input, SpiderContext ctx, CancellationToken ct)
                    {
                        var st = new StackTrace(fNeedFileInfo: true);
                        StackFrame? frame = st.GetFrame(0);
                        return ValueTask.FromResult(new CycleOut(
                            input.Cycle,
                            frame?.GetFileName(),
                            frame?.GetFileLineNumber() ?? 0));
                    }
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "CyclePlugin",
                "cycle.pkg",
                "1.0.0",
                "cycle-spider",
                "cycle.op",
                source,
                sourceFileName: "CycleSpider.cs");

            string stagedRoot = Path.Combine(tempRoot, "staged");
            SpiderPackageInstaller installer = new();
            InstalledSpiderPackage installed = await installer.InstallFromDirectoryAsync(pkgDir, stagedRoot, ct: ct);

            await using TestRuntimeStack stack = new([]);
            ISessionHandle session = await stack.Sessions.GetOrCreateAsync(new TenantId("t-cycle"), "public", "s-cycle", ct: ct);

            using CollectibleAlcPluginLoader loader = new();
            ISpiderPackageExecutor executor = loader.CreatePackageExecutor(stack.Executor);

            // Warmup 10 cycles before capturing baseline heap
            for (int w = 0; w < 10; w++)
            {
                await RunSingleCycleAsync(loader, executor, installed, session, w, verifyPdbFrame: true, ct);
            }

            long heapAfterWarmup = GC.GetTotalMemory(forceFullCollection: true);
            long swStart = Stopwatch.GetTimestamp();

            for (int i = 0; i < 1000; i++)
            {
                await RunSingleCycleAsync(loader, executor, installed, session, i, verifyPdbFrame: i == 0 || i == 999, ct);
            }

            double elapsedMs = Stopwatch.GetElapsedTime(swStart).TotalMilliseconds;
            long heapAfter1000 = GC.GetTotalMemory(forceFullCollection: true);
            long heapDeltaBytes = heapAfter1000 - heapAfterWarmup;

            // Verify managed heap does not grow unboundedly across 1,000 full ALC load/execute/unload cycles
            Assert.True(
                heapDeltaBytes < 24L * 1024 * 1024,
                $"Managed heap grew by {heapDeltaBytes} bytes across 1,000 ALC cycles.");

            output.WriteLine(
                $"D06 1,000 ALC cycles elapsed={elapsedMs:F1}ms, heapWarmup={heapAfterWarmup / 1024.0:F1}KiB, heapAfter1000={heapAfter1000 / 1024.0:F1}KiB, delta={heapDeltaBytes / 1024.0:F1}KiB");

            // Intentional retained strong host reference test -> MUST report UnloadFailed honestly, NEVER Unloaded!
            string sqliteDbPath = Path.Combine(tempRoot, "leak-registry.db");
            string sqliteConn = $"Data Source={sqliteDbPath};Mode=ReadWriteCreate;Cache=Shared";
            await using SqlitePluginRegistryStore store = new(sqliteConn);
            await store.InitializeAsync(ct);

            using CollectibleAlcPluginLoader leakLoader = new(
                new CollectibleAlcPluginLoaderOptions
                {
                    MaxGcVerificationRounds = 4,
                    GcVerificationInterval = TimeSpan.FromMilliseconds(2),
                });
            AuthoritativePluginRegistry registry = new(store, leakLoader);
            PluginVersionRecord reg = await registry.InstallAndLoadDirectoryAsync(
                pkgDir,
                Path.Combine(tempRoot, "leak-staged"),
                activate: true,
                ct: ct);

            // Simulate a buggy host component retaining a strong reference to a plugin-loaded object/assembly
            List<object> leakedHostCache = [CaptureStrongReferenceToPluginInstance(reg.VersionId)];
            Assert.Single(leakedHostCache);

            PluginVersionRecord drained = await store.TransitionStateAsync(reg.VersionId, PluginLifecycleState.Draining, ct: ct);
            Assert.Equal(PluginLifecycleState.Draining, drained.State);

            PluginVersionRecord unloadFailed = await registry.UnloadAsync(reg.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, unloadFailed.State);
            Assert.False(string.IsNullOrWhiteSpace(unloadFailed.FailureReason));

            // Retrying while reference is STILL held MUST STILL report UnloadFailed!
            PluginVersionRecord stillFailed = await registry.UnloadAsync(reg.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, stillFailed.State);
            Assert.Single(leakedHostCache);

            // Release strong reference and verify retry transitions UnloadFailed -> Unloading -> Unloaded
            leakedHostCache.Clear();

            PluginVersionRecord retryUnload = await registry.UnloadAsync(reg.VersionId, ct);
            Assert.Equal(PluginLifecycleState.Unloaded, retryUnload.State);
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
    public async Task SameVersionId_Reload_Tracks_Both_Pending_Alc_WeakReferences_Independently_P1_03()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_p1_03_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string source = """
                using Maguire.Sdk;

                namespace ReloadLeakPkg;

                [Spider("reload-leak-spider")]
                public sealed class CycleSpider : Spider
                {
                    [SpiderOperation("ping")]
                    public ValueTask<string> PingAsync(SpiderContext ctx, CancellationToken ct) =>
                        ValueTask.FromResult("ok");
                }
                """;

            string pkgDir = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src"),
                "ReloadLeakPlugin",
                "reload.leak.pkg",
                "1.0.0",
                "reload-leak-spider",
                "ping",
                source);

            SpiderPackageInstaller installer = new();
            InstalledSpiderPackage installed = await installer.InstallFromDirectoryAsync(
                pkgDir,
                Path.Combine(tempRoot, "staged"),
                ct: ct);

            using CollectibleAlcPluginLoader loader = new(
                new CollectibleAlcPluginLoaderOptions
                {
                    MaxGcVerificationRounds = 4,
                    GcVerificationInterval = TimeSpan.FromMilliseconds(2),
                });

            // Generation 1: load, retain strong reference, unload -> UnloadFailed (weakRef1 tracked)
            await loader.LoadPackageAsync(installed, ct);
            List<object> gen1Ref = [CaptureDistinctPluginInstance(installed.VersionId, excludeTypes: [])];
            PluginLifecycleState gen1Unload = await loader.UnloadAsync(installed.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, gen1Unload);

            // Generation 2: reload SAME VersionId without retaining a ref -> MUST still report UnloadFailed (gen1 NOT overwritten!)
            await loader.LoadPackageAsync(installed, ct);
            PluginLifecycleState gen2CleanUnload = await loader.UnloadAsync(installed.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, gen2CleanUnload);

            // Generation 3: reload SAME VersionId, retain distinct strong reference, unload -> UnloadFailed (both gen1 & gen3 tracked)
            await loader.LoadPackageAsync(installed, ct);
            List<object> gen3Ref = [CaptureDistinctPluginInstance(installed.VersionId, excludeTypes: [gen1Ref[0].GetType()])];
            Assert.NotSame(gen1Ref[0].GetType(), gen3Ref[0].GetType());
            PluginLifecycleState gen3Unload = await loader.UnloadAsync(installed.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, gen3Unload);

            // Release gen1 ONLY -> gen3 MUST still keep UnloadAsync returning UnloadFailed
            gen1Ref.Clear();
            PluginLifecycleState afterGen1Released = await loader.UnloadAsync(installed.VersionId, ct);
            Assert.Equal(PluginLifecycleState.UnloadFailed, afterGen1Released);

            // Release gen3 as well -> now ALL generations reclaimed => Unloaded
            gen3Ref.Clear();
            PluginLifecycleState afterAllReleased = await loader.UnloadAsync(installed.VersionId, ct);
            Assert.Equal(PluginLifecycleState.Unloaded, afterAllReleased);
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

    private static object CaptureDistinctPluginInstance(SpiderVersionId versionId, IReadOnlyCollection<Type> excludeTypes)
    {
        string expectedAlcName = $"{versionId.PackageId}@{versionId.Version}#{versionId.ContentHash}";
        foreach (System.Runtime.Loader.AssemblyLoadContext alc in System.Runtime.Loader.AssemblyLoadContext.All)
        {
            if (string.Equals(alc.Name, expectedAlcName, StringComparison.Ordinal))
            {
                Type? spiderType = alc.Assemblies
                    .SelectMany(static a => a.GetTypes())
                    .FirstOrDefault(t => t.Name == "CycleSpider" && !excludeTypes.Contains(t));
                if (spiderType is not null)
                {
                    return Activator.CreateInstance(spiderType)!;
                }
            }
        }

        throw new InvalidOperationException($"Could not locate distinct CycleSpider ALC '{expectedAlcName}'.");
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task MultiVersion_Coexistence_GracefulDrain_R07_Freeze_And_RestartRecovery_Works_On_Real_Stores_D06(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d06_drain_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        try
        {
            string sourceV1 = CreateChainSpiderSource("1.0.0");
            string sourceV2 = CreateChainSpiderSource("1.1.0");

            string dirV1 = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src-v1"),
                "CatalogDrainV1",
                "catalog.drain",
                "1.0.0",
                "catalog",
                "step.a",
                sourceV1);
            string dirV2 = DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                Path.Combine(tempRoot, "src-v2"),
                "CatalogDrainV2",
                "catalog.drain",
                "1.1.0",
                "catalog",
                "step.a",
                sourceV2);

            string stagedRoot = Path.Combine(tempRoot, "staged");
            IPluginRegistryStore regStore1 = CreateRegistryStore(backend, fixture.ConnectionString);
            using CollectibleAlcPluginLoader loader1 = new();
            AuthoritativePluginRegistry registry1 = new(regStore1, loader1);

            PluginVersionRecord v1 = await registry1.InstallAndLoadDirectoryAsync(dirV1, stagedRoot, activate: true, ct: ct);
            PluginVersionRecord v2 = await registry1.InstallAndLoadDirectoryAsync(dirV2, stagedRoot, activate: false, ct: ct);
            Assert.Equal(PluginLifecycleState.Active, v1.State);
            Assert.True(v1.IsDefaultActive);
            Assert.Equal(PluginLifecycleState.Loaded, v2.State);

            TenantId tenant = new("tenant-r07");
            SolutionId solution = new("sol-r07");
            SpiderId spiderId = new("catalog");

            // Start Run1 pinned to v1.0.0
            PluginVersionRecord resolvedBefore = (await registry1.ResolveDefaultVersionAsync(spiderId, ct))!;
            Assert.Equal(v1.VersionId, resolvedBefore.VersionId);

            RunRecord run1 = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spiderId, resolvedBefore.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                ct);
            await SubmitStepATaskAsync(fixture.FrontierStore, run1.RunId, tenant, solution, spiderId, resolvedBefore.VersionId, "run1", ct);
            await fixture.RunStore.SealInputAsync(run1.RunId, ct);

            await using TestRuntimeStack stack = new([]);
            ExecutionEngine engine1 = new(
                loader1.CreatePackageExecutor(stack.Executor),
                stack.Executor,
                stack.Sessions,
                stack.Governor,
                stack.Pipeline,
                fixture.FrontierStore);

            // Claim & execute ONLY Step A of Run1 (which derives Step B in L2 Ready state)
            IReadOnlyList<LeasedTask> stepAClaim = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-1"), 1), 1, RunId: run1.RunId),
                TimeSpan.FromMinutes(1),
                ct);
            LeasedTask stepATask = Assert.Single(stepAClaim);
            AttemptOutcome stepAOutcome = await engine1.ExecuteTaskAsync(run1.RunId, stepATask, run1.Generation, ct);
            Assert.Equal(AttemptOutcomeKind.Succeeded, stepAOutcome.Kind);

            // Now activate v1.1.0 with GracefulDrain -> v1.0.0 transitions to Draining!
            PluginVersionRecord v2Active = await registry1.ActivateVersionAsync(v2.VersionId, PluginActivationMode.GracefulDrain, ct);
            PluginVersionRecord v1Draining = (await registry1.ResolvePinnedVersionAsync(v1.VersionId, ct))!;
            Assert.Equal(PluginLifecycleState.Active, v2Active.State);
            Assert.True(v2Active.IsDefaultActive);
            Assert.Equal(PluginLifecycleState.Draining, v1Draining.State);
            Assert.False(v1Draining.IsDefaultActive);

            // New default routing points to v1.1.0 while pinned v1.0.0 still resolves
            Assert.Equal(v2.VersionId, (await registry1.ResolveDefaultVersionAsync(spiderId, ct))!.VersionId);

            // Start Run2 via default routing -> pinned to v1.1.0
            RunRecord run2 = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spiderId, v2Active.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                ct);
            await SubmitStepATaskAsync(fixture.FrontierStore, run2.RunId, tenant, solution, spiderId, v2Active.VersionId, "run2", ct);
            await fixture.RunStore.SealInputAsync(run2.RunId, ct);

            // Run WorkerExecutionLoop across BOTH Run1 (Draining v1.0.0: B -> C) and Run2 (Active v1.1.0: A -> B -> C)!
            WorkerExecutionLoop multiLoop = new(
                fixture.FrontierStore,
                fixture.RunStore,
                engine1,
                new WorkerIdentity(new WorkerId("w-multi"), 1),
                new WorkerExecutionLoopOptions
                {
                    WorkerConcurrency = 4,
                    IdlePollInterval = TimeSpan.FromMilliseconds(10),
                });

            IReadOnlyList<RunRecord> completedRuns = await multiLoop.RunUntilAllCompletedAsync([run1.RunId, run2.RunId], ct);
            Assert.All(completedRuns, static r => Assert.Equal(RunState.Succeeded, r.State));

            IReadOnlyList<CommittedResultRecord> run1Results = await fixture.RunStore.QueryResultsAsync(run1.RunId, ct: ct);
            IReadOnlyList<CommittedResultRecord> run2Results = await fixture.RunStore.QueryResultsAsync(run2.RunId, ct: ct);
            Assert.Equal(2, run1Results.Count); // Step B + Step C
            Assert.Equal(2, run2Results.Count); // Step B + Step C
            Assert.All(run1Results, r => Assert.Contains("\"version\":\"1.0.0\"", Encoding.UTF8.GetString(r.PayloadUtf8Json.Span), StringComparison.Ordinal));
            Assert.All(run2Results, r => Assert.Contains("\"version\":\"1.1.0\"", Encoding.UTF8.GetString(r.PayloadUtf8Json.Span), StringComparison.Ordinal));

            // Now unload drained v1.0.0 cleanly (disk artifact stays intact!)
            PluginVersionRecord v1Unloaded = await registry1.UnloadAsync(v1.VersionId, ct);
            Assert.Equal(PluginLifecycleState.Unloaded, v1Unloaded.State);
            Assert.True(Directory.Exists(v1Unloaded.ArtifactPath));

            // Freeze & Restart Recovery test on Run3 pinned to v1.1.0
            RunRecord run3 = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spiderId, v2Active.VersionId, IsInputSealed: false, InitialState: RunState.Running),
                ct);
            await SubmitStepATaskAsync(fixture.FrontierStore, run3.RunId, tenant, solution, spiderId, v2Active.VersionId, "run3", ct);
            await fixture.RunStore.SealInputAsync(run3.RunId, ct);

            // Execute Step A so Step B is pending in L2 Ready state
            IReadOnlyList<LeasedTask> r3StepA = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-r3"), 1), 1, RunId: run3.RunId),
                TimeSpan.FromMinutes(1),
                ct);
            await engine1.ExecuteTaskAsync(run3.RunId, Assert.Single(r3StepA), run3.Generation, ct);

            // Freeze v1.1.0 -> ClaimAsync MUST return 0 tasks while Frozen!
            PluginRegistrationRecord frozen = await registry1.FreezeAsync(v2.VersionId, ct);
            Assert.Equal(PluginLifecycleState.Frozen, frozen.State);

            IReadOnlyList<LeasedTask> claimedWhileFrozen = await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-frozen"), 1), 10, RunId: run3.RunId),
                TimeSpan.FromMinutes(1),
                ct);
            Assert.Empty(claimedWhileFrozen);

            // Simulate full Host/Worker restart (dispose old loader/store, reopen store, create fresh registry)
            loader1.Dispose();
            await ((IAsyncDisposable)regStore1).DisposeAsync();
            await fixture.ReopenAsync(ct);

            IPluginRegistryStore regStore2 = CreateRegistryStore(backend, fixture.ConnectionString);
            using CollectibleAlcPluginLoader loader2 = new();
            AuthoritativePluginRegistry registry2 = new(regStore2, loader2);

            // ReconcileOnStartupAsync keeps Frozen unloaded until explicitly resumed
            int reconciled = await registry2.ReconcileOnStartupAsync(ct);
            Assert.Equal(0, reconciled);
            Assert.False(loader2.IsLoaded(v2.VersionId));
            Assert.True(Directory.Exists(v2Active.ArtifactPath));

            // Claims remain blocked while Frozen after restart
            Assert.Empty(await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("w-restart"), 1), 10, RunId: run3.RunId),
                TimeSpan.FromMinutes(1),
                ct));

            // Resume Frozen version -> reloads from retained disk artifact and finishes Run3 (B -> C -> Succeeded)!
            PluginVersionRecord resumed = await registry2.ResumeFrozenVersionAsync(v2.VersionId, PluginActivationMode.Coexist, ct);
            Assert.Equal(PluginLifecycleState.Active, resumed.State);
            Assert.True(loader2.IsLoaded(v2.VersionId));

            ExecutionEngine engine2 = new(
                loader2.CreatePackageExecutor(stack.Executor),
                stack.Executor,
                stack.Sessions,
                stack.Governor,
                stack.Pipeline,
                fixture.FrontierStore);
            WorkerExecutionLoop loop2 = new(
                fixture.FrontierStore,
                fixture.RunStore,
                engine2,
                new WorkerIdentity(new WorkerId("w-restart"), 2),
                new WorkerExecutionLoopOptions { WorkerConcurrency = 2, IdlePollInterval = TimeSpan.FromMilliseconds(10) });

            RunRecord run3Done = await loop2.RunUntilCompletedAsync(run3.RunId, ct);
            Assert.Equal(RunState.Succeeded, run3Done.State);
            IReadOnlyList<CommittedResultRecord> run3Results = await fixture.RunStore.QueryResultsAsync(run3.RunId, ct: ct);
            Assert.Equal(2, run3Results.Count);

            await ((IAsyncDisposable)regStore2).DisposeAsync();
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

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task RunSingleCycleAsync(
        CollectibleAlcPluginLoader loader,
        ISpiderPackageExecutor executor,
        InstalledSpiderPackage installed,
        ISessionHandle session,
        int cycle,
        bool verifyPdbFrame,
        CancellationToken ct)
    {
        await loader.LoadPackageAsync(installed, ct).ConfigureAwait(false);
        byte[] input = Encoding.UTF8.GetBytes($"{{\"cycle\":{cycle}}}");
        SpiderExecutionResult res = await executor.ExecuteOperationAsync(
            new SpiderExecutionRequest(
                new TenantId("t-cycle"),
                new SolutionId("sol-cycle"),
                new SpiderId("cycle-spider"),
                installed.VersionId,
                new RunId(cycle + 1),
                new GlobalTaskId(cycle + 1),
                new AttemptEpoch(1),
                new WorkerIdentity(new WorkerId("w-cycle"), 1),
                "cycle.op",
                input,
                "local",
                "public",
                session,
                ct),
            ct).ConfigureAwait(false);

        if (verifyPdbFrame)
        {
            Assert.NotNull(res.SerializedOutputUtf8Json);
            using JsonDocument doc = JsonDocument.Parse(res.SerializedOutputUtf8Json.Value);
            Assert.Equal(cycle, doc.RootElement.GetProperty("cycle").GetInt32());
            Assert.Equal("CycleSpider.cs", Path.GetFileName(doc.RootElement.GetProperty("sourceFile").GetString()));
            Assert.True(doc.RootElement.GetProperty("sourceLine").GetInt32() > 0);
        }

        PluginLifecycleState unloadState = await loader.UnloadAsync(installed.VersionId, ct).ConfigureAwait(false);
        Assert.Equal(PluginLifecycleState.Unloaded, unloadState);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static object CaptureStrongReferenceToPluginInstance(SpiderVersionId versionId)
    {
        string expectedAlcName = $"{versionId.PackageId}@{versionId.Version}#{versionId.ContentHash}";
        foreach (System.Runtime.Loader.AssemblyLoadContext alc in System.Runtime.Loader.AssemblyLoadContext.All)
        {
            if (string.Equals(alc.Name, expectedAlcName, StringComparison.Ordinal))
            {
                Type? spiderType = alc.Assemblies
                    .SelectMany(static a => a.GetTypes())
                    .FirstOrDefault(static t => t.Name == "CycleSpider");
                if (spiderType is not null)
                {
                    return Activator.CreateInstance(spiderType)!;
                }
            }
        }

        throw new InvalidOperationException($"Could not locate plugin CycleSpider in ALC '{expectedAlcName}'.");
    }

    private static IPluginRegistryStore CreateRegistryStore(StoreBackend backend, string connectionString) =>
        backend == StoreBackend.Sqlite
            ? new SqlitePluginRegistryStore(connectionString)
            : new PostgresPluginRegistryStore(connectionString);

    private static async ValueTask SubmitStepATaskAsync(
        IFrontierStore frontierStore,
        RunId runId,
        TenantId tenant,
        SolutionId solution,
        SpiderId spiderId,
        SpiderVersionId versionId,
        string prefix,
        CancellationToken ct)
    {
        TaskSpec spec = new(
            TaskKind.Operation,
            spiderId,
            versionId,
            "step.a",
            "StepInput",
            Encoding.UTF8.GetBytes($"{{\"prefix\":\"{prefix}\"}}"),
            null,
            null,
            $"{prefix}-a",
            tenant,
            solution,
            "local",
            "public");

        DedupScope scope = new(tenant, DedupScopeKind.Run, runId.Value.ToString(), "local", "public", "step.a");
        DedupKey key = new(scope, Encoding.UTF8.GetBytes($"{prefix}-a"), new UInt128(1, (ulong)runId.Value));
        await frontierStore.SubmitAsync(runId, [new TaskSubmissionItem(spec, key)], ct);
    }

    private static string CreateChainSpiderSource(string versionTag) => $$"""
        using Maguire.Sdk;

        namespace ChainCatalog;

        public sealed record StepInput(string Prefix);
        public sealed record ChainResult(string Step, string Prefix, string Version);

        [Spider("catalog")]
        public sealed class CatalogChainSpider : Spider
        {
            [SpiderOperation("step.a")]
            public async ValueTask StepAAsync(StepInput input, SpiderContext ctx, CancellationToken ct)
            {
                await ctx.EmitOperationAsync("step.b", input, businessKey: $"{input.Prefix}-b", cancellationToken: ct);
            }

            [SpiderOperation("step.b")]
            public async ValueTask StepBAsync(StepInput input, SpiderContext ctx, CancellationToken ct)
            {
                await ctx.EmitResultAsync(new ChainResult("B", input.Prefix, "{{versionTag}}"), businessKey: $"{input.Prefix}-B", cancellationToken: ct);
                await ctx.EmitOperationAsync("step.c", input, businessKey: $"{input.Prefix}-c", cancellationToken: ct);
            }

            [SpiderOperation("step.c")]
            public async ValueTask StepCAsync(StepInput input, SpiderContext ctx, CancellationToken ct)
            {
                await ctx.EmitResultAsync(new ChainResult("C", input.Prefix, "{{versionTag}}"), businessKey: $"{input.Prefix}-C", cancellationToken: ct);
            }
        }
        """;
}
