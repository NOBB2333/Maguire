using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Persistence;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Maguire.Tests.Integration.Assets;

public sealed class AssetDeliveryEndToEndAndFaultTests
{
    private static readonly SpiderVersionId Version = new("Asset.E2E", "1.0.0", "sha256:assete2e");

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task InlineAsset_And_RemoteAsset_TaskKind_AssetDownload_Commit_Verified_Objects_And_References_Q05(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);

        const int remoteSize = 256 * 1024;
        server.Stats.ConfigureRangeFile(
            key: "q05-remote",
            payloadBytes: remoteSize,
            version: "v1",
            supportRange: true,
            dropAfterBytes: 96 * 1024,
            dropCount: 1);

        byte[] remoteExpected = CreateDeterministicPayload("q05-remote|v1", remoteSize);
        AssetId remoteDigest = AssetId.FromContent(remoteExpected);
        byte[] inlineBytes = Encoding.UTF8.GetBytes("Q05-inline-verified-payload-content");
        AssetId inlineDigest = AssetId.FromContent(inlineBytes);

        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_q05_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);

        try
        {
            LocalObjectStore objectStore = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "obj") });
            SqliteAssetCatalogStore? sqliteCatalog = backend == StoreBackend.Sqlite ? new SqliteAssetCatalogStore(fixture.ConnectionString) : null;
            PostgresAssetCatalogStore? pgCatalog = backend == StoreBackend.PostgreSql ? new PostgresAssetCatalogStore(fixture.ConnectionString) : null;
            IAssetCatalogStore catalogStore = (IAssetCatalogStore?)sqliteCatalog ?? pgCatalog!;

            await using TestRuntimeStack runtime = new([server.Authority]);
            AssetEngineOptions assetOptions = new()
            {
                StoreId = "local",
                DefaultBucket = "assets",
                StagingDirectory = Path.Combine(tempDir, "staging"),
                StreamChunkSizeBytes = 32 * 1024,
                CheckpointFlushIntervalBytes = 32 * 1024,
            };
            AssetEngine assetEngine = new(runtime.Executor, objectStore, catalogStore, runtime.Governor, assetOptions);
            RuntimeAssetStager assetStager = new(objectStore, catalogStore, assetEngine, runtime.Governor, assetOptions);

            Uri remoteUri = new(server.BaseUri, "/api/range-file?key=q05-remote");
            RequestTarget remoteTarget = new("q05-source", server.BaseUri, "scope-q05");
            RequestSpec remoteReq = new(
                "GET",
                remoteUri,
                remoteTarget,
                responseMode: ResponseMode.Stream,
                retryPolicy: new RetryPolicy(3, TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(50)));

            DelegateOperationExecutor pkgExecutor = new(_ => new ValueTask<SpiderExecutionResult>(
                new SpiderExecutionResult(
                    new TaskEffects(
                        Array.Empty<ResultEffect>(),
                        Array.Empty<ChildTaskEffect>(),
                        [new RemoteAssetEffect(remoteReq, LogicalName: "remote.bin", ExpectedSha256: remoteDigest.Value, BusinessKey: "bk-remote")],
                        [new InlineAssetEffect(inlineBytes, "text/plain", "inline.txt", inlineDigest, BusinessKey: "bk-inline")],
                        Array.Empty<DomainEventEffect>(),
                        Array.Empty<CheckpointEffect>()),
                    "{}"u8.ToArray())));

            WorkerIdentity worker = new(new WorkerId("q05-worker-1"), 1);
            ExecutionEngine engine = new(
                pkgExecutor,
                runtime.Executor,
                runtime.Sessions,
                runtime.Governor,
                runtime.Pipeline,
                frontierStore: fixture.FrontierStore,
                observer: runtime.Recorder,
                workerIdentity: worker,
                assetStager: assetStager);

            WorkerExecutionLoop loop = new(
                fixture.FrontierStore,
                fixture.RunStore,
                engine,
                worker,
                new WorkerExecutionLoopOptions
                {
                    WorkerConcurrency = 2,
                    IdlePollInterval = TimeSpan.FromMilliseconds(10),
                });

            TenantId tenant = new("tenant-q05");
            SolutionId solution = new("sol-q05");
            SpiderId spider = new("spider-q05");

            RunRecord run = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, Version, IsInputSealed: false, InitialState: RunState.Running),
                ct);

            TaskSpec rootSpec = new(
                TaskKind.Operation,
                spider,
                Version,
                "assets.emit",
                "void",
                "{}"u8.ToArray(),
                null,
                null,
                "bk-root",
                tenant,
                solution,
                "q05-source",
                "scope-q05");

            IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(
                run.RunId,
                [new TaskSubmissionItem(rootSpec, DedupKeyFactory.CreateForTask(run.RunId, rootSpec))],
                ct);
            await fixture.RunStore.SealInputAsync(run.RunId, ct);
            GlobalTaskId rootTaskId = receipts[0].TaskId;

            using CancellationTokenSource runCts = new(TimeSpan.FromSeconds(15));
            RunRecord finalRun = await loop.RunUntilCompletedAsync(run.RunId, runCts.Token);
            Assert.Equal(RunState.Succeeded, finalRun.State);

            AssetObjectRecord? inlineObj = await catalogStore.FindObjectByDigestAsync(tenant, inlineDigest, ct);
            AssetObjectRecord? remoteObj = await catalogStore.FindObjectByDigestAsync(tenant, remoteDigest, ct);
            Assert.NotNull(inlineObj);
            Assert.NotNull(remoteObj);
            Assert.Equal(AssetEngine.FormatTenantCasObjectKey(tenant, inlineDigest), inlineObj!.ObjectKey);
            Assert.Equal(AssetEngine.FormatTenantCasObjectKey(tenant, remoteDigest), remoteObj!.ObjectKey);
            Assert.Equal(inlineBytes.Length, inlineObj.LengthBytes);
            Assert.Equal(remoteSize, remoteObj.LengthBytes);

            Assert.Equal(1, await catalogStore.CountObjectReferencesAsync(tenant, inlineDigest, ct));
            Assert.Equal(1, await catalogStore.CountObjectReferencesAsync(tenant, remoteDigest, ct));

            IReadOnlyList<AssetReferenceRecord> parentRefs = await catalogStore.GetReferencesByTaskAsync(tenant, rootTaskId, ct);
            Assert.Single(parentRefs);
            Assert.Equal(inlineDigest, parentRefs[0].Digest);

            byte[] storedRemote = new byte[remoteSize];
            int remoteRead = await objectStore.GetRangeAsync("assets", remoteObj.ObjectKey, 0, storedRemote, ct);
            Assert.Equal(remoteSize, remoteRead);
            Assert.True(remoteExpected.AsSpan().SequenceEqual(storedRemote));

            if (sqliteCatalog is not null)
            {
                await sqliteCatalog.DisposeAsync();
            }

            if (pgCatalog is not null)
            {
                await pgCatalog.DisposeAsync();
            }
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task PreCommit_StaleEpoch_After_AssetStaging_Leaves_Zero_AssetReferences_And_Retry_Commits_Once_Q05(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(backend, ct);

        byte[] inlineBytes = Encoding.UTF8.GetBytes("Q05-stale-epoch-orphan-test");
        AssetId inlineDigest = AssetId.FromContent(inlineBytes);

        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_q05_fault_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);

        try
        {
            LocalObjectStore objectStore = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(tempDir, "obj") });
            SqliteAssetCatalogStore? sqliteCatalog = backend == StoreBackend.Sqlite ? new SqliteAssetCatalogStore(fixture.ConnectionString) : null;
            PostgresAssetCatalogStore? pgCatalog = backend == StoreBackend.PostgreSql ? new PostgresAssetCatalogStore(fixture.ConnectionString) : null;
            IAssetCatalogStore catalogStore = (IAssetCatalogStore?)sqliteCatalog ?? pgCatalog!;

            await using TestRuntimeStack runtime = new([]);
            AssetEngineOptions assetOptions = new()
            {
                StoreId = "local",
                DefaultBucket = "assets",
                StagingDirectory = Path.Combine(tempDir, "staging"),
            };
            AssetEngine assetEngine = new(runtime.Executor, objectStore, catalogStore, runtime.Governor, assetOptions);
            RuntimeAssetStager assetStager = new(objectStore, catalogStore, assetEngine, runtime.Governor, assetOptions);

            DelegateOperationExecutor pkgExecutor = new(_ => new ValueTask<SpiderExecutionResult>(
                new SpiderExecutionResult(
                    new TaskEffects(
                        Array.Empty<ResultEffect>(),
                        Array.Empty<ChildTaskEffect>(),
                        Array.Empty<RemoteAssetEffect>(),
                        [new InlineAssetEffect(inlineBytes, "text/plain", "orphan.txt", inlineDigest, BusinessKey: "bk-orphan")],
                        Array.Empty<DomainEventEffect>(),
                        Array.Empty<CheckpointEffect>()),
                    "{}"u8.ToArray())));

            WorkerIdentity worker1 = new(new WorkerId("q05-w1"), 1);
            WorkerIdentity worker2 = new(new WorkerId("q05-w2"), 1);

            ExecutionEngine engine1 = new(
                pkgExecutor, runtime.Executor, runtime.Sessions, runtime.Governor, runtime.Pipeline,
                frontierStore: fixture.FrontierStore, observer: runtime.Recorder, workerIdentity: worker1, assetStager: assetStager);
            ExecutionEngine engine2 = new(
                pkgExecutor, runtime.Executor, runtime.Sessions, runtime.Governor, runtime.Pipeline,
                frontierStore: fixture.FrontierStore, observer: runtime.Recorder, workerIdentity: worker2, assetStager: assetStager);

            TenantId tenant = new("tenant-q05-fault");
            SolutionId solution = new("sol-q05");
            SpiderId spider = new("spider-q05");

            RunRecord run = await fixture.RunStore.CreateRunAsync(
                new CreateRunRequest(tenant, solution, spider, Version, IsInputSealed: false, InitialState: RunState.Running),
                ct);

            TaskSpec spec = new(
                TaskKind.Operation, spider, Version, "assets.emit", "void", "{}"u8.ToArray(), null, null,
                "bk-orphan", tenant, solution, "q05-source", "scope-q05");
            await fixture.FrontierStore.SubmitAsync(run.RunId, [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))], ct);
            await fixture.RunStore.SealInputAsync(run.RunId, ct);

            // Worker 1 claims epoch 1 with a short lease, then loses its lease to Worker 2 (epoch 2) after actual expiry.
            LeasedTask leased1 = Assert.Single(await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker1, 1), TimeSpan.FromMilliseconds(150), ct));

            await Task.Delay(220, ct);
            await fixture.FrontierStore.RecoverExpiredLeasesAsync(DateTimeOffset.UtcNow, 10, ct);

            LeasedTask leased2 = Assert.Single(await fixture.FrontierStore.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker2, 1), TimeSpan.FromSeconds(30), ct));
            Assert.True(leased2.AttemptEpoch.Value > leased1.AttemptEpoch.Value);

            AttemptOutcome staleOutcome = await engine1.ExecuteWithCommitAsync(
                run.RunId,
                leased1,
                run.Generation,
                async (item, token) =>
                {
                    IReadOnlyList<CommitItemResult> res = await fixture.FrontierStore.CommitBatchAsync([item], token);
                    return res[0];
                },
                ct);

            // Commit rejected: zero assets.reference or assets.object rows exist!
            Assert.Equal(AttemptOutcomeKind.LeaseLost, staleOutcome.Kind);
            Assert.Equal(0, await catalogStore.CountObjectReferencesAsync(tenant, inlineDigest, ct));
            Assert.Null(await catalogStore.FindObjectByDigestAsync(tenant, inlineDigest, ct));

            // Worker 2 commits cleanly -> exactly 1 object + 1 reference.
            AttemptOutcome retryOutcome = await engine2.ExecuteTaskAsync(run.RunId, leased2, run.Generation, ct);
            Assert.Equal(AttemptOutcomeKind.Succeeded, retryOutcome.Kind);
            Assert.Equal(1, await catalogStore.CountObjectReferencesAsync(tenant, inlineDigest, ct));
            Assert.NotNull(await catalogStore.FindObjectByDigestAsync(tenant, inlineDigest, ct));

            // Re-submitting same epoch 2 commit is idempotently rejected without duplicating assets_reference.
            IReadOnlyList<CommitItemResult> duplicateCommit = await fixture.FrontierStore.CommitBatchAsync(
                [new CommitBatchItem(leased2.TaskId, leased2.AttemptEpoch, run.Generation, retryOutcome)],
                ct);
            Assert.False(duplicateCommit[0].Committed);
            Assert.Equal(1, await catalogStore.CountObjectReferencesAsync(tenant, inlineDigest, ct));

            if (sqliteCatalog is not null)
            {
                await sqliteCatalog.DisposeAsync();
            }

            if (pgCatalog is not null)
            {
                await pgCatalog.DisposeAsync();
            }
        }
        finally
        {
            TryDeleteDirectory(tempDir);
        }
    }

    [Fact]
    public async Task InlineAssets_Without_RuntimeAssetStager_Fails_Task_And_Never_Silently_Drops_Assets_Q05()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using FrontierStoreFixture fixture = await FrontierStoreFixture.CreateAsync(StoreBackend.Sqlite, ct);
        await using TestRuntimeStack runtime = new([]);

        byte[] inlineBytes = Encoding.UTF8.GetBytes("missing-stager-must-fail");
        AssetId digest = AssetId.FromContent(inlineBytes);

        DelegateOperationExecutor pkgExecutor = new(_ => new ValueTask<SpiderExecutionResult>(
            new SpiderExecutionResult(
                new TaskEffects(
                    Array.Empty<ResultEffect>(),
                    Array.Empty<ChildTaskEffect>(),
                    Array.Empty<RemoteAssetEffect>(),
                    [new InlineAssetEffect(inlineBytes, "text/plain", "fail.txt", digest)],
                    Array.Empty<DomainEventEffect>(),
                    Array.Empty<CheckpointEffect>()),
                "{}"u8.ToArray())));

        ExecutionEngine engineWithoutStager = new(
            pkgExecutor,
            runtime.Executor,
            runtime.Sessions,
            runtime.Governor,
            runtime.Pipeline,
            frontierStore: fixture.FrontierStore,
            observer: runtime.Recorder,
            workerIdentity: new WorkerIdentity(new WorkerId("q05-no-stager"), 1),
            assetStager: null);

        TenantId tenant = new("tenant-q05-fail");
        RunRecord run = await fixture.RunStore.CreateRunAsync(
            new CreateRunRequest(tenant, new SolutionId("sol"), new SpiderId("sp"), Version, IsInputSealed: false, InitialState: RunState.Running),
            ct);
        TaskSpec spec = new(TaskKind.Operation, new SpiderId("sp"), Version, "assets.emit", "void", "{}"u8.ToArray(), null, null, "bk", tenant, new SolutionId("sol"), "src", "scope");
        IReadOnlyList<TaskSubmissionReceipt> receipts = await fixture.FrontierStore.SubmitAsync(
            run.RunId,
            [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))],
            ct);
        await fixture.RunStore.SealInputAsync(run.RunId, ct);

        LeasedTask leased = Assert.Single(await fixture.FrontierStore.ClaimAsync(
            new TaskClaimRequest(new PartitionId(0), new WorkerIdentity(new WorkerId("q05-no-stager"), 1), 1),
            TimeSpan.FromSeconds(30),
            ct));

        AttemptOutcome outcome = await engineWithoutStager.ExecuteTaskAsync(run.RunId, leased, run.Generation, ct);
        Assert.Equal(AttemptOutcomeKind.PermanentFailure, outcome.Kind);
        Assert.Contains("IRuntimeAssetStager", outcome.ErrorMessage, StringComparison.Ordinal);

        TaskQueryRecord? task = await fixture.FrontierStore.QueryTaskAsync(receipts[0].TaskId, ct);
        Assert.Equal(TaskState.Dead, task!.State);
    }

    private static byte[] CreateDeterministicPayload(string seed, int size)
    {
        byte[] payload = new byte[size];
        byte[] seedBytes = SHA256.HashData(Encoding.UTF8.GetBytes(seed));
        for (int i = 0; i < payload.Length; i++)
        {
            payload[i] = (byte)(seedBytes[i % seedBytes.Length] ^ (byte)(i * 31));
        }

        return payload;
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

    private sealed class DelegateOperationExecutor(Func<SpiderExecutionRequest, ValueTask<SpiderExecutionResult>> onOp)
        : ISpiderPackageExecutor
    {
        public async IAsyncEnumerable<RequestSpec> SeedAsync(SpiderSeedExecutionRequest request, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }

        public ValueTask<SpiderExecutionResult> ExecuteOperationAsync(SpiderExecutionRequest request, CancellationToken ct = default) =>
            onOp(request);

        public ValueTask<TaskEffects> ExecuteHandlerAsync(SpiderExecutionRequest request, TransportResponse response, CancellationToken ct = default) =>
            ValueTask.FromResult(TaskEffects.Empty);
    }
}
