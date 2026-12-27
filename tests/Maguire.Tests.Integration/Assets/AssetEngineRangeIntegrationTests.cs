using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Benchmarks.WorkloadServer;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Storage.Local;
using Maguire.Tests.Integration.Persistence;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Integration.Assets;

public sealed class AssetEngineRangeIntegrationTests
{
    private static readonly SpiderVersionId Version = new("Asset.Pkg", "1.0.0", "sha256:asset");

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task R09_MidStream_Interrupt_Resumes_Via_206_From_Flushed_Checkpoint_And_Matches_Sha256(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using AssetStackFixture fixture = await AssetStackFixture.CreateAsync(backend, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);

        const int fileSize = 1024 * 1024; // 1 MiB
        server.Stats.ConfigureRangeFile(
            key: "r09-resume",
            payloadBytes: fileSize,
            version: "v1",
            supportRange: true,
            dropAfterBytes: 320 * 1024,
            dropCount: 1);

        byte[] expectedPayload = CreateDeterministicPayload("r09-resume|v1", fileSize);
        AssetId expectedDigest = AssetId.FromContent(expectedPayload);

        await using TestRuntimeStack runtime = new([server.Authority]);
        AssetEngine engine = new(
            runtime.Executor,
            fixture.ObjectStore,
            fixture.CatalogStore,
            runtime.Governor,
            new AssetEngineOptions
            {
                StoreId = "local",
                DefaultBucket = "assets",
                StagingDirectory = fixture.AssetStagingDir,
                StreamChunkSizeBytes = 64 * 1024,
                CheckpointFlushIntervalBytes = 64 * 1024,
            });

        TenantId tenant = new("tenant-r09");
        Uri targetUri = new(server.BaseUri, "/api/range-file?key=r09-resume");
        RequestTarget target = new("asset-src", server.BaseUri, "scope-r09");
        RequestSpec req = new("GET", targetUri, target, responseMode: ResponseMode.Stream, retryPolicy: RetryPolicy.None);

        AssetDownloadRequest downloadReq = new(
            tenant,
            new SolutionId("sol-r09"),
            new SpiderId("asset-spider"),
            Version,
            new RunId(10),
            new GlobalTaskId(101),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w-r09"), 1),
            req,
            assetKey: "asset-r09-resume",
            expectedDigest: expectedDigest,
            allowRangeResume: true);

        // Attempt 1: server drops TCP connection after 320 KiB.
        await Assert.ThrowsAnyAsync<Exception>(() => engine.DownloadAndCommitAsync(downloadReq, ct).AsTask());

        // Verify durable checkpoint exists and never exceeds bytes actually flushed on disk (R09).
        AssetDownloadCheckpoint? cp = await fixture.CatalogStore.GetCheckpointAsync(tenant, "asset-r09-resume", ct);
        Assert.NotNull(cp);
        Assert.True(cp!.FlushedBytes >= 64 * 1024 && cp.FlushedBytes <= 320 * 1024, $"Unexpected cp.FlushedBytes={cp.FlushedBytes}");
        Assert.Equal("\"v1-r09-resume\"", cp.StrongETag);

        // Attempt 2: resumes via HTTP 206 + Range + If-Range and verifies full SHA-256.
        AssetDownloadResult result = await engine.DownloadAndCommitAsync(downloadReq, ct);
        Assert.True(result.ResumedFromCheckpoint);
        Assert.False(result.RestartedFromZeroOnFallback);
        Assert.Equal(206, result.FinalHttpStatusCode);
        Assert.Equal(expectedDigest, result.ObjectRecord.Digest);
        Assert.Equal(fileSize, result.ObjectRecord.LengthBytes);
        Assert.Null(await fixture.CatalogStore.GetCheckpointAsync(tenant, "asset-r09-resume", ct));

        // Verify Range header was actually sent on the second request.
        Assert.Contains(
            server.Stats.CapturedRequests,
            r => r.Headers.TryGetValue("Range", out IReadOnlyList<string>? vals) &&
                 vals.Any(v => v.StartsWith($"bytes={cp.FlushedBytes}-", StringComparison.Ordinal)));

        // Verify committed object in LocalObjectStore matches exact 1 MiB bytes.
        byte[] stored = new byte[fileSize];
        int read = await fixture.ObjectStore.GetRangeAsync("assets", result.ObjectRecord.ObjectKey, 0, stored, ct);
        Assert.Equal(fileSize, read);
        Assert.True(expectedPayload.AsSpan().SequenceEqual(stored));

        // Tenant-scoped CAS deduplication check: second download of identical content skips re-upload.
        AssetDownloadRequest secondReq = new(
            tenant,
            new SolutionId("sol-r09"),
            new SpiderId("asset-spider"),
            Version,
            new RunId(10),
            new GlobalTaskId(102),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w-r09"), 1),
            req,
            assetKey: "asset-r09-cas-2",
            expectedDigest: expectedDigest,
            allowRangeResume: true);
        AssetDownloadResult second = await engine.DownloadAndCommitAsync(secondReq, ct);
        Assert.True(second.DeduplicatedByCas);
        Assert.Equal(expectedDigest, second.ObjectRecord.Digest);
        Assert.Single(await fixture.CatalogStore.GetReferencesByTaskAsync(tenant, new GlobalTaskId(102), ct));
        Assert.Equal(2, await fixture.CatalogStore.CountObjectReferencesAsync(tenant, expectedDigest, ct));
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task R09_NonRange_200_Fallback_Never_Appends_To_Partial_File_And_Restarts_Cleanly(
        StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using AssetStackFixture fixture = await AssetStackFixture.CreateAsync(backend, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);

        const int fileSize = 512 * 1024;
        server.Stats.ConfigureRangeFile(
            key: "r09-no-range",
            payloadBytes: fileSize,
            version: "v1",
            supportRange: false,
            dropAfterBytes: 192 * 1024,
            dropCount: 1);

        byte[] expectedPayload = CreateDeterministicPayload("r09-no-range|v1", fileSize);
        AssetId expectedDigest = AssetId.FromContent(expectedPayload);

        await using TestRuntimeStack runtime = new([server.Authority]);
        AssetEngine engine = new(
            runtime.Executor,
            fixture.ObjectStore,
            fixture.CatalogStore,
            runtime.Governor,
            new AssetEngineOptions
            {
                StagingDirectory = fixture.AssetStagingDir,
                StreamChunkSizeBytes = 64 * 1024,
                CheckpointFlushIntervalBytes = 64 * 1024,
            });

        Uri targetUri = new(server.BaseUri, "/api/range-file?key=r09-no-range");
        RequestTarget target = new("asset-src", server.BaseUri, "scope-no-range");
        RequestSpec req = new("GET", targetUri, target, responseMode: ResponseMode.Stream, retryPolicy: RetryPolicy.None);

        AssetDownloadRequest downloadReq = new(
            new TenantId("tenant-no-range"),
            new SolutionId("sol-1"),
            new SpiderId("asset-spider"),
            Version,
            new RunId(11),
            new GlobalTaskId(201),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            req,
            assetKey: "asset-no-range",
            expectedDigest: expectedDigest);

        await Assert.ThrowsAnyAsync<Exception>(() => engine.DownloadAndCommitAsync(downloadReq, ct).AsTask());
        Assert.NotNull(await fixture.CatalogStore.GetCheckpointAsync(downloadReq.TenantId, "asset-no-range", ct));

        // Server ignores Range and returns 200 OK -> AssetEngine must truncate/restart from 0 without appending!
        AssetDownloadResult result = await engine.DownloadAndCommitAsync(downloadReq, ct);
        Assert.False(result.ResumedFromCheckpoint);
        Assert.True(result.RestartedFromZeroOnFallback);
        Assert.Equal(200, result.FinalHttpStatusCode);
        Assert.Equal(fileSize, result.ObjectRecord.LengthBytes);
        Assert.Equal(expectedDigest, result.ObjectRecord.Digest);
    }

    [Theory]
    [InlineData(false)] // Standard RFC 9110 If-Range -> 200 OK new version
    [InlineData(true)]  // Hostile/buggy server returning 206 with rotated ETag -> anti-splice guard rejects & restarts!
    public async Task R09_ETag_Version_Rotation_Refuses_Mixed_Version_Splice_And_Downloads_Clean_New_Version(
        bool emitMismatched206)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using AssetStackFixture fixture = await AssetStackFixture.CreateAsync(StoreBackend.Sqlite, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);

        const int fileSize = 512 * 1024;
        string key = emitMismatched206 ? "r09-etag-bad206" : "r09-etag-ifrange";
        server.Stats.ConfigureRangeFile(
            key: key,
            payloadBytes: fileSize,
            version: "v1",
            supportRange: true,
            dropAfterBytes: 192 * 1024,
            dropCount: 1,
            rotateToVersionAfterFirstRequest: "v2",
            emitMismatched206OnRotation: emitMismatched206);

        byte[] expectedV2 = CreateDeterministicPayload($"{key}|v2", fileSize);
        AssetId expectedV2Digest = AssetId.FromContent(expectedV2);

        await using TestRuntimeStack runtime = new([server.Authority]);
        AssetEngine engine = new(
            runtime.Executor,
            fixture.ObjectStore,
            fixture.CatalogStore,
            runtime.Governor,
            new AssetEngineOptions
            {
                StagingDirectory = fixture.AssetStagingDir,
                StreamChunkSizeBytes = 64 * 1024,
                CheckpointFlushIntervalBytes = 64 * 1024,
            });

        Uri targetUri = new(server.BaseUri, $"/api/range-file?key={key}");
        RequestTarget target = new("asset-src", server.BaseUri, "scope-etag");
        RequestSpec req = new("GET", targetUri, target, responseMode: ResponseMode.Stream, retryPolicy: RetryPolicy.None);

        AssetDownloadRequest downloadReq = new(
            new TenantId("tenant-etag"),
            new SolutionId("sol-1"),
            new SpiderId("asset-spider"),
            Version,
            new RunId(12),
            new GlobalTaskId(301),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            req,
            assetKey: $"asset-{key}",
            expectedDigest: expectedV2Digest);

        await Assert.ThrowsAnyAsync<Exception>(() => engine.DownloadAndCommitAsync(downloadReq, ct).AsTask());

        AssetDownloadResult result = await engine.DownloadAndCommitAsync(downloadReq, ct);
        Assert.False(result.ResumedFromCheckpoint);
        Assert.True(result.RestartedFromZeroOnFallback);
        Assert.Equal(200, result.FinalHttpStatusCode);
        Assert.Equal($"\"v2-{key}\"", result.ETag);
        Assert.Equal(expectedV2Digest, result.ObjectRecord.Digest);
        Assert.Equal(fileSize, result.ObjectRecord.LengthBytes);
    }

    [Fact]
    public async Task Concurrent_Short_Json_Requests_Complete_Rapidly_Alongside_Slow_Streaming_Download()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using AssetStackFixture fixture = await AssetStackFixture.CreateAsync(StoreBackend.Sqlite, ct);
        await using SyntheticWorkloadServer server = await SyntheticWorkloadServer.StartAsync(new WorkloadServerOptions(), ct);

        await using TestRuntimeStack runtime = new(
            [server.Authority],
            [
                new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Source, "slow-asset"), new PolicyRevision(1), MaxConcurrency: 2, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
                new ResourceQuotaPolicy(new ResourceScopeKey(ResourceScopeKind.Source, "fast-json"), new PolicyRevision(1), MaxConcurrency: 4, MaxRequestsPerSecond: null, MaxBufferedBytes: null),
            ]);

        AssetEngine engine = new(
            runtime.Executor,
            fixture.ObjectStore,
            fixture.CatalogStore,
            runtime.Governor,
            new AssetEngineOptions
            {
                StagingDirectory = fixture.AssetStagingDir,
                StreamChunkSizeBytes = 1024,
                CheckpointFlushIntervalBytes = 4096,
            });

        // Slow stream takes ~600ms (24 chunks * 25ms)
        Uri slowUri = new(server.BaseUri, "/api/slow-stream?chunks=24&chunkSize=1024&delayMs=25");
        RequestTarget slowTarget = new("slow-asset", server.BaseUri, "scope-slow");
        RequestSpec slowSpec = new("GET", slowUri, slowTarget, responseMode: ResponseMode.Stream);
        AssetDownloadRequest slowReq = new(
            new TenantId("tenant-mix"),
            new SolutionId("sol-1"),
            new SpiderId("mix-spider"),
            Version,
            new RunId(13),
            new GlobalTaskId(401),
            new AttemptEpoch(1),
            new WorkerIdentity(new WorkerId("w1"), 1),
            slowSpec,
            assetKey: "slow-stream-asset");

        Task<AssetDownloadResult> slowTask = engine.DownloadAndCommitAsync(slowReq, ct).AsTask();

        // Give slow stream a brief head start, then fire 10 fast JSON requests concurrently.
        await Task.Delay(50, ct);
        Stopwatch fastSw = Stopwatch.StartNew();

        Uri jsonUri = new(server.BaseUri, "/fixtures/ndjson");
        RequestTarget jsonTarget = new("fast-json", server.BaseUri, "scope-json");
        RequestSpec jsonSpec = new("GET", jsonUri, jsonTarget, responseMode: ResponseMode.Buffer);

        List<Task<int>> fastTasks = [];
        for (int i = 0; i < 10; i++)
        {
            RequestExecutionContext jsonCtx = TestRuntimeStack.CreateContext("tenant-mix", "mix-spider", 13, 500 + i, ct: ct);
            fastTasks.Add(Task.Run(async () =>
            {
                await using TransportResponse resp = await runtime.Executor.ExecuteAsync(jsonCtx, jsonSpec, ct);
                return resp.Metadata.StatusCode;
            }, ct));
        }

        int[] codes = await Task.WhenAll(fastTasks);
        fastSw.Stop();

        Assert.All(codes, static c => Assert.Equal(200, c));
        // Short JSON tasks complete well before the slow streaming download finishes (no HOL blocking).
        Assert.True(fastSw.ElapsedMilliseconds < 400, $"Short JSON batch took {fastSw.ElapsedMilliseconds}ms.");
        Assert.False(slowTask.IsCompleted);

        AssetDownloadResult slowRes = await slowTask;
        Assert.Equal(24 * 1024, slowRes.ObjectRecord.LengthBytes);
    }

    [Theory]
    [InlineData(StoreBackend.Sqlite)]
    [InlineData(StoreBackend.PostgreSql)]
    public async Task CheckpointDelete_WithExpectedVersionGuard_ProtectsNewerVersion(StoreBackend backend)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        await using AssetStackFixture fixture = await AssetStackFixture.CreateAsync(backend, ct);

        TenantId tenant = new("tenant-cp-ver");
        const string assetKey = "asset-cp-ver";
        AssetDownloadCheckpoint cpV2 = new(
            assetKey,
            tenant,
            new Uri("https://example.invalid/file.bin"),
            "scope-ver",
            "\"etag-v2\"",
            TotalLength: 4096,
            FlushedBytes: 1024,
            PartialChunkHashes: ["0:1024:" + new string('b', 64)],
            UpdatedAtUtc: DateTimeOffset.UtcNow,
            Version: 2);

        Assert.True(await fixture.CatalogStore.TrySaveCheckpointAsync(cpV2, ct));
        Assert.False(await fixture.CatalogStore.DeleteCheckpointAsync(tenant, assetKey, expectedVersion: 1, ct));

        AssetDownloadCheckpoint? surviving = await fixture.CatalogStore.GetCheckpointAsync(tenant, assetKey, ct);
        Assert.NotNull(surviving);
        Assert.Equal(2, surviving!.Version);

        Assert.True(await fixture.CatalogStore.DeleteCheckpointAsync(tenant, assetKey, expectedVersion: 2, ct));
        Assert.Null(await fixture.CatalogStore.GetCheckpointAsync(tenant, assetKey, ct));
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

    private sealed class AssetStackFixture : IAsyncDisposable
    {
        private readonly StoreBackend _backend;
        private readonly string _rootTempDir;
        private readonly string? _pgAdminConn;
        private readonly string? _pgDbName;
        private readonly SqliteAssetCatalogStore? _sqliteCatalog;
        private readonly PostgresAssetCatalogStore? _postgresCatalog;

        private AssetStackFixture(
            StoreBackend backend,
            string rootTempDir,
            LocalObjectStore objectStore,
            SqliteAssetCatalogStore? sqliteCatalog,
            PostgresAssetCatalogStore? postgresCatalog,
            string? pgAdminConn,
            string? pgDbName)
        {
            _backend = backend;
            _rootTempDir = rootTempDir;
            ObjectStore = objectStore;
            _sqliteCatalog = sqliteCatalog;
            _postgresCatalog = postgresCatalog;
            _pgAdminConn = pgAdminConn;
            _pgDbName = pgDbName;
        }

        public LocalObjectStore ObjectStore { get; }
        public string AssetStagingDir => Path.Combine(_rootTempDir, "asset-staging");
        public IAssetCatalogStore CatalogStore => _backend == StoreBackend.Sqlite ? _sqliteCatalog! : _postgresCatalog!;

        public static async ValueTask<AssetStackFixture> CreateAsync(StoreBackend backend, CancellationToken ct)
        {
            string rootDir = Path.Combine(Path.GetTempPath(), $"maguire_asset_int_{Guid.NewGuid():N}");
            Directory.CreateDirectory(rootDir);
            LocalObjectStore objectStore = new(new LocalObjectStoreOptions { RootDirectory = Path.Combine(rootDir, "obj") });

            if (backend == StoreBackend.Sqlite)
            {
                string connStr = $"Data Source={Path.Combine(rootDir, "assets.db")};Mode=ReadWriteCreate;Cache=Shared";
                SqliteAssetCatalogStore sqlite = new(connStr);
                await sqlite.InitializeAsync(ct).ConfigureAwait(false);
                return new AssetStackFixture(backend, rootDir, objectStore, sqlite, null, null, null);
            }
            else
            {
                string adminConn = await Persistence.TestPostgresServer.GetAdminConnectionStringAsync(ct).ConfigureAwait(false);
                string dbName = $"maguire_test_{Guid.NewGuid():N}"[..25];

                await using (NpgsqlConnection admin = new(adminConn))
                {
                    await admin.OpenAsync(ct).ConfigureAwait(false);
                    await using NpgsqlCommand cmd = new($"""CREATE DATABASE "{dbName}";""", admin);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                NpgsqlConnectionStringBuilder csb = new(adminConn) { Database = dbName };
                PostgresAssetCatalogStore pg = new(csb.ConnectionString);
                await pg.InitializeAsync(ct).ConfigureAwait(false);
                return new AssetStackFixture(backend, rootDir, objectStore, null, pg, adminConn, dbName);
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (_sqliteCatalog is not null)
            {
                await _sqliteCatalog.DisposeAsync().ConfigureAwait(false);
            }

            if (_postgresCatalog is not null)
            {
                await _postgresCatalog.DisposeAsync().ConfigureAwait(false);
            }

            if (_pgAdminConn is not null && _pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await using NpgsqlConnection admin = new(_pgAdminConn);
                await admin.OpenAsync().ConfigureAwait(false);
                await using NpgsqlCommand cmd = new($"""DROP DATABASE IF EXISTS "{_pgDbName}" WITH (FORCE);""", admin);
                await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
            }

            SqliteConnection.ClearAllPools();
            try
            {
                if (Directory.Exists(_rootTempDir))
                {
                    Directory.Delete(_rootTempDir, recursive: true);
                }
            }
            catch
            {
            }
        }
    }
}
