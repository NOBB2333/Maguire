using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Frontier;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Npgsql;
using Xunit;

namespace Maguire.Tests.Fault;

public sealed class StagedAssetAndSecurityFaultTests
{
    private static readonly SpiderVersionId Version = new("fault.sec", "1.0.0", "sha256:0000000000000000000000000000000000000000000000000000000000000009");

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StagedAsset_ReusedFromNotModified_NeverResurrectsGcDeletedObject_AndCommitsWhenPresent(bool usePostgres)
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempDir = Path.Combine(Path.GetTempPath(), $"maguire_fault_304_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);

        string? pgAdminConn = null;
        string? pgDbName = null;
        IFrontierStore? frontier = null;
        IRunStore? runStore = null;
        IAssetCatalogStore? catalog = null;
        IAsyncDisposable? frontierDisp = null;
        IAsyncDisposable? catalogDisp = null;

        try
        {
            if (usePostgres)
            {
                pgAdminConn = await TestPostgresServer.GetAdminConnectionStringAsync(ct);
                pgDbName = $"maguire_f304_{Guid.NewGuid():N}"[..24];
                await using (NpgsqlConnection admin = new(pgAdminConn))
                {
                    await admin.OpenAsync(ct);
                    await using NpgsqlCommand create = new($"""CREATE DATABASE "{pgDbName}";""", admin);
                    await create.ExecuteNonQueryAsync(ct);
                }

                NpgsqlConnectionStringBuilder csb = new(pgAdminConn) { Database = pgDbName };
                await PostgresDatabaseMigrator.MigrateAsync(csb.ConnectionString, ct);
                PostgresFrontierStore pgF = new(csb.ConnectionString);
                PostgresAssetCatalogStore pgC = new(csb.ConnectionString);
                frontier = pgF;
                runStore = pgF;
                catalog = pgC;
                frontierDisp = pgF;
                catalogDisp = pgC;
            }
            else
            {
                string connStr = $"Data Source={Path.Combine(tempDir, "f304.db")};Mode=ReadWriteCreate;Cache=Shared";
                await SqliteDatabaseMigrator.MigrateAsync(connStr, ct);
                SqliteFrontierStore sqF = new(connStr);
                SqliteAssetCatalogStore sqC = new(connStr);
                frontier = sqF;
                runStore = sqF;
                catalog = sqC;
                frontierDisp = sqF;
                catalogDisp = sqC;
            }

            TenantId tenant = new("tenant-f304");
            SolutionId sol = new("sol-f304");
            SpiderId spider = new("sp-f304");
            RunRecord run = await runStore.CreateRunAsync(
                new CreateRunRequest(tenant, sol, spider, Version, IsInputSealed: false, InitialState: RunState.Running),
                ct);

            RequestSpec dlReq = new(
                "GET",
                new Uri("https://cdn.example.invalid/deleted.bin"),
                new RequestTarget("src-1", new Uri("https://cdn.example.invalid"), "tenant:tenant-f304"));
            TaskSpec spec = new(
                TaskKind.AssetDownload,
                spider,
                Version,
                "asset.download",
                "v1",
                "{}"u8.ToArray(),
                null,
                dlReq,
                "bk-304-gc",
                tenant,
                sol,
                "src-1",
                "tenant:tenant-f304");
            IReadOnlyList<TaskSubmissionReceipt> receipts = await frontier.SubmitAsync(
                run.RunId,
                [new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(run.RunId, spec))],
                ct);
            GlobalTaskId taskId = receipts[0].TaskId;

            WorkerIdentity worker = new(new WorkerId("w-f304"), 1);
            LeasedTask leased = Assert.Single(await frontier.ClaimAsync(
                new TaskClaimRequest(new PartitionId(0), worker, 1),
                TimeSpan.FromSeconds(30),
                ct));

            byte[] payload = Encoding.UTF8.GetBytes("gc-deleted-304-asset");
            AssetId digest = AssetId.FromHashBytes(SHA256.HashData(payload));
            string casKey = AssetEngine.FormatTenantCasObjectKey(tenant, digest);

            StagedAssetCommitRecord staged304 = new(
                ObjectId: $"{tenant.Value}:{digest.Value}",
                TenantId: tenant,
                StoreId: "local",
                StorageKey: casKey,
                ContentSha256: digest.Value,
                SizeBytes: payload.Length,
                ContentType: "application/octet-stream",
                FileName: "deleted.bin",
                BusinessKey: "bk-304-gc",
                IdempotencyKey: "idem-304-gc",
                Bucket: "assets",
                SourceUri: "https://cdn.example.invalid/deleted.bin",
                AuthorizationScope: "tenant:tenant-f304",
                ETag: "\"v1\"")
            {
                ReusedFromNotModified = true,
            };

            TaskEffects effects = new(
                [],
                [],
                [],
                [],
                [],
                [],
                [staged304]);

            // 1. assets.object does NOT exist (simulating concurrent GC deletion before task commit) -> MUST reject & NOT resurrect!
            CommitBatchItem commitItem = new(
                leased.TaskId,
                leased.AttemptEpoch,
                run.Generation,
                new AttemptOutcome(AttemptOutcomeKind.Succeeded, effects, CompletedAtUtc: DateTimeOffset.UtcNow));

            IReadOnlyList<CommitItemResult> rejected = await frontier.CommitBatchAsync([commitItem], ct);
            Assert.Single(rejected);
            Assert.False(rejected[0].Committed);
            Assert.Contains("304", rejected[0].RejectionReason ?? string.Empty, StringComparison.OrdinalIgnoreCase);

            Assert.Null(await catalog.FindObjectByDigestAsync(tenant, digest, ct));
            Assert.Equal(0, await catalog.CountObjectReferencesAsync(tenant, digest, ct));
            TaskQueryRecord? taskAfterReject = await frontier.QueryTaskAsync(taskId, ct);
            Assert.NotNull(taskAfterReject);
            Assert.NotEqual(TaskState.Succeeded, taskAfterReject!.State);

            // 2. When assets.object DOES exist -> ReusedFromNotModified = true commits cleanly and adds reference!
            await catalog.CommitObjectAndReferenceAsync(
                new AssetCommitRequest(
                    tenant,
                    digest,
                    "local",
                    "assets",
                    casKey,
                    payload.Length,
                    "application/octet-stream",
                    "https://cdn.example.invalid/deleted.bin",
                    "tenant:tenant-f304",
                    "\"v1\"",
                    run.RunId,
                    TaskId: null,
                    IdempotencyKey: "seed-existing-obj"),
                ct);

            IReadOnlyList<CommitItemResult> accepted = await frontier.CommitBatchAsync([commitItem], ct);
            Assert.Single(accepted);
            Assert.True(accepted[0].Committed);
            Assert.Equal(2, await catalog.CountObjectReferencesAsync(tenant, digest, ct));
            TaskQueryRecord? taskAfterCommit = await frontier.QueryTaskAsync(taskId, ct);
            Assert.Equal(TaskState.Succeeded, taskAfterCommit!.State);
        }
        finally
        {
            if (frontierDisp is not null)
            {
                await frontierDisp.DisposeAsync();
            }

            if (catalogDisp is not null)
            {
                await catalogDisp.DisposeAsync();
            }

            if (pgAdminConn is not null && pgDbName is not null)
            {
                NpgsqlConnection.ClearAllPools();
                await using NpgsqlConnection admin = new(pgAdminConn);
                await admin.OpenAsync(CancellationToken.None);
                await using NpgsqlCommand drop = new($"""DROP DATABASE IF EXISTS "{pgDbName}" WITH (FORCE);""", admin);
                await drop.ExecuteNonQueryAsync(CancellationToken.None);
            }

            SqliteConnection.ClearAllPools();
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }
}
