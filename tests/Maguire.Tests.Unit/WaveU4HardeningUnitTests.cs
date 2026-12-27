using System.Diagnostics;
using System.IO.Compression;
using System.Security.Cryptography;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Security;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Maguire.Tests.Unit;

public sealed class WaveU4HardeningUnitTests
{
    [Fact]
    public void ShardRouter_HrwCreateUniformManifest_ScaleOut_ZeroInterExistingShardChurn()
    {
        const int virtualBuckets = 4096;
        ShardRouteManifest m3 = ShardRouter.CreateUniformManifest(1, virtualBuckets, ["shard-a", "shard-b", "shard-c"]);
        ShardRouteManifest m4 = ShardRouter.CreateUniformManifest(2, virtualBuckets, ["shard-a", "shard-b", "shard-c", "shard-d"]);

        int movedToNewShard = 0;
        int interExistingChurn = 0;
        Dictionary<string, int> counts = new(StringComparer.Ordinal);

        for (int b = 0; b < virtualBuckets; b++)
        {
            string oldShard = m3.Buckets[b].ShardId;
            string newShard = m4.Buckets[b].ShardId;
            counts[newShard] = counts.GetValueOrDefault(newShard) + 1;

            if (!string.Equals(oldShard, newShard, StringComparison.Ordinal))
            {
                if (string.Equals(newShard, "shard-d", StringComparison.Ordinal))
                {
                    movedToNewShard++;
                }
                else
                {
                    interExistingChurn++;
                }
            }
        }

        // Strict HRW property: adding a shard MUST NEVER move buckets between pre-existing shards!
        Assert.Equal(0, interExistingChurn);
        // Expected ~1/4 of 4096 = 1024 buckets moved into shard-d (allow reasonable statistical bounds 850..1200).
        Assert.InRange(movedToNewShard, 850, 1200);
        Assert.All(counts.Values, c => Assert.InRange(c, 850, 1200));

        // Canonical shard ordering invariance: passing shuffled order yields byte-identical bucket assignments.
        ShardRouteManifest m4Shuffled = ShardRouter.CreateUniformManifest(2, virtualBuckets, ["shard-d", "shard-b", "shard-a", "shard-c"]);
        for (int b = 0; b < virtualBuckets; b++)
        {
            Assert.Equal(m4.Buckets[b].ShardId, m4Shuffled.Buckets[b].ShardId);
        }
    }

    [Fact]
    public async Task PlacementEngine_SharedReservationStore_PreventsMultiCoordinatorDoubleBooking()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryPlacementReservationStore sharedStore = new();
        PlacementEngine coord1 = new(sharedStore);
        PlacementEngine coord2 = new(sharedStore);

        SpiderVersionId ver = new("pkg.u4", "1.0.0", "sha256:u4");
        WorkerCapabilityProfile worker = new(
            new WorkerIdentity(new WorkerId("w-shared"), 1),
            "zone-a",
            new HashSet<string>(StringComparer.OrdinalIgnoreCase) { "http" },
            [ver],
            AvailableSlots: 3,
            AvailableMemoryBytes: 8L * 1024 * 1024 * 1024,
            AvailableDiskBytes: 64L * 1024 * 1024 * 1024,
            FailureRate: 0.0,
            LocalityScore: 0.9,
            WorkerState.Active,
            DateTimeOffset.UtcNow,
            TelemetrySequence: 1);

        HashSet<string> reqCaps = new(StringComparer.OrdinalIgnoreCase) { "http" };
        Task<PlacementReservation?>[] race = Enumerable.Range(0, 10)
            .Select(i => (i % 2 == 0 ? coord1 : coord2)
                .TryReserveAsync(
                    [worker],
                    new PlacementRequirement(ver, reqCaps, 1, 64 * 1024 * 1024, 128 * 1024 * 1024, $"key-{i}"),
                    TimeSpan.FromMinutes(1),
                    $"op-{i}",
                    ct)
                .AsTask())
            .ToArray();

        PlacementReservation?[] results = await Task.WhenAll(race);
        PlacementReservation[] granted = results.Where(static r => r is not null).Cast<PlacementReservation>().ToArray();
        Assert.Equal(3, granted.Length);

        // Idempotent replay with same operationId returns existing reservation without consuming extra slots.
        PlacementReservation? replay = await coord2.TryReserveAsync(
            [worker],
            new PlacementRequirement(ver, reqCaps, 1, 64 * 1024 * 1024, 128 * 1024 * 1024, "key-0"),
            TimeSpan.FromMinutes(1),
            "op-0",
            ct);
        if (results[0] is not null)
        {
            Assert.NotNull(replay);
            Assert.Equal(results[0]!.ReservationId, replay!.ReservationId);
        }

        // Release one slot -> next coordinator can now reserve 1 more slot.
        Assert.True(await coord1.ReleaseReservationAsync(granted[0].ReservationId, ct));
        PlacementReservation? afterRelease = await coord2.TryReserveAsync(
            [worker],
            new PlacementRequirement(ver, reqCaps, 1, 64 * 1024 * 1024, 128 * 1024 * 1024, "key-next"),
            TimeSpan.FromMinutes(1),
            "op-after-release",
            ct);
        Assert.NotNull(afterRelease);
    }

    [Fact]
    public async Task SpiderPackageInstaller_Rejects_DirectoryEntryZipBomb_UnixSymlink_RootEntry_ReservedName_And_CaseCollision()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_u4_pkgsec_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string packagesRoot = Path.Combine(tempRoot, "packages");

        try
        {
            SpiderPackageSecurityOptions strictOpts = new() { MaxEntryCount = 10 };
            SpiderPackageInstaller installer = new(strictOpts);

            // 1. Directory-entry ZIP bomb (> MaxEntryCount directory entries, 0 files)
            string dirBombZip = Path.Combine(tempRoot, "dir-bomb.spider");
            using (FileStream fs = File.Create(dirBombZip))
            using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
            {
                for (int i = 0; i < 15; i++)
                {
                    zip.CreateEntry($"d{i}/");
                }
            }
            await Assert.ThrowsAsync<SpiderPackageValidationException>(() =>
                installer.InstallFromArchiveAsync(dirBombZip, packagesRoot, ct: ct).AsTask());

            // 2. Unix symlink ZIP entry (ExternalAttributes upper 16 bits = 0xA1FF)
            string symlinkZip = Path.Combine(tempRoot, "symlink.spider");
            using (FileStream fs = File.Create(symlinkZip))
            using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
            {
                ZipArchiveEntry sym = zip.CreateEntry("link.dll");
                sym.ExternalAttributes = 0xA1FF << 16;
                using Stream s = sym.Open();
                s.Write("/etc/passwd"u8);
            }
            await Assert.ThrowsAsync<SpiderPackageValidationException>(() =>
                installer.InstallFromArchiveAsync(symlinkZip, packagesRoot, ct: ct).AsTask());

            // 3. Root "/" entry
            string rootZip = Path.Combine(tempRoot, "root.spider");
            using (FileStream fs = File.Create(rootZip))
            using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
            {
                zip.CreateEntry("/");
            }
            await Assert.ThrowsAsync<SpiderPackageValidationException>(() =>
                installer.InstallFromArchiveAsync(rootZip, packagesRoot, ct: ct).AsTask());

            // 4. Windows reserved device name (CON.txt, "CON .txt", NUL)
            foreach (string reservedEntry in new[] { "sub/CON.txt", "sub/CON .txt", "NUL" })
            {
                string reservedZip = Path.Combine(tempRoot, $"reserved-{Guid.NewGuid():N}.spider");
                using (FileStream fs = File.Create(reservedZip))
                using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
                {
                    ZipArchiveEntry e = zip.CreateEntry(reservedEntry);
                    using Stream s = e.Open();
                    s.Write("x"u8);
                }
                await Assert.ThrowsAsync<SpiderPackageValidationException>(() =>
                    installer.InstallFromArchiveAsync(reservedZip, packagesRoot, ct: ct).AsTask());
            }

            // 5. Case-collision entries (Spider.json vs spider.json)
            string collisionZip = Path.Combine(tempRoot, "collision.spider");
            using (FileStream fs = File.Create(collisionZip))
            using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
            {
                ZipArchiveEntry e1 = zip.CreateEntry("spider.json");
                using (Stream s1 = e1.Open()) { s1.Write("{}"u8); }
                ZipArchiveEntry e2 = zip.CreateEntry("Spider.json");
                using (Stream s2 = e2.Open()) { s2.Write("{}"u8); }
            }
            await Assert.ThrowsAsync<SpiderPackageValidationException>(() =>
                installer.InstallFromArchiveAsync(collisionZip, packagesRoot, ct: ct).AsTask());
        }
        finally
        {
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }

    [Fact]
    public async Task AesGcmTenantSecretVault_RequirePersistentMasterKey_FailsClosed_AndLogsWarningWhenEphemeral()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryTenantSecretStore store = new();

        string? savedEnv = Environment.GetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY");
        try
        {
            Environment.SetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY", null);

            // Fail-closed when RequirePersistentMasterKey is enabled without a key.
            Assert.Throws<InvalidOperationException>(() =>
                new AesGcmTenantSecretVault(store, masterKeyBase64: null, requirePersistentMasterKey: true));

            // Ephemeral dev mode warns clearly and sets IsEphemeralKey = true.
            CapturingLogger logger = new();
            AesGcmTenantSecretVault ephemeralVault = new(store, masterKeyBase64: null, requirePersistentMasterKey: false, logger);
            Assert.True(ephemeralVault.IsEphemeralKey);
            Assert.Contains(logger.Entries, static e => e.Level == LogLevel.Warning && e.Message.Contains("ephemeral", StringComparison.OrdinalIgnoreCase));

            // Explicit 256-bit key with InMemoryTenantSecretStore MUST STILL fail closed when RequirePersistentMasterKey is enabled!
            string validKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
            Assert.Throws<InvalidOperationException>(() =>
                new AesGcmTenantSecretVault(store, masterKeyBase64: validKey, requirePersistentMasterKey: true, logger));

            // Explicit 256-bit key with a durable ITenantSecretStore satisfies RequirePersistentMasterKey = true.
            DurableSecretStoreStub durableStore = new();
            AesGcmTenantSecretVault persistentVault = new(durableStore, masterKeyBase64: validKey, requirePersistentMasterKey: true, logger);
            Assert.False(persistentVault.IsEphemeralKey);
            await persistentVault.UpsertSecretAsync(new TenantId("t-sec"), "api-key", "super-secret-value", ct);
            Assert.Equal("super-secret-value", await persistentVault.ResolveSecretAsync(new TenantId("t-sec"), "api-key", ct));
        }
        finally
        {
            Environment.SetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY", savedEnv);
        }
    }

    [Fact]
    public void ShardRouter_CreateWeightedManifest_RejectsDuplicateTrimmedShardIds_U4_14()
    {
        Dictionary<string, double> dupes = new(StringComparer.Ordinal)
        {
            ["shard-a"] = 1.0,
            [" shard-a "] = 2.0,
        };
        Assert.Throws<ArgumentException>(() => ShardRouter.CreateWeightedManifest(1, 64, dupes));
    }

    [Fact]
    public async Task PlacementEngine_InMemoryBindChecksOperationOwnership_AndGuardsSyncWrappersForNonInMemoryStore_U4_09()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        InMemoryPlacementReservationStore memStore = new();
        WorkerIdentity w = new(new WorkerId("w-own"), 1);

        PlacementReservation? res = await memStore.TryReserveCapacityAsync(w, 4, 1, TimeSpan.FromMinutes(1), "op-owner", ct);
        Assert.NotNull(res);

        // Mismatched operationId MUST fail and MUST NOT bind or poison _reservationsByOperationId!
        Assert.Null(await memStore.BindReservationAsync(res!.ReservationId, "op-other", ct));
        Assert.Null(await memStore.GetReservationByOperationIdAsync("op-other", ct));

        PlacementReservation? bound = await memStore.BindReservationAsync(res.ReservationId, "op-owner", ct);
        Assert.NotNull(bound);
        Assert.True(bound!.IsBound);

        // Non-in-memory store MUST throw InvalidOperationException on synchronous wrapper methods.
        PlacementEngine externalEngine = new(new StubExternalReservationStore());
        SpiderVersionId ver = new("pkg.sync", "1.0.0", "sha256:sync");
        PlacementRequirement req = new(ver, new HashSet<string>(StringComparer.OrdinalIgnoreCase), 1, 1, 1, "k");

        Assert.Throws<InvalidOperationException>(() => externalEngine.FilterAndScore([], req));
        Assert.Throws<InvalidOperationException>(() => externalEngine.TryReserve([], req, TimeSpan.FromSeconds(5), "op"));
        Assert.Throws<InvalidOperationException>(() => externalEngine.BindReservation("res-1", "op"));
        Assert.Throws<InvalidOperationException>(() => externalEngine.ReleaseReservation("res-1"));
        Assert.Throws<InvalidOperationException>(() => externalEngine.SweepExpiredReservations());
    }

    [Fact]
    public async Task DevelopmentSessionManager_RejectsSymlinkedBuildOutput_EnforcesCaps_AndCleansStagingOnClose_U4_02_U4_05()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_u4_devmgr_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        string devRoot = Path.Combine(tempRoot, "dev-packages");
        string buildOut = Path.Combine(tempRoot, "build-out");
        string outsideDir = Path.Combine(tempRoot, "outside-secret");
        Directory.CreateDirectory(devRoot);
        Directory.CreateDirectory(buildOut);
        Directory.CreateDirectory(outsideDir);
        File.WriteAllText(Path.Combine(outsideDir, "secret.txt"), "top-secret");
        File.WriteAllText(Path.Combine(buildOut, "spider.json"), """{"packageId":"dev.p","version":"1.0.0","sdkVersion":"1.0.0","runtime":"managed","entryAssembly":"A.dll","entryType":"T","spiders":[{"id":"s","operations":["op"]}]}""");

        try
        {
            using CollectibleAlcPluginLoader loader = new();
            InMemoryDevStore devStore = new();
            DevelopmentSessionManager manager = new(
                devStore,
                loader,
                new SpiderPackageSecurityOptions { MaxEntryCount = 50 },
                maxGlobalActiveSessions: 3,
                maxActiveSessionsPerTenant: 2);

            // 1. Per-tenant & global session caps enforced cleanly
            DevelopmentSession s1 = manager.CreateSession(new DevelopmentSessionOptions { SessionId = "s1", PackageId = "dev.p", OwnerTenantId = new TenantId("tenant-a") });
            _ = manager.CreateSession(new DevelopmentSessionOptions { SessionId = "s2", PackageId = "dev.p", OwnerTenantId = new TenantId("tenant-a") });
            Assert.Throws<DevSessionQuotaExceededException>(() =>
                manager.CreateSession(new DevelopmentSessionOptions { SessionId = "s3", PackageId = "dev.p", OwnerTenantId = new TenantId("tenant-a") }));

            // Tenant B can take slot 3 (global cap=3), then slot 4 exceeds global cap!
            _ = manager.CreateSession(new DevelopmentSessionOptions { SessionId = "s3-b", PackageId = "dev.p", OwnerTenantId = new TenantId("tenant-b") });
            Assert.Throws<DevSessionQuotaExceededException>(() =>
                manager.CreateSession(new DevelopmentSessionOptions { SessionId = "s4-c", PackageId = "dev.p", OwnerTenantId = new TenantId("tenant-c") }));

            // 2. U4-02: Symlink / NTFS directory junction inside build output dir MUST be rejected!
            string linkPath = Path.Combine(buildOut, "linked-outside");
            CreateDirectoryLinkOrJunction(linkPath, outsideDir);

            await Assert.ThrowsAsync<SpiderPackageValidationException>(() =>
                manager.DeployBuildOutputAsync(s1, buildOut, devRoot, ct).AsTask());

            // 3. Staging directory cleanup on CloseSessionAsync
            string fakeSessionStage = Path.Combine(devRoot, s1.SessionId);
            Directory.CreateDirectory(fakeSessionStage);
            File.WriteAllText(Path.Combine(fakeSessionStage, "artifact.tmp"), "staged");
            s1.TrackStagingDirectory(fakeSessionStage);

            Assert.True(await manager.CloseSessionAsync(s1.SessionId, ct));
            Assert.True(s1.IsClosed);
            Assert.False(Directory.Exists(fakeSessionStage));
        }
        finally
        {
            try
            {
                string linkPath = Path.Combine(buildOut, "linked-outside");
                if (Directory.Exists(linkPath))
                {
                    Directory.Delete(linkPath, recursive: false);
                }
            }
            catch
            {
            }

            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }

    private static void CreateDirectoryLinkOrJunction(string linkPath, string targetDir)
    {
        if (!OperatingSystem.IsWindows())
        {
            Directory.CreateSymbolicLink(linkPath, targetDir);
            return;
        }

        // On Windows, NTFS directory junctions (mklink /J) work without elevation/Developer Mode and set FileAttributes.ReparsePoint.
        ProcessStartInfo psi = new("cmd.exe", $"/d /c mklink /J \"{linkPath}\" \"{targetDir}\"")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        using Process proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start cmd.exe for mklink /J.");
        proc.WaitForExit();
        if (proc.ExitCode != 0)
        {
            throw new InvalidOperationException($"mklink /J failed with exit code {proc.ExitCode}: {proc.StandardError.ReadToEnd()}");
        }
    }

    private sealed class DurableSecretStoreStub : ITenantSecretStore
    {
        private readonly Dictionary<(string TenantId, string SecretRef), EncryptedTenantSecretRecord> _records = new();

        public ValueTask UpsertEncryptedSecretAsync(EncryptedTenantSecretRecord record, CancellationToken ct = default)
        {
            _records[(record.TenantId.Value, record.SecretRef)] = record;
            return ValueTask.CompletedTask;
        }

        public ValueTask<EncryptedTenantSecretRecord?> GetEncryptedSecretAsync(TenantId tenantId, string secretRef, CancellationToken ct = default)
        {
            _records.TryGetValue((tenantId.Value, secretRef), out EncryptedTenantSecretRecord? record);
            return ValueTask.FromResult(record);
        }
    }

    private sealed class StubExternalReservationStore : IPlacementReservationStore
    {
        public ValueTask<PlacementReservation?> TryReserveCapacityAsync(WorkerIdentity worker, int workerAvailableSlots, int requestedSlots, TimeSpan reservationTtl, string operationId, CancellationToken ct = default) => ValueTask.FromResult<PlacementReservation?>(null);
        public ValueTask<PlacementReservation?> BindReservationAsync(string reservationId, string operationId, CancellationToken ct = default) => ValueTask.FromResult<PlacementReservation?>(null);
        public ValueTask<bool> ReleaseReservationAsync(string reservationId, CancellationToken ct = default) => ValueTask.FromResult(false);
        public ValueTask<int> SweepExpiredReservationsAsync(CancellationToken ct = default) => ValueTask.FromResult(0);
        public ValueTask<IReadOnlyDictionary<WorkerIdentity, int>> GetActiveReservedSlotsAsync(CancellationToken ct = default) => ValueTask.FromResult<IReadOnlyDictionary<WorkerIdentity, int>>(new Dictionary<WorkerIdentity, int>());
        public ValueTask<PlacementReservation?> GetReservationByOperationIdAsync(string operationId, CancellationToken ct = default) => ValueTask.FromResult<PlacementReservation?>(null);
    }

    private sealed class CapturingLogger : ILogger
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, formatter(state, exception)));
    }
}
