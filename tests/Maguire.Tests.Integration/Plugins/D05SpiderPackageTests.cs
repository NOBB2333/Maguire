using System.IO.Compression;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Discovery;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Microsoft.Data.Sqlite;
using Xunit;

namespace Maguire.Tests.Integration.Plugins;

public sealed class D05SpiderPackageTests
{
    [Fact]
    public async Task External_Dotnet11_Spider_Csproj_Packs_Hashes_Identically_Installs_And_Executes_D05()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d05_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);
        (string adminConn, string dbName, string dbConn) = await DynamicPluginBuildHelper.CreateEphemeralPgDatabaseAsync("maguire_d05_pg", ct);

        try
        {
            string privLibDir = Path.Combine(tempRoot, "privlib");
            Directory.CreateDirectory(privLibDir);
            string privLibCsproj = Path.Combine(privLibDir, "PrivateBannerLib.csproj");
            await File.WriteAllTextAsync(privLibCsproj, """
                <Project Sdk="Microsoft.NET.Sdk">
                  <PropertyGroup>
                    <TargetFramework>net11.0</TargetFramework>
                    <LangVersion>15.0</LangVersion>
                    <ImplicitUsings>enable</ImplicitUsings>
                    <Nullable>enable</Nullable>
                    <DebugType>portable</DebugType>
                    <AssemblyVersion>1.0.0.0</AssemblyVersion>
                  </PropertyGroup>
                </Project>
                """, ct);
            await File.WriteAllTextAsync(Path.Combine(privLibDir, "BannerProvider.cs"), """
                namespace PrivateBanner;
                public static class BannerProvider
                {
                    public static string GetBanner() => "ext-banner-v1";
                }
                """, ct);
            (bool privOk, string privDiag) = await DynamicPluginBuildHelper.RunDotnetBuildAsync(privLibCsproj, noRestore: false, ct);
            Assert.True(privOk, privDiag);
            string privLibPath = Path.Combine(privLibDir, "bin", "Release", "net11.0", "PrivateBannerLib.dll");

            string spiderSource = """
                using Maguire.Sdk;
                using PrivateBanner;

                namespace ExtCatalog;

                public sealed record ExtInput(string Sku);
                public sealed record ExtOutput(string Sku, string Banner);

                [Spider("ext-catalog")]
                public sealed class ExtCatalogSpider : Spider
                {
                    [SpiderOperation("ext.query")]
                    public ValueTask<ExtOutput> QueryAsync(ExtInput input, SpiderContext ctx, CancellationToken ct) =>
                        ValueTask.FromResult(new ExtOutput(input.Sku, BannerProvider.GetBanner()));
                }
                """;

            string projectDir = Path.Combine(tempRoot, "ExtCatalog.Spider");
            (_, string outputDir) = await DynamicPluginBuildHelper.CreateAndBuildExternalDotnetProjectAsync(
                projectDir,
                "ExtCatalog.Spider",
                "ext.catalog",
                "1.0.0",
                "ext-catalog",
                "ext.query",
                spiderSource,
                privLibPath,
                ct: ct);

            Assert.True(File.Exists(Path.Combine(outputDir, "ExtCatalog.Spider.dll")));
            Assert.True(File.Exists(Path.Combine(outputDir, "ExtCatalog.Spider.pdb")));
            Assert.True(File.Exists(Path.Combine(outputDir, "ExtCatalog.Spider.deps.json")));
            Assert.True(File.Exists(Path.Combine(outputDir, "PrivateBannerLib.dll")));
            Assert.True(File.Exists(Path.Combine(outputDir, "spider.json")));
            Assert.True(File.Exists(Path.Combine(outputDir, "schemas", "config.json")));

            // Pack to .spider ZIP and verify identical canonical SHA-256 content hash for directory vs .spider archive
            string archivePath = Path.Combine(tempRoot, "dist", "ext.catalog-1.0.0.spider");
            SpiderPackagePackResult packResult = SpiderPackagePacker.PackDirectory(outputDir, archivePath);

            // Prepare clean directory view matching packer exclusions so directory vs archive hash matches byte-for-byte
            string dirHash = SpiderPackageHasher.ComputeDirectoryHash(outputDir);
            string zipHash = SpiderPackageHasher.ComputeArchiveHash(archivePath);
            Assert.Equal(dirHash, zipHash);
            Assert.Equal(packResult.ContentHash, zipHash);

            // Install & execute against PostgreSQL 16
            await using PostgresPluginRegistryStore pgStore = new(dbConn);
            await pgStore.InitializeAsync(ct);
            using CollectibleAlcPluginLoader pgLoader = new();
            AuthoritativePluginRegistry pgRegistry = new(pgStore, pgLoader);

            string pgPackagesRoot = Path.Combine(tempRoot, "pg-staged");
            PluginVersionRecord installedZip = await pgRegistry.InstallAndLoadArchiveAsync(
                archivePath,
                pgPackagesRoot,
                activate: true,
                ct: ct);
            Assert.Equal(PluginLifecycleState.Active, installedZip.State);
            Assert.True(installedZip.IsDefaultActive);

            // Idempotent re-registration of identical (packageId, version, contentHash) succeeds
            PluginVersionRecord idempotent = await pgRegistry.InstallAndLoadDirectoryAsync(
                outputDir,
                pgPackagesRoot,
                activate: false,
                ct: ct);
            Assert.Equal(installedZip.VersionId, idempotent.VersionId);

            // Execute operation through ISpiderPackageExecutor without modifying any framework assembly
            await using TestRuntimeStack stack = new([]);
            ISpiderPackageExecutor executor = pgLoader.CreatePackageExecutor(stack.Executor);
            SpiderExecutionResult execResult = await executor.ExecuteOperationAsync(
                new SpiderExecutionRequest(
                    new TenantId("t-1"),
                    new SolutionId("s-1"),
                    new SpiderId("ext-catalog"),
                    installedZip.VersionId,
                    new RunId(101),
                    new GlobalTaskId(201),
                    new AttemptEpoch(1),
                    new WorkerIdentity(new WorkerId("w-1"), 1),
                    "ext.query",
                    Encoding.UTF8.GetBytes("{\"sku\":\"SKU-99\"}"),
                    "local",
                    "public",
                    await stack.Sessions.GetOrCreateAsync(new TenantId("t-1"), "public", "sess-1", ct: ct),
                    ct),
                ct);

            Assert.NotNull(execResult.SerializedOutputUtf8Json);
            using JsonDocument outDoc = JsonDocument.Parse(execResult.SerializedOutputUtf8Json.Value);
            Assert.Equal("SKU-99", outDoc.RootElement.GetProperty("sku").GetString());
            Assert.Equal("ext-banner-v1", outDoc.RootElement.GetProperty("banner").GetString());

            // Verify PluginDirectoryWatcher discovers .spider archive on SQLite WAL while ignoring loose .dll files
            string sqliteDbPath = Path.Combine(tempRoot, "sqlite-watch.db");
            string sqliteConn = $"Data Source={sqliteDbPath};Mode=ReadWriteCreate;Cache=Shared";
            await using SqlitePluginRegistryStore sqliteStore = new(sqliteConn);
            await sqliteStore.InitializeAsync(ct);
            using CollectibleAlcPluginLoader sqliteLoader = new();
            AuthoritativePluginRegistry sqliteRegistry = new(sqliteStore, sqliteLoader);

            string watchDir = Path.Combine(tempRoot, "drop-in");
            Directory.CreateDirectory(watchDir);
            File.Copy(archivePath, Path.Combine(watchDir, "ext.catalog-1.0.0.spider"));
            File.WriteAllBytes(Path.Combine(watchDir, "arbitrary-loose.dll"), [0x4D, 0x5A, 0x00, 0x00]);

            string sqlitePackagesRoot = Path.Combine(tempRoot, "sqlite-staged");
            await using PluginDirectoryWatcher watcher = new(watchDir, sqlitePackagesRoot, sqliteRegistry);
            PluginDiscoveryReconcileResult reconcile = await watcher.ReconcileOnceAsync(ct);
            Assert.Equal(1, reconcile.DiscoveredCount);
            Assert.Equal(1, reconcile.InstalledCount);
            Assert.Equal(1, reconcile.SkippedLooseFilesCount);
            Assert.Empty(reconcile.Errors);

            PluginVersionRecord? sqliteRecord = await sqliteStore.GetVersionAsync(installedZip.VersionId, ct);
            Assert.NotNull(sqliteRecord);
            Assert.Equal(PluginLifecycleState.Loaded, sqliteRecord.State);
            Assert.False(sqliteRecord.IsDefaultActive);
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            await DynamicPluginBuildHelper.DropEphemeralPgDatabaseAsync(adminConn, dbName);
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
    public async Task Corrupt_ZipSlip_ZipBomb_WrongSdk_HalfWritten_DuplicateHashConflict_And_SpoofedManifest_Are_Rejected_D05()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_d05_neg_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string sqliteDbPath = Path.Combine(tempRoot, "neg.db");
            string sqliteConn = $"Data Source={sqliteDbPath};Mode=ReadWriteCreate;Cache=Shared";
            await using SqlitePluginRegistryStore store = new(sqliteConn);
            await store.InitializeAsync(ct);
            using CollectibleAlcPluginLoader loader = new();
            AuthoritativePluginRegistry registry = new(store, loader);
            SpiderPackageInstaller installer = new(registryStore: store);
            string stagedRoot = Path.Combine(tempRoot, "staged");

            // Baseline valid package v1
            string validSrcV1 = Path.Combine(tempRoot, "valid-v1");
            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                validSrcV1,
                "ValidPkgV1",
                "neg.pkg",
                "1.0.0",
                "neg-spider",
                "neg.op",
                """
                using Maguire.Sdk;
                namespace NegPkg;
                [Spider("neg-spider")]
                public sealed class NegSpider : Spider
                {
                    [SpiderOperation("neg.op")]
                    public ValueTask<string> ExecAsync(SpiderContext ctx, CancellationToken ct) => ValueTask.FromResult("v1");
                }
                """);

            string validArchive = Path.Combine(tempRoot, "valid-1.0.0.spider");
            SpiderPackagePacker.PackDirectory(validSrcV1, validArchive);
            await installer.InstallFromArchiveAsync(validArchive, stagedRoot, ct: ct);

            // 1. Same (packageId, version) with DIFFERENT content hash MUST be rejected with PluginDuplicateVersionException
            string modifiedV1 = Path.Combine(tempRoot, "modified-v1");
            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                modifiedV1,
                "ValidPkgV1",
                "neg.pkg",
                "1.0.0",
                "neg-spider",
                "neg.op",
                """
                using Maguire.Sdk;
                namespace NegPkg;
                [Spider("neg-spider")]
                public sealed class NegSpider : Spider
                {
                    [SpiderOperation("neg.op")]
                    public ValueTask<string> ExecAsync(SpiderContext ctx, CancellationToken ct) => ValueTask.FromResult("tampered-v1");
                }
                """);
            await Assert.ThrowsAsync<PluginDuplicateVersionException>(
                () => installer.InstallFromDirectoryAsync(modifiedV1, stagedRoot, ct: ct).AsTask());

            // 2. Zip-slip (../evil.dll) MUST be rejected
            string zipSlipArchive = Path.Combine(tempRoot, "zipslip.spider");
            using (FileStream fs = File.Create(zipSlipArchive))
            using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
            {
                ZipArchiveEntry e = zip.CreateEntry("../evil.dll");
                await using Stream s = e.Open();
                await s.WriteAsync("evil"u8.ToArray(), ct);
            }

            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => installer.InstallFromArchiveAsync(zipSlipArchive, stagedRoot, ct: ct).AsTask());

            // 3. Corrupt ZIP archive MUST be rejected
            string corruptZip = Path.Combine(tempRoot, "corrupt.spider");
            await File.WriteAllBytesAsync(corruptZip, "not-a-zip-archive"u8.ToArray(), ct);
            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => installer.InstallFromArchiveAsync(corruptZip, stagedRoot, ct: ct).AsTask());

            // 4. Zip-bomb / uncompressed byte limit exceeded MUST be rejected
            SpiderPackageInstaller tightInstaller = new(
                new SpiderPackageSecurityOptions { MaxUncompressedBytes = 1024, MaxEntryBytes = 512 });
            string bombArchive = Path.Combine(tempRoot, "bomb.spider");
            using (FileStream fs = File.Create(bombArchive))
            using (ZipArchive zip = new(fs, ZipArchiveMode.Create))
            {
                ZipArchiveEntry e = zip.CreateEntry("payload.bin");
                await using Stream s = e.Open();
                await s.WriteAsync(new byte[4096], ct);
            }

            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => tightInstaller.InstallFromArchiveAsync(bombArchive, stagedRoot, ct: ct).AsTask());

            // 5. Half-written .writing directory MUST be rejected
            string halfWrittenDir = Path.Combine(tempRoot, "half-written");
            Directory.CreateDirectory(halfWrittenDir);
            foreach (string f in Directory.EnumerateFiles(validSrcV1))
            {
                File.Copy(f, Path.Combine(halfWrittenDir, Path.GetFileName(f)));
            }

            await File.WriteAllTextAsync(Path.Combine(halfWrittenDir, ".writing"), "incomplete", ct);
            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => installer.InstallFromDirectoryAsync(halfWrittenDir, stagedRoot, ct: ct).AsTask());

            // 6. Incompatible sdkVersion MUST be rejected
            string wrongSdkDir = Path.Combine(tempRoot, "wrong-sdk");
            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                wrongSdkDir,
                "WrongSdkPkg",
                "wrong.sdk",
                "1.0.0",
                "wrong-spider",
                "wrong.op",
                """
                using Maguire.Sdk;
                namespace WrongSdk;
                [Spider("wrong-spider")]
                public sealed class WrongSdkSpider : Spider
                {
                    [SpiderOperation("wrong.op")]
                    public ValueTask<string> ExecAsync(SpiderContext ctx, CancellationToken ct) => ValueTask.FromResult("x");
                }
                """,
                sdkVersion: "99.0.0");
            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => installer.InstallFromDirectoryAsync(wrongSdkDir, stagedRoot, ct: ct).AsTask());

            // 7. Corrupt PE header DLL MUST be rejected
            string corruptDllDir = Path.Combine(tempRoot, "corrupt-pe");
            Directory.CreateDirectory(corruptDllDir);
            await File.WriteAllTextAsync(
                Path.Combine(corruptDllDir, "spider.json"),
                File.ReadAllText(Path.Combine(validSrcV1, "spider.json")).Replace("\"neg.pkg\"", "\"corrupt.pe\""),
                ct);
            await File.WriteAllBytesAsync(Path.Combine(corruptDllDir, "ValidPkgV1.dll"), [0xDE, 0xAD, 0xBE, 0xEF], ct);
            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => installer.InstallFromDirectoryAsync(corruptDllDir, stagedRoot, ct: ct).AsTask());

            // 8. Bundled Maguire.Abstractions.dll MUST be rejected
            string bundledFrameworkDir = Path.Combine(tempRoot, "bundled-fw");
            Directory.CreateDirectory(bundledFrameworkDir);
            foreach (string f in Directory.EnumerateFiles(validSrcV1))
            {
                File.Copy(f, Path.Combine(bundledFrameworkDir, Path.GetFileName(f)));
            }

            File.Copy(DynamicPluginBuildHelper.GetFrameworkAssemblyPaths().AbstractionsDll, Path.Combine(bundledFrameworkDir, "Maguire.Abstractions.dll"));
            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => installer.InstallFromDirectoryAsync(bundledFrameworkDir, stagedRoot, ct: ct).AsTask());

            // 9. Manifest claiming an operation absent from compiled ISpiderPackageRegistration MUST be rejected on load
            string spoofedDir = Path.Combine(tempRoot, "spoofed");
            DynamicPluginBuildHelper.CompileSpiderPluginRoslyn(
                spoofedDir,
                "SpoofedPkg",
                "spoofed.pkg",
                "1.0.0",
                "spoof-spider",
                "real.op",
                """
                using Maguire.Sdk;
                namespace Spoofed;
                [Spider("spoof-spider")]
                public sealed class SpoofSpider : Spider
                {
                    [SpiderOperation("real.op")]
                    public ValueTask<string> ExecAsync(SpiderContext ctx, CancellationToken ct) => ValueTask.FromResult("ok");
                }
                """);
            string spoofedManifestPath = Path.Combine(spoofedDir, "spider.json");
            string spoofedJson = (await File.ReadAllTextAsync(spoofedManifestPath, ct)).Replace("real.op", "fake.op");
            await File.WriteAllTextAsync(spoofedManifestPath, spoofedJson, ct);

            await Assert.ThrowsAsync<SpiderPackageValidationException>(
                () => registry.InstallAndLoadDirectoryAsync(spoofedDir, stagedRoot, ct: ct).AsTask());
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
}
