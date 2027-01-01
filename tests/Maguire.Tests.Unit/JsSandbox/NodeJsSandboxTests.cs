using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.JsSandbox.Node;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Unit.JsSandbox;

public sealed class NodeJsSandboxTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), $"maguire_js_tests_{Guid.NewGuid():N}");

    public NodeJsSandboxTests()
    {
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            // Ignore temp cleanup race.
        }
    }

    private static NodeJsSandbox CreateEnabledSandbox(int maxProcesses = 2, int maxTimeoutMs = 2000) =>
        new(new NodeJsSandboxOptions
        {
            Enabled = true,
            NodeExecutable = "node",
            MaxProcesses = maxProcesses,
            MaxTimeoutMs = maxTimeoutMs,
            MaxMemoryMb = 128,
            EnablePermissionFlag = true,
        });

    private string WriteBundle(string name, params (string FileName, string Content)[] files)
    {
        string dir = Path.Combine(_tempDir, name);
        Directory.CreateDirectory(dir);
        foreach ((string fileName, string content) in files)
        {
            string target = Path.Combine(dir, fileName);
            string? parent = Path.GetDirectoryName(target);
            if (!string.IsNullOrWhiteSpace(parent))
            {
                Directory.CreateDirectory(parent);
            }

            File.WriteAllText(target, content);
        }

        return dir;
    }

    [Fact]
    public async Task PureCommonJs_WithEnvShim_ExecutesAndReturnsDeterministicResult()
    {
        string bundleDir = WriteBundle(
            "pure-cjs",
            ("package.json", """{"type":"commonjs"}"""),
            ("env.js", """
                Object.defineProperty(globalThis, "navigator", {
                  value: { userAgent: "MaguireTest/1.0", platform: "MacIntel" },
                  configurable: true,
                  writable: true,
                });
                globalThis.window = { cryptoSeed: "seed-42" };
                """),
            ("sign.js", """
                const crypto = require("node:crypto");
                require("./env.js");
                module.exports.sign = function (input) {
                  const raw = `${input.path}|${input.ts}|${globalThis.window.cryptoSeed}|${globalThis.navigator.platform}`;
                  const digest = crypto.createHash("sha256").update(raw).digest("hex");
                  return { digest, ua: globalThis.navigator.userAgent };
                };
                """));

        await using NodeJsSandbox sandbox = CreateEnabledSandbox();
        Assert.Contains(JsSandboxCapabilities.NodeV1, sandbox.SupportedProfiles);

        SpiderVersionId ver = new("demo.js", "1.0.0", "sha256:test1");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "sign",
            bundleDir,
            Path.Combine(bundleDir, "sign.js"),
            "sign",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            1000,
            128,
            "sha256:bundle1")]);

        SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("tenant-a"), ver, Guid.NewGuid());
        JsonElement result = await client.EvaluateJsonAsync(
            "sign",
            JsonSerializer.SerializeToElement(new { path = "/items", ts = 1700000000 }),
            TestContext.Current.CancellationToken);

        Assert.Equal("MaguireTest/1.0", result.GetProperty("ua").GetString());
        Assert.Equal(64, result.GetProperty("digest").GetString()!.Length);
    }

    [Fact]
    public async Task EsmAsyncBundle_ExecutesViaDynamicImport()
    {
        string bundleDir = WriteBundle(
            "esm-async",
            ("index.mjs", """
                export async function compute(input) {
                  await Promise.resolve();
                  return { doubled: input.n * 2, secretVisible: process.env.MAGUIRE_TEST_SECRET ?? null };
                }
                """));

        Environment.SetEnvironmentVariable("MAGUIRE_TEST_SECRET", "super-secret-do-not-leak");
        try
        {
            await using NodeJsSandbox sandbox = CreateEnabledSandbox();
            SpiderVersionId ver = new("demo.esm", "1.0.0", "sha256:test2");
            sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
                "compute",
                bundleDir,
                Path.Combine(bundleDir, "index.mjs"),
                "compute",
                "esm",
                JsSandboxCapabilities.NodeV1,
                1000,
                128,
                "sha256:bundle2")]);

            SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("tenant-a"), ver, Guid.NewGuid());
            JsonElement res = await client.EvaluateJsonAsync(
                "compute",
                JsonSerializer.SerializeToElement(new { n = 21 }),
                TestContext.Current.CancellationToken);

            Assert.Equal(42, res.GetProperty("doubled").GetInt32());
            Assert.Equal(JsonValueKind.Null, res.GetProperty("secretVisible").ValueKind);
        }
        finally
        {
            Environment.SetEnvironmentVariable("MAGUIRE_TEST_SECRET", null);
        }
    }

    [Fact]
    public async Task InfiniteLoop_TimesOut_KillsChild_AndReleasesPoolSlot()
    {
        string hangDir = WriteBundle("hang", ("index.cjs", "module.exports.run = () => { while (true) {} };"));
        string okDir = WriteBundle("ok", ("index.cjs", "module.exports.run = (x) => ({ ok: true, v: x.v });"));

        await using NodeJsSandbox sandbox = CreateEnabledSandbox(maxProcesses: 1, maxTimeoutMs: 1000);
        SpiderVersionId ver = new("demo.hang", "1.0.0", "sha256:test3");
        sandbox.RegisterBundles(ver, [
            new JsBundleDescriptor("hang", hangDir, Path.Combine(hangDir, "index.cjs"), "run", "commonjs", JsSandboxCapabilities.NodeV1, 200, 128, "sha256:h"),
            new JsBundleDescriptor("ok", okDir, Path.Combine(okDir, "index.cjs"), "run", "commonjs", JsSandboxCapabilities.NodeV1, 1000, 128, "sha256:o"),
        ]);

        SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("tenant-a"), ver, Guid.NewGuid());
        JsSandboxException ex = await Assert.ThrowsAsync<JsSandboxException>(
            async () => await client.EvaluateJsonAsync(
                "hang",
                JsonSerializer.SerializeToElement(new { }),
                TestContext.Current.CancellationToken));
        Assert.Equal(JsSandboxErrorKind.Timeout, ex.ErrorKind);

        // Pool slot must be immediately usable after kill.
        JsonElement recovered = await client.EvaluateJsonAsync(
            "ok",
            JsonSerializer.SerializeToElement(new { v = 7 }),
            TestContext.Current.CancellationToken);
        Assert.True(recovered.GetProperty("ok").GetBoolean());
        Assert.Equal(7, recovered.GetProperty("v").GetInt32());
    }

    [Fact]
    public async Task PermissionModel_BlocksFileReadOutsideBundleRoot()
    {
        string secretFile = Path.Combine(_tempDir, "outside-secret.txt");
        File.WriteAllText(secretFile, "TOP_SECRET_VALUE");

        string bundleDir = WriteBundle(
            "fs-escape",
            ("index.cjs", """
                const fs = require("node:fs");
                module.exports.readOutside = (input) => ({ data: fs.readFileSync(input.path, "utf8") });
                """));

        await using NodeJsSandbox sandbox = CreateEnabledSandbox();
        SpiderVersionId ver = new("demo.perm", "1.0.0", "sha256:test4");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "escape",
            bundleDir,
            Path.Combine(bundleDir, "index.cjs"),
            "readOutside",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            1000,
            128,
            "sha256:e")]);

        SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("tenant-a"), ver, Guid.NewGuid());
        JsSandboxException ex = await Assert.ThrowsAsync<JsSandboxException>(
            async () => await client.EvaluateJsonAsync(
                "escape",
                JsonSerializer.SerializeToElement(new { path = secretFile }),
                TestContext.Current.CancellationToken));
        Assert.Equal(JsSandboxErrorKind.PermissionDenied, ex.ErrorKind);
    }

    [Fact]
    public async Task PoolSaturation_TryRentReturnsBusyImmediately()
    {
        string bundleDir = WriteBundle("slot", ("index.cjs", "module.exports.run = () => ({ ok: true });"));
        await using NodeJsSandbox sandbox = CreateEnabledSandbox(maxProcesses: 1);
        SpiderVersionId ver = new("demo.busy", "1.0.0", "sha256:test5");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "slot",
            bundleDir,
            Path.Combine(bundleDir, "index.cjs"),
            "run",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            1000,
            128,
            "sha256:s")]);

        CancellationToken ct = TestContext.Current.CancellationToken;
        JsRentResult first = await sandbox.TryRentAsync(new JsBundleKey(new TenantId("t"), ver, "slot"), ct);
        Assert.Equal(JsRentStatus.Ready, first.Status);
        Assert.NotNull(first.Lease);

        JsRentResult second = await sandbox.TryRentAsync(new JsBundleKey(new TenantId("t"), ver, "slot"), ct);
        Assert.Equal(JsRentStatus.Busy, second.Status);
        Assert.Null(second.Lease);
        Assert.NotNull(second.RetryAfter);

        await first.Lease!.DisposeAsync();

        JsRentResult third = await sandbox.TryRentAsync(new JsBundleKey(new TenantId("t"), ver, "slot"), ct);
        Assert.Equal(JsRentStatus.Ready, third.Status);
        await third.Lease!.DisposeAsync();
    }

    [Fact]
    public void ManifestV2_Validation_RejectsV1WithJsBundles_AndRejectsNodeModules()
    {
        string v1Json = """
            {
              "manifestVersion": 1,
              "packageId": "demo.bad",
              "version": "1.0.0",
              "sdkVersion": "1.0.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["run"] }],
              "requiredCapabilities": ["js.node.v1"]
            }
            """;
        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackageManifest.ParseAndValidate(System.Text.Encoding.UTF8.GetBytes(v1Json)));

        string v2Pkg = WriteBundle(
            "pkg-with-nm",
            ("js/sign/sign.js", "module.exports.sign = () => ({});"),
            ("js/sign/node_modules/evil/index.js", "module.exports = {};"));
        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackageJsValidator.EnsureNoNodeModules(v2Pkg));

        string validV2 = """
            {
              "manifestVersion": 2,
              "packageId": "demo.good",
              "version": "1.0.0",
              "sdkVersion": "1.0.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["run"] }],
              "requiredCapabilities": ["js.node.v1"],
              "jsBundles": [{
                "id": "sign",
                "root": "js/sign",
                "entry": "js/sign/sign.js",
                "export": "sign",
                "format": "commonjs"
              }]
            }
            """;
        SpiderPackageManifest parsed = SpiderPackageManifest.ParseAndValidate(System.Text.Encoding.UTF8.GetBytes(validV2));
        Assert.Equal(2, parsed.ManifestVersion);
        Assert.Single(parsed.JsBundles!);
        Assert.Equal("js/sign", parsed.JsBundles![0].Root);
    }

    [Fact]
    public async Task DisabledSandbox_ReportsEmptyCapabilities_AndUnavailable()
    {
        IJsSandbox sandbox = DisabledJsSandbox.Instance;
        Assert.Empty(sandbox.SupportedProfiles);
        JsRentResult rent = await sandbox.TryRentAsync(
            new JsBundleKey(new TenantId("t"), new SpiderVersionId("p", "1.0.0", "h"), "b"),
            TestContext.Current.CancellationToken);
        Assert.Equal(JsRentStatus.Unavailable, rent.Status);
    }

    [Fact]
    public async Task PoolContention_EightConcurrentCallsOnTwoSlots_AllSucceedWithoutPermanentFailure()
    {
        string bundleDir = WriteBundle(
            "contention",
            ("index.cjs", """
                module.exports.work = async (input) => {
                  await new Promise((r) => setTimeout(r, 40));
                  return { id: input.id, squared: input.id * input.id };
                };
                """));

        await using NodeJsSandbox sandbox = CreateEnabledSandbox(maxProcesses: 2, maxTimeoutMs: 4000);
        SpiderVersionId ver = new("demo.contention", "1.0.0", "sha256:c");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "work",
            bundleDir,
            Path.Combine(bundleDir, "index.cjs"),
            "work",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            2000,
            128,
            "sha256:wc")]);

        SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("tenant-a"), ver, Guid.NewGuid(), TestContext.Current.CancellationToken);
        Task<JsonElement>[] calls = Enumerable.Range(1, 8)
            .Select(i => client.EvaluateJsonAsync(
                "work",
                JsonSerializer.SerializeToElement(new { id = i })).AsTask())
            .ToArray();

        JsonElement[] results = await Task.WhenAll(calls);
        Assert.Equal(8, results.Length);
        for (int i = 0; i < 8; i++)
        {
            Assert.Equal(i + 1, results[i].GetProperty("id").GetInt32());
            Assert.Equal((i + 1) * (i + 1), results[i].GetProperty("squared").GetInt32());
        }
    }

    [Fact]
    public void ManifestV2_Validation_RejectsMissingCapabilities_Wildcard_RootOutsideJs_AndMissingSha256()
    {
        string emptyCaps = """
            {
              "manifestVersion": 2,
              "packageId": "demo.nocaps",
              "version": "1.0.0",
              "sdkVersion": "1.0.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["run"] }],
              "requiredCapabilities": [],
              "jsBundles": [{
                "id": "sign",
                "root": "js/sign",
                "entry": "js/sign/sign.js",
                "export": "sign",
                "format": "commonjs"
              }]
            }
            """;
        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackageManifest.ParseAndValidate(System.Text.Encoding.UTF8.GetBytes(emptyCaps)));

        string rootOutsideJs = """
            {
              "manifestVersion": 2,
              "packageId": "demo.badroot",
              "version": "1.0.0",
              "sdkVersion": "1.0.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["run"] }],
              "requiredCapabilities": ["js.node.v1"],
              "jsBundles": [{
                "id": "sign",
                "root": "assets/sign",
                "entry": "assets/sign/sign.js",
                "export": "sign",
                "format": "commonjs"
              }]
            }
            """;
        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackageManifest.ParseAndValidate(System.Text.Encoding.UTF8.GetBytes(rootOutsideJs)));

        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackagePathValidator.NormalizeAndValidateRelativePath("js/sign/*.js"));

        string pkgDir = WriteBundle(
            "pkg-no-sha",
            ("js/sign/sign.js", "module.exports.sign = () => ({ ok: true });"));
        SpiderPackageManifest manifestMissingSha = SpiderPackageManifest.ParseAndValidate(System.Text.Encoding.UTF8.GetBytes("""
            {
              "manifestVersion": 2,
              "packageId": "demo.nosha",
              "version": "1.0.0",
              "sdkVersion": "1.0.0",
              "entryAssembly": "Demo.dll",
              "entryType": "Demo.Reg",
              "spiders": [{ "id": "demo", "operations": ["run"] }],
              "requiredCapabilities": ["js.node.v1"],
              "jsBundles": [{
                "id": "sign",
                "root": "js/sign",
                "entry": "js/sign/sign.js",
                "export": "sign",
                "format": "commonjs"
              }]
            }
            """));
        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackageJsValidator.ValidateAndResolve(pkgDir, manifestMissingSha, verifyDeclaredHashes: true));
    }

    [Fact]
    public async Task LingeringIntervalTimer_ExitsPromptlyAfterValidResponse()
    {
        string bundleDir = WriteBundle(
            "lingering-timer",
            ("index.cjs", """
                module.exports.run = (input) => {
                  setInterval(() => {}, 10000);
                  return { ok: true, v: input.v };
                };
                """));

        await using NodeJsSandbox sandbox = CreateEnabledSandbox(maxProcesses: 1, maxTimeoutMs: 3000);
        SpiderVersionId ver = new("demo.timer", "1.0.0", "sha256:t");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "run",
            bundleDir,
            Path.Combine(bundleDir, "index.cjs"),
            "run",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            1500,
            128,
            "sha256:rt")]);

        SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("tenant-a"), ver, Guid.NewGuid());
        JsonElement result = await client.EvaluateJsonAsync(
            "run",
            JsonSerializer.SerializeToElement(new { v = 99 }),
            TestContext.Current.CancellationToken);

        Assert.True(result.GetProperty("ok").GetBoolean());
        Assert.Equal(99, result.GetProperty("v").GetInt32());
    }

    [Fact]
    public async Task EvictVersionAsync_BlocksNewRentsAndDrainsActiveInvocation()
    {
        string bundleDir = WriteBundle(
            "evict-race",
            ("index.cjs", """
                module.exports.run = async () => {
                  await new Promise((r) => setTimeout(r, 120));
                  return { drained: true };
                };
                """));

        await using NodeJsSandbox sandbox = CreateEnabledSandbox(maxProcesses: 2, maxTimeoutMs: 3000);
        SpiderVersionId ver = new("demo.evict", "1.0.0", "sha256:e");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "run",
            bundleDir,
            Path.Combine(bundleDir, "index.cjs"),
            "run",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            2000,
            128,
            "sha256:er")]);

        CancellationToken ct = TestContext.Current.CancellationToken;
        JsRentResult rented = await sandbox.TryRentAsync(new JsBundleKey(new TenantId("t"), ver, "run"), ct);
        Assert.Equal(JsRentStatus.Ready, rented.Status);

        Task<JsExecutionResult> evalTask = rented.Lease!.EvaluateAsync(Guid.NewGuid(), JsonSerializer.SerializeToElement(new { }), ct).AsTask();
        Task evictTask = sandbox.EvictVersionAsync(ver, ct).AsTask();

        // While evicting, new rents for the same version must be rejected immediately.
        JsRentResult second = await sandbox.TryRentAsync(new JsBundleKey(new TenantId("t"), ver, "run"), ct);
        Assert.Equal(JsRentStatus.Unsupported, second.Status);

        JsExecutionResult evalResult = await evalTask;
        Assert.True(evalResult.Value.GetProperty("drained").GetBoolean());
        await rented.Lease.DisposeAsync();
        await evictTask;
    }

    [Fact]
    public async Task SymlinkEntryEscapingBundleRoot_IsRejected()
    {
        string outsideDir = Path.Combine(_tempDir, "outside-js");
        Directory.CreateDirectory(outsideDir);
        string outsideFile = Path.Combine(outsideDir, "evil.cjs");
        File.WriteAllText(outsideFile, "module.exports.run = () => ({ hacked: true });");

        string bundleDir = WriteBundle("symlink-bundle");
        string linkPath = Path.Combine(bundleDir, "link.cjs");
        File.CreateSymbolicLink(linkPath, outsideFile);

        await using NodeJsSandbox sandbox = CreateEnabledSandbox();
        SpiderVersionId ver = new("demo.sym", "1.0.0", "sha256:sym");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "sym",
            bundleDir,
            linkPath,
            "run",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            1000,
            128,
            "sha256:sr")]);

        SandboxBackedSpiderJsClient client = new(sandbox, new TenantId("t"), ver, Guid.NewGuid());
        JsSandboxException ex = await Assert.ThrowsAsync<JsSandboxException>(
            async () => await client.EvaluateJsonAsync(
                "sym",
                JsonSerializer.SerializeToElement(new { }),
                TestContext.Current.CancellationToken));
        Assert.Equal(JsSandboxErrorKind.BundleError, ex.ErrorKind);
    }

    [Fact]
    public async Task WildcardAndBadProtocol_PathChecks_AreFailClosed()
    {
        Assert.Throws<SpiderPackageValidationException>(
            () => SpiderPackagePathValidator.NormalizeAndValidateRelativePath("js/wild/a?.js"));

        string bundleDir = WriteBundle("wild", ("index.cjs", "module.exports.run = () => ({ ok: true });"));
        await using NodeJsSandbox sandbox = CreateEnabledSandbox();
        SpiderVersionId ver = new("demo.wild", "1.0.0", "sha256:w");
        sandbox.RegisterBundles(ver, [new JsBundleDescriptor(
            "wild",
            bundleDir,
            Path.Combine(bundleDir, "index.cjs"),
            "run",
            "commonjs",
            JsSandboxCapabilities.NodeV1,
            1000,
            128,
            "sha256:wr")]);

        // Confirm sandbox runner probe rejected invalid Node executable cleanly (fail-closed capability advertisement).
        await using NodeJsSandbox badNode = new(new NodeJsSandboxOptions
        {
            Enabled = true,
            NodeExecutable = "/nonexistent/node-binary",
        });
        Assert.Empty(badNode.SupportedProfiles);

        // Confirm valid Node passes the Node >= 24 + --permission runner handshake probe.
        Assert.Contains(JsSandboxCapabilities.NodeV1, sandbox.SupportedProfiles);
    }

    [Fact]
    public void LegacySpiderContextConstructor_StillExistsForBinaryCompatibility()
    {
        Type[] legacyParams =
        [
            typeof(TenantId),
            typeof(SolutionId),
            typeof(SpiderId),
            typeof(SpiderVersionId),
            typeof(RunId),
            typeof(GlobalTaskId),
            typeof(AttemptEpoch),
            typeof(ISpiderClient),
            typeof(ISpiderSession),
            typeof(ISpiderAssetClient),
            typeof(string),
            typeof(string),
            typeof(Func<long>),
            typeof(CancellationToken),
            typeof(Func<string, bool>),
            typeof(Func<string, CancellationToken, ValueTask<string?>>),
        ];
        Assert.NotNull(typeof(SpiderContext).GetConstructor(legacyParams));
    }

    [Fact]
    public async Task MetricsSource_And_HostCapabilityProvider_ExposeExpectedValues()
    {
        await using NodeJsSandbox sandbox = CreateEnabledSandbox(maxProcesses: 3, maxTimeoutMs: 2500);
        JsSandboxPoolStats stats = sandbox.GetPoolStats();
        Assert.True(stats.Enabled);
        Assert.Equal(0, stats.ActiveProcesses);
        Assert.Equal(3, stats.MaxProcesses);
        Assert.Equal(2500, stats.MaxTimeoutMs);
        Assert.Contains(JsSandboxCapabilities.NodeV1, stats.SupportedProfiles);
        Assert.Equal("transport.playwright.v1", RuntimeCapabilityNames.PlaywrightV1);
    }
}
