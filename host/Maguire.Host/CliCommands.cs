using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using System.Reflection;
using System.Security;
using System.Text;
using System.Text.RegularExpressions;
using System.Text.Json;
using System.Text.Json.Serialization;
using Maguire.Abstractions;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.JsSandbox.Node;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Observability;
using Maguire.Sdk;
using Maguire.Sdk.Client;

namespace Maguire.Host;

internal static partial class CliCommands
{
    private static readonly JsonSerializerOptions JsonOut = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    public static async Task<int> ExecuteAsync(string[] args)
    {
        if (args.Length == 0 ||
            args[0] is "--version" or "--info" or "-v")
        {
            Console.WriteLine($"{MaguireFrameworkVersion.ProductName} Host ({Hosting.MaguireHostingModule.ModuleName}, SDK generator={MaguireSdkInfo.GeneratorName})");
            return 0;
        }

        string cmd = args[0].ToLowerInvariant();
        string[] rest = args[1..];

        try
        {
            return cmd switch
            {
                "serve" => await RunServeAsync(rest).ConfigureAwait(false),
                "new" => RunNew(rest),
                "pack" => await RunPackAsync(rest).ConfigureAwait(false),
                "install" => await RunInstallAsync(rest).ConfigureAwait(false),
                "list" => await RunListAsync(rest).ConfigureAwait(false),
                "activate" => await RunPluginControlAsync("activate", rest).ConfigureAwait(false),
                "drain" => await RunPluginControlAsync("drain", rest).ConfigureAwait(false),
                "unload" => await RunPluginControlAsync("unload", rest).ConfigureAwait(false),
                "test" => await RunTestAsync(rest).ConfigureAwait(false),
                "dev" => await RunDevAsync(rest).ConfigureAwait(false),
                "run" => await RunCreateRunAsync(rest).ConfigureAwait(false),
                "status" => await RunStatusAsync(rest).ConfigureAwait(false),
                "pause" => await RunControlAsync("pause", rest).ConfigureAwait(false),
                "resume" => await RunControlAsync("resume", rest).ConfigureAwait(false),
                "cancel" => await RunControlAsync("cancel", rest).ConfigureAwait(false),
                "worker" => await RunWorkerAsync(rest).ConfigureAwait(false),
                "migrate" => await RunMigrateAsync(rest).ConfigureAwait(false),
                "doctor" => await RunDoctorAsync(rest).ConfigureAwait(false),
                _ when cmd.StartsWith("--", StringComparison.Ordinal) => await RunServeAsync(args).ConfigureAwait(false),
                _ => WriteError($"Unknown command '{args[0]}'."),
            };
        }
        catch (Exception ex)
        {
            return WriteError($"{ex.GetType().Name}: {LogRedactor.SanitizeException(ex, 512)}");
        }
    }

    private static Task<int> RunServeAsync(string[] args)
    {
        HostLaunchConfig config = HostConfigurationLoader.LoadLaunchConfig(args);

        using CancellationTokenSource cts = new();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };

        return HostWiring.RunServerAsync(config, cts.Token);
    }

    private static int RunNew(string[] args)
    {
        if (args.Length < 2 || !string.Equals(args[0], "spider", StringComparison.OrdinalIgnoreCase))
        {
            return WriteError("Usage: maguire new spider <name> [--output <dir>] [--package-id <id>] [--spider-id <id>]");
        }

        string rawName = args[1];
        ParsedArgs p = ParsedArgs.Parse(args[2..]);
        string safeProjectName = SanitizeTypeIdentifier(rawName);
        if (string.IsNullOrWhiteSpace(safeProjectName) || ObjectStoreKeyUtility.IsWindowsReservedSegment(safeProjectName))
        {
            return WriteError("Invalid spider project name.");
        }

        string outputDir = Path.GetFullPath(p.Get("output") ?? Path.Combine(Directory.GetCurrentDirectory(), safeProjectName));
        string packageId = p.Get("package-id") ?? rawName.Trim().ToLowerInvariant();
        string spiderId = p.Get("spider-id") ?? rawName.Trim().ToLowerInvariant();
        string version = p.Get("version") ?? "1.0.0";
        string sdkDir = Path.GetFullPath(p.Get("sdk-dir") ?? AppContext.BaseDirectory);

        string absDll = Path.Combine(sdkDir, "Maguire.Abstractions.dll");
        string sdkDll = Path.Combine(sdkDir, "Maguire.Sdk.dll");
        string genDll = ResolveGeneratorsDll(p.Get("generators-dll"), sdkDir);

        if (!File.Exists(absDll) || !File.Exists(sdkDll) || !File.Exists(genDll))
        {
            return WriteError($"Could not locate Maguire.Abstractions.dll / Maguire.Sdk.dll / Maguire.Generators.dll in '{sdkDir}'. Pass --sdk-dir <dir> or --generators-dll <path>.");
        }

        Directory.CreateDirectory(outputDir);
        Directory.CreateDirectory(Path.Combine(outputDir, "schemas"));
        Directory.CreateDirectory(Path.Combine(outputDir, "Properties"));

        string className = $"{safeProjectName}Spider";
        string nsName = $"{safeProjectName}.Spider";
        string csprojPath = Path.Combine(outputDir, $"{safeProjectName}.csproj");
        string entryType = $"Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_{SanitizeGeneratorAssemblyIdentifier(safeProjectName)}";

        string absDllXml = SecurityElement.Escape(absDll) ?? absDll;
        string sdkDllXml = SecurityElement.Escape(sdkDll) ?? sdkDll;
        string genDllXml = SecurityElement.Escape(genDll) ?? genDll;

        string csprojContent = $"""
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net11.0</TargetFramework>
                <LangVersion>15.0</LangVersion>
                <Nullable>enable</Nullable>
                <ImplicitUsings>enable</ImplicitUsings>
                <EnableDynamicLoading>true</EnableDynamicLoading>
              </PropertyGroup>

              <ItemGroup>
                <Reference Include="Maguire.Abstractions">
                  <HintPath>{absDllXml}</HintPath>
                  <Private>false</Private>
                </Reference>
                <Reference Include="Maguire.Sdk">
                  <HintPath>{sdkDllXml}</HintPath>
                  <Private>false</Private>
                </Reference>
                <Analyzer Include="{genDllXml}" />
              </ItemGroup>

              <ItemGroup>
                <None Update="spider.json" CopyToOutputDirectory="PreserveNewest" />
                <None Include="schemas\config.json" CopyToOutputDirectory="PreserveNewest" Link="schemas\config.json" />
              </ItemGroup>
            </Project>
            """;

        string spiderSource = $$"""
            using Maguire.Sdk;

            namespace {{nsName}};

            [Spider("{{spiderId}}")]
            public sealed class {{className}} : Maguire.Sdk.Spider
            {
                [SpiderOperation("ping", IsOpenApi = true)]
                public ValueTask<PingResult> PingAsync(PingInput input, SpiderContext context, CancellationToken ct) =>
                    ValueTask.FromResult(new PingResult(input.Message, DateTimeOffset.UtcNow));
            }

            public sealed record PingInput(string Message);
            public sealed record PingResult(string Message, DateTimeOffset UtcTimestamp);
            """;

        string manifestJson = JsonSerializer.Serialize(new SpiderPackageManifest
        {
            ManifestVersion = 1,
            PackageId = packageId,
            Version = version,
            SdkVersion = "1.0.0",
            Runtime = "managed",
            EntryAssembly = $"{safeProjectName}.dll",
            EntryType = entryType,
            Spiders = [new SpiderManifestEntry(spiderId, ["ping"])],
            Capabilities = ["http"],
            ConfigurationSchema = "schemas/config.json",
        }, JsonOut);

        string configSchema = """
            {
              "$schema": "https://json-schema.org/draft/2020-12/schema",
              "type": "object",
              "properties": {
                "baseUrl": { "type": "string" }
              }
            }
            """;

        string launchSettings = """
            {
              "profiles": {
                "Local": {
                  "commandName": "Project",
                  "environmentVariables": {
                    "DOTNET_ENVIRONMENT": "Development"
                  }
                }
              }
            }
            """;

        File.WriteAllText(csprojPath, csprojContent);
        File.WriteAllText(Path.Combine(outputDir, $"{className}.cs"), spiderSource);
        File.WriteAllText(Path.Combine(outputDir, "spider.json"), manifestJson);
        File.WriteAllText(Path.Combine(outputDir, "schemas", "config.json"), configSchema);
        File.WriteAllText(Path.Combine(outputDir, "Properties", "launchSettings.json"), launchSettings);

        return WriteJson(new
        {
            ok = true,
            projectPath = csprojPath,
            outputDirectory = outputDir,
            packageId,
            spiderId,
            version,
            entryType,
        });
    }

    private static async Task<int> RunPackAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? projectPath = p.Get("project") ?? p.Positional.FirstOrDefault();
        if (string.IsNullOrWhiteSpace(projectPath))
        {
            return WriteError("Usage: maguire pack --project <csproj> [--configuration Release] [--output <dir>]");
        }

        string fullProject = Path.GetFullPath(projectPath);
        if (!File.Exists(fullProject))
        {
            return WriteError($"Project file '{fullProject}' does not exist.");
        }

        string configuration = (p.Get("configuration") ?? "Release").Trim();
        if (!IsValidConfigurationSegment(configuration))
        {
            return WriteError($"Invalid --configuration value '{configuration}'. Must be a safe single segment matching [A-Za-z0-9._-].");
        }

        string projectDir = Path.GetDirectoryName(fullProject)!;
        (int exitCode, string stdout, string stderr) = await RunProcessAsync(
            "dotnet",
            ["build", fullProject, "-c", configuration, "--nologo"],
            projectDir).ConfigureAwait(false);

        if (exitCode != 0)
        {
            return WriteError($"dotnet build failed (exit {exitCode}): {stdout}\n{stderr}");
        }

        string? resolvedTargetDir = await TryResolveMsBuildTargetDirAsync(fullProject, configuration, projectDir).ConfigureAwait(false);
        string binDir = !string.IsNullOrWhiteSpace(resolvedTargetDir) && Directory.Exists(resolvedTargetDir)
            ? Path.GetFullPath(resolvedTargetDir)
            : Path.Combine(projectDir, "bin", configuration, "net11.0");
        if (!Directory.Exists(binDir))
        {
            return WriteError($"Expected compiled output directory '{binDir}' not found.");
        }

        string manifestPath = Path.Combine(binDir, "spider.json");
        if (!File.Exists(manifestPath))
        {
            string projectManifest = Path.Combine(projectDir, "spider.json");
            if (!File.Exists(projectManifest))
            {
                return WriteError("spider.json not found in build output or project directory.");
            }

            File.Copy(projectManifest, manifestPath, overwrite: true);
        }

        string projectSchemasDir = Path.Combine(projectDir, "schemas");
        if (Directory.Exists(projectSchemasDir))
        {
            string binSchemasDir = Path.Combine(binDir, "schemas");
            Directory.CreateDirectory(binSchemasDir);
            foreach (string file in Directory.GetFiles(projectSchemasDir, "*", SearchOption.AllDirectories))
            {
                string rel = Path.GetRelativePath(projectSchemasDir, file);
                string dst = Path.Combine(binSchemasDir, rel);
                string? dstDir = Path.GetDirectoryName(dst);
                if (!string.IsNullOrWhiteSpace(dstDir))
                {
                    Directory.CreateDirectory(dstDir);
                }

                File.Copy(file, dst, overwrite: true);
            }
        }

        string projectJsDir = Path.Combine(projectDir, "js");
        string binJsDir = Path.Combine(binDir, "js");
        if (Directory.Exists(projectJsDir))
        {
            if (File.GetAttributes(projectJsDir).HasFlag(FileAttributes.ReparsePoint))
            {
                return WriteError("Refusing to pack symlinked 'js/' directory.");
            }

            string fullProjectJs = Path.GetFullPath(projectJsDir);
            string fullBinJs = Path.GetFullPath(binJsDir);
            string projPrefix = fullProjectJs.EndsWith(Path.DirectorySeparatorChar) ? fullProjectJs : fullProjectJs + Path.DirectorySeparatorChar;
            string binPrefix = fullBinJs.EndsWith(Path.DirectorySeparatorChar) ? fullBinJs : fullBinJs + Path.DirectorySeparatorChar;
            bool sameDir = string.Equals(fullProjectJs.TrimEnd(Path.DirectorySeparatorChar), fullBinJs.TrimEnd(Path.DirectorySeparatorChar), StringComparison.OrdinalIgnoreCase);
            bool overlapping = sameDir || fullBinJs.StartsWith(projPrefix, StringComparison.OrdinalIgnoreCase) || fullProjectJs.StartsWith(binPrefix, StringComparison.OrdinalIgnoreCase);

            // Validate symlinks before touching or packing any JS directory.
            Stack<string> pendingScan = new();
            pendingScan.Push(fullProjectJs);
            while (pendingScan.Count > 0)
            {
                string currentDir = pendingScan.Pop();
                foreach (string subDir in Directory.EnumerateDirectories(currentDir))
                {
                    string dirName = Path.GetFileName(subDir);
                    if (string.Equals(dirName, "node_modules", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (File.GetAttributes(subDir).HasFlag(FileAttributes.ReparsePoint))
                    {
                        return WriteError($"Refusing to pack symlinked directory '{subDir}' under 'js/'.");
                    }

                    pendingScan.Push(subDir);
                }

                foreach (string file in Directory.EnumerateFiles(currentDir))
                {
                    if (File.GetAttributes(file).HasFlag(FileAttributes.ReparsePoint))
                    {
                        return WriteError($"Refusing to pack symlinked file '{file}' under 'js/'.");
                    }
                }
            }

            if (!overlapping)
            {
                if (Directory.Exists(fullBinJs))
                {
                    Directory.Delete(fullBinJs, recursive: true);
                }

                Directory.CreateDirectory(fullBinJs);
                Stack<string> pendingCopy = new();
                pendingCopy.Push(fullProjectJs);
                while (pendingCopy.Count > 0)
                {
                    string currentDir = pendingCopy.Pop();
                    foreach (string subDir in Directory.EnumerateDirectories(currentDir))
                    {
                        string dirName = Path.GetFileName(subDir);
                        if (string.Equals(dirName, "node_modules", StringComparison.OrdinalIgnoreCase))
                        {
                            continue;
                        }

                        pendingCopy.Push(subDir);
                    }

                    foreach (string file in Directory.EnumerateFiles(currentDir))
                    {
                        string rel = Path.GetRelativePath(fullProjectJs, file);
                        string dst = Path.Combine(fullBinJs, rel);
                        string? dstDir = Path.GetDirectoryName(dst);
                        if (!string.IsNullOrWhiteSpace(dstDir))
                        {
                            Directory.CreateDirectory(dstDir);
                        }

                        File.Copy(file, dst, overwrite: true);
                    }
                }
            }
            else if (!sameDir)
            {
                return WriteError($"Refusing to copy overlapping JS directories ('{fullProjectJs}' vs '{fullBinJs}').");
            }
        }

        SpiderPackageManifest manifest = SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(manifestPath));
        string outDir = Path.GetFullPath(p.Get("output") ?? Path.Combine(projectDir, "dist"));
        Directory.CreateDirectory(outDir);
        if (manifest.PackageId.Contains('/') || manifest.PackageId.Contains('\\') || manifest.PackageId.Contains("..", StringComparison.Ordinal) ||
            manifest.Version.Contains('/') || manifest.Version.Contains('\\') || manifest.Version.Contains("..", StringComparison.Ordinal))
        {
            return WriteError($"Unsafe packageId '{manifest.PackageId}' or version '{manifest.Version}' for output archive path.");
        }

        string archivePath = Path.GetFullPath(Path.Combine(outDir, $"{manifest.PackageId}-{manifest.Version}.spider"));
        string outPrefix = outDir.EndsWith(Path.DirectorySeparatorChar) ? outDir : outDir + Path.DirectorySeparatorChar;
        if (!archivePath.StartsWith(outPrefix, StringComparison.Ordinal))
        {
            return WriteError($"Resolved archive path '{archivePath}' escapes output directory '{outDir}'.");
        }

        SpiderPackagePackResult packed = SpiderPackagePacker.PackDirectory(binDir, archivePath);
        return WriteJson(new
        {
            ok = true,
            packageId = packed.Manifest.PackageId,
            version = packed.Manifest.Version,
            contentHash = packed.ContentHash,
            archivePath = packed.OutputArchivePath,
            entryCount = packed.EntryCount,
            totalUncompressedBytes = packed.TotalUncompressedBytes,
        });
    }

    private static async Task<int> RunInstallAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? source = p.Get("source") ?? p.Positional.FirstOrDefault();
        if (string.IsNullOrWhiteSpace(source))
        {
            return WriteError("Usage: maguire install <dir-or-spider> [--packages-root <dir>] [--activate]");
        }

        bool activate = p.Has("activate");
        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using HttpClient http = CreateApiHttpClient(apiUrl, p.Get("token"));
            using StringContent content = new(
                JsonSerializer.Serialize(new { sourcePath = Path.GetFullPath(source), activate }, JsonOut),
                Encoding.UTF8,
                "application/json");
            using HttpResponseMessage resp = await http.PostAsync("/v1/spiders", content).ConfigureAwait(false);
            return await ForwardHttpJsonResponseAsync(resp).ConfigureAwait(false);
        }

        string packagesRoot = p.Get("packages-root") ?? Path.Combine(Path.GetTempPath(), "maguire_packages");
        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);

        using CollectibleAlcPluginLoader loader = new();
        AuthoritativePluginRegistry registry = new(scope.PluginStore, loader);
        PluginVersionRecord installed = await registry.InstallAndLoadAsync(
            Path.GetFullPath(source),
            packagesRoot,
            activate: activate).ConfigureAwait(false);

        return WriteJson(new
        {
            ok = true,
            packageId = installed.VersionId.PackageId,
            version = installed.VersionId.Version,
            contentHash = installed.VersionId.ContentHash,
            state = installed.State.ToString(),
            isDefaultActive = installed.IsDefaultActive,
            spiderIds = installed.SpiderIds.Select(static s => s.Value).ToArray(),
        });
    }

    private static async Task<int> RunListAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using HttpClient http = CreateApiHttpClient(apiUrl, p.Get("token"));
            using HttpResponseMessage resp = await http.GetAsync("/v1/spiders").ConfigureAwait(false);
            return await ForwardHttpJsonResponseAsync(resp).ConfigureAwait(false);
        }

        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
        IReadOnlyList<PluginVersionRecord> list = await scope.PluginStore.ListVersionsAsync().ConfigureAwait(false);
        return WriteJson(new
        {
            ok = true,
            items = list.Select(static r => new
            {
                packageId = r.VersionId.PackageId,
                version = r.VersionId.Version,
                contentHash = r.VersionId.ContentHash,
                state = r.State.ToString(),
                isDefaultActive = r.IsDefaultActive,
                spiderIds = r.SpiderIds.Select(static s => s.Value).ToArray(),
            }).ToArray(),
        });
    }

    private static async Task<int> RunPluginControlAsync(string action, string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? id = p.Get("id") ?? p.Get("spider") ?? p.Get("package") ?? p.Positional.FirstOrDefault();
        string? version = p.Get("version");
        if (string.IsNullOrWhiteSpace(id) || string.IsNullOrWhiteSpace(version))
        {
            return WriteError($"Usage: maguire {action} <packageOrSpiderId> --version <version>");
        }

        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using HttpClient http = CreateApiHttpClient(apiUrl, p.Get("token"));
            using StringContent body = new("{}", Encoding.UTF8, "application/json");
            using HttpResponseMessage resp = await http.PostAsync(
                $"/v1/spiders/{Uri.EscapeDataString(id)}/versions/{Uri.EscapeDataString(version)}/{action}",
                body).ConfigureAwait(false);
            return await ForwardHttpJsonResponseAsync(resp).ConfigureAwait(false);
        }

        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
        IReadOnlyList<PluginVersionRecord> all = await scope.PluginStore.ListVersionsAsync().ConfigureAwait(false);
        PluginVersionRecord? match = all.FirstOrDefault(r =>
            (string.Equals(r.VersionId.PackageId, id, StringComparison.Ordinal) ||
             r.SpiderIds.Any(s => string.Equals(s.Value, id, StringComparison.Ordinal))) &&
            string.Equals(r.VersionId.Version, version, StringComparison.Ordinal));

        if (match is null)
        {
            return WriteError($"Plugin version '{id}@{version}' not found.");
        }

        using CollectibleAlcPluginLoader loader = new();
        AuthoritativePluginRegistry registry = new(scope.PluginStore, loader);
        PluginVersionRecord updated = action switch
        {
            "activate" => await registry.ActivateVersionAsync(match.VersionId).ConfigureAwait(false),
            "drain" => await scope.PluginStore.TransitionStateAsync(match.VersionId, PluginLifecycleState.Draining).ConfigureAwait(false),
            "unload" => await registry.UnloadAsync(match.VersionId).ConfigureAwait(false),
            _ => throw new InvalidOperationException($"Unknown action '{action}'."),
        };

        return WriteJson(new
        {
            ok = true,
            packageId = updated.VersionId.PackageId,
            version = updated.VersionId.Version,
            state = updated.State.ToString(),
            isDefaultActive = updated.IsDefaultActive,
        });
    }

    private static async Task<int> RunTestAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? spiderId = p.Get("spider");
        string? operation = p.Get("operation");
        string? packageSource = p.Get("package");
        if (string.IsNullOrWhiteSpace(spiderId) || string.IsNullOrWhiteSpace(operation))
        {
            return WriteError("Usage: maguire test --spider <id> --operation <op> --package <dir-or-spider> [--input <json-or-file>]");
        }

        string rawInput = "{}";
        string? inputArg = p.Get("input");
        if (!string.IsNullOrWhiteSpace(inputArg))
        {
            rawInput = File.Exists(inputArg) ? await File.ReadAllTextAsync(inputArg).ConfigureAwait(false) : inputArg;
        }

        if (string.IsNullOrWhiteSpace(packageSource))
        {
            return WriteError("--package <dir-or-spider> is required for maguire test.");
        }

        await using IJsSandbox devJsSandbox = p.GetBool("enable-js-sandbox")
            ? new NodeJsSandbox(new NodeJsSandboxOptions { Enabled = true })
            : DisabledJsSandbox.Instance;
        await using SpiderDevHost devHost = SpiderDevHost.CreateEmbedded(new SpiderDevHostOptions
        {
            AllowedLoopbackAuthorities = p.GetMany("allow-loopback"),
            JsSandbox = devJsSandbox,
        });

        string sourceFull = Path.GetFullPath(packageSource);
        string buildDirToDeploy = sourceFull;
        string? tempExtractDir = null;
        try
        {
            if (File.Exists(sourceFull))
            {
                tempExtractDir = Path.Combine(Path.GetTempPath(), $"maguire_test_pkg_{Guid.NewGuid():N}");
                Directory.CreateDirectory(tempExtractDir);
                SpiderPackageInstaller safeInstaller = new();
                InstalledSpiderPackage extracted = await safeInstaller
                    .InstallFromArchiveAsync(sourceFull, tempExtractDir)
                    .ConfigureAwait(false);
                buildDirToDeploy = extracted.StagedDirectoryPath;
            }

            await devHost.DeployBuildOutputAsync(buildDirToDeploy).ConfigureAwait(false);
            DevInvocationTrace trace = await devHost.InvokeOperationUtf8Async(
                new SpiderId(spiderId),
                operation,
                Encoding.UTF8.GetBytes(rawInput)).ConfigureAwait(false);

            JsonElement? parsedOutput = null;
            if (trace.OutputUtf8Json.HasValue && trace.OutputUtf8Json.Value.Length > 0)
            {
                using JsonDocument doc = JsonDocument.Parse(trace.OutputUtf8Json.Value);
                parsedOutput = doc.RootElement.Clone();
            }

            bool ok = trace.Outcome == AttemptOutcomeKind.Succeeded;
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                ok,
                versionId = trace.VersionId.ToString(),
                runId = trace.RunId.ToString(),
                taskId = trace.TaskId.ToString(),
                outcome = trace.Outcome.ToString(),
                requests = trace.Requests,
                derivedChildTasks = trace.DerivedChildTasks.Select(static c => new
                {
                    kind = c.Kind.ToString(),
                    targetName = c.TargetName,
                    businessKey = c.BusinessKey,
                }).ToArray(),
                resultsCount = trace.Results.Count,
                output = parsedOutput,
                errorCategory = trace.ErrorCategory,
                errorMessage = trace.ErrorMessage,
            }, JsonOut));
            return ok ? 0 : 1;
        }
        finally
        {
            if (tempExtractDir is not null && Directory.Exists(tempExtractDir))
            {
                try
                {
                    Directory.Delete(tempExtractDir, recursive: true);
                }
                catch
                {
                }
            }
        }
    }

    private static async Task<int> RunDevAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? projectPath = p.Get("project") ?? p.Positional.FirstOrDefault();
        if (string.IsNullOrWhiteSpace(projectPath))
        {
            return WriteError("Usage: maguire dev --project <csproj> [--once] [--watch] [--spider <id> --operation <op> --input <json>]");
        }

        string fullProject = Path.GetFullPath(projectPath);
        await using IJsSandbox devJsSandbox = p.GetBool("enable-js-sandbox")
            ? new NodeJsSandbox(new NodeJsSandboxOptions { Enabled = true })
            : DisabledJsSandbox.Instance;
        await using SpiderDevHost devHost = SpiderDevHost.CreateEmbedded(new SpiderDevHostOptions
        {
            AllowedLoopbackAuthorities = p.GetMany("allow-loopback"),
            JsSandbox = devJsSandbox,
        });

        await using IncrementalWatchReloader reloader = new(fullProject, devHost);
        DevReloadResult initial = await reloader.TriggerReloadAsync().ConfigureAwait(false);
        if (!initial.Succeeded)
        {
            return WriteError($"Dev build failed: {initial.Diagnostics}");
        }

        string? spiderId = p.Get("spider");
        string? operation = p.Get("operation");
        if (!string.IsNullOrWhiteSpace(spiderId) && !string.IsNullOrWhiteSpace(operation))
        {
            string rawInput = p.Get("input") ?? "{}";
            if (File.Exists(rawInput))
            {
                rawInput = await File.ReadAllTextAsync(rawInput).ConfigureAwait(false);
            }

            DevInvocationTrace trace = await devHost.InvokeOperationUtf8Async(
                new SpiderId(spiderId),
                operation,
                Encoding.UTF8.GetBytes(rawInput)).ConfigureAwait(false);

            JsonElement? output = null;
            if (trace.OutputUtf8Json.HasValue && trace.OutputUtf8Json.Value.Length > 0)
            {
                using JsonDocument doc = JsonDocument.Parse(trace.OutputUtf8Json.Value);
                output = doc.RootElement.Clone();
            }

            bool devOk = trace.Outcome == AttemptOutcomeKind.Succeeded;
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                ok = devOk,
                versionId = initial.ActiveVersion.ToString(),
                compileMs = initial.CompileMs,
                syncStageMs = initial.SyncStageMs,
                loadVerifyMs = initial.LoadVerifyMs,
                outcome = trace.Outcome.ToString(),
                output,
            }, JsonOut));
            return devOk ? 0 : 1;
        }

        if (!p.Has("watch") || p.Has("once"))
        {
            return WriteJson(new
            {
                ok = true,
                versionId = initial.ActiveVersion.ToString(),
                compileMs = initial.CompileMs,
                syncStageMs = initial.SyncStageMs,
                loadVerifyMs = initial.LoadVerifyMs,
            });
        }

        using CancellationTokenSource cts = new();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            cts.Cancel();
        };
        reloader.StartWatching();
        try
        {
            await Task.Delay(Timeout.Infinite, cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }
        return 0;
    }

    private static async Task<int> RunCreateRunAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? spiderId = p.Get("spider");
        if (string.IsNullOrWhiteSpace(spiderId))
        {
            return WriteError("Usage: maguire run --spider <id> [--api <url> --token <token>] [--seal]");
        }

        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using RemoteMaguireClient client = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(apiUrl, UriKind.Absolute),
                BearerToken = p.Get("token"),
            });
            RemoteRunRecord run = await client.CreateRunAsync(spiderId, p.Has("seal"), p.Get("solution")).ConfigureAwait(false);
            return WriteJson(new { ok = true, run });
        }

        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
        PluginVersionRecord? version = await scope.PluginStore.ResolveDefaultVersionAsync(new SpiderId(spiderId)).ConfigureAwait(false);
        if (version is null)
        {
            return WriteError($"No active default version found for spider '{spiderId}'.");
        }

        RunRecord created = await scope.RunStore.CreateRunAsync(new CreateRunRequest(
            new TenantId(p.Get("tenant") ?? "default"),
            new SolutionId(p.Get("solution") ?? "default"),
            new SpiderId(spiderId),
            version.VersionId,
            IsInputSealed: p.Has("seal"),
            InitialState: RunState.Running)).ConfigureAwait(false);

        return WriteJson(new
        {
            ok = true,
            runId = created.RunId.ToString(),
            state = created.State.ToString(),
            spiderVersion = created.SpiderVersion.ToString(),
        });
    }

    private static async Task<int> RunStatusAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? rawRun = p.Get("run") ?? p.Positional.FirstOrDefault();
        if (!RunId.TryParse(rawRun, CultureInfo.InvariantCulture, out RunId runId))
        {
            return WriteError("Usage: maguire status --run <runId>");
        }

        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using RemoteMaguireClient client = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(apiUrl, UriKind.Absolute),
                BearerToken = p.Get("token"),
            });
            RunProgressSnapshot? progress = await client.GetRunProgressAsync(runId).ConfigureAwait(false);
            return progress is null ? WriteError($"Run {runId} not found.") : WriteJson(new { ok = true, progress });
        }

        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
        RunProgressSnapshot? localProgress = await scope.FrontierStore.GetRunProgressAsync(runId).ConfigureAwait(false);
        return localProgress is null ? WriteError($"Run {runId} not found.") : WriteJson(new { ok = true, progress = localProgress });
    }

    private static async Task<int> RunControlAsync(string action, string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        string? rawRun = p.Get("run") ?? p.Positional.FirstOrDefault();
        if (!RunId.TryParse(rawRun, CultureInfo.InvariantCulture, out RunId runId))
        {
            return WriteError($"Usage: maguire {action} --run <runId> [--expected-revision <rev>]");
        }

        long? expRevVal = p.GetLong("expected-revision");
        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using RemoteMaguireClient client = new(new RemoteMaguireClientOptions
            {
                BaseAddress = new Uri(apiUrl, UriKind.Absolute),
                BearerToken = p.Get("token"),
            });

            JsonElement result = action switch
            {
                "pause" => await client.PauseRunAsync(
                    runId,
                    string.Equals(p.Get("mode"), "HardPause", StringComparison.OrdinalIgnoreCase) ? PauseMode.HardPause : PauseMode.Drain,
                    expRevVal).ConfigureAwait(false),
                "resume" => await client.ResumeRunAsync(runId, expRevVal).ConfigureAwait(false),
                "cancel" => await client.CancelRunAsync(runId, expRevVal).ConfigureAwait(false),
                _ => throw new InvalidOperationException(action),
            };

            return WriteJson(new { ok = true, result });
        }

        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
        CommandRevision? rev = expRevVal.HasValue ? new CommandRevision(expRevVal.Value) : null;

        if (action == "pause")
        {
            PauseMode mode = string.Equals(p.Get("mode"), "HardPause", StringComparison.OrdinalIgnoreCase)
                ? PauseMode.HardPause
                : PauseMode.Drain;
            PauseBarrierResult barrier = await scope.RunStore.RequestPauseAsync(runId, mode, rev).ConfigureAwait(false);
            return WriteJson(new { ok = true, runId = runId.ToString(), state = barrier.State.ToString(), revision = barrier.CommandRevision.Value });
        }

        RunRecord updated = action == "resume"
            ? await scope.RunStore.ResumeRunAsync(runId, rev).ConfigureAwait(false)
            : await scope.RunStore.CancelRunAsync(runId, rev).ConfigureAwait(false);

        return WriteJson(new { ok = true, runId = updated.RunId.ToString(), state = updated.State.ToString(), revision = updated.CommandRevision.Value });
    }

    private static async Task<int> RunWorkerAsync(string[] args)
    {
        if (args.Length < 1 || !string.Equals(args[0], "drain", StringComparison.OrdinalIgnoreCase))
        {
            return WriteError("Usage: maguire worker drain --worker <workerId> [--api <url>]");
        }

        ParsedArgs p = ParsedArgs.Parse(args[1..]);
        string? workerId = p.Get("worker") ?? p.Positional.FirstOrDefault();
        if (string.IsNullOrWhiteSpace(workerId))
        {
            return WriteError("Usage: maguire worker drain --worker <workerId>");
        }

        string? apiUrl = p.Get("api");
        if (!string.IsNullOrWhiteSpace(apiUrl))
        {
            using HttpClient http = CreateApiHttpClient(apiUrl, p.Get("token"));
            using StringContent body = new("{}", Encoding.UTF8, "application/json");
            using HttpResponseMessage resp = await http.PostAsync($"/v1/workers/{Uri.EscapeDataString(workerId)}/drain", body).ConfigureAwait(false);
            return await ForwardHttpJsonResponseAsync(resp).ConfigureAwait(false);
        }

        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
        WorkerNodeRecord? drained = await scope.OpenControlStore.DrainWorkerAsync(new WorkerId(workerId)).ConfigureAwait(false);
        return drained is null ? WriteError($"Worker '{workerId}' not found.") : WriteJson(new { ok = true, workerId = drained.WorkerId.Value, state = drained.State.ToString() });
    }

    private static async Task<int> RunMigrateAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
        int schemaVersion;
        if (storage == MaguireStorageProvider.Postgres)
        {
            await PostgresDatabaseMigrator.MigrateAsync(conn).ConfigureAwait(false);
            schemaVersion = PostgresDatabaseMigrator.CurrentSchemaVersion;
        }
        else
        {
            await SqliteDatabaseMigrator.MigrateAsync(conn).ConfigureAwait(false);
            schemaVersion = SqliteDatabaseMigrator.CurrentSchemaVersion;
        }

        return WriteJson(new
        {
            ok = true,
            storage = storage.ToString().ToLowerInvariant(),
            schemaVersion,
        });
    }

    private static async Task<int> RunDoctorAsync(string[] args)
    {
        ParsedArgs p = ParsedArgs.Parse(args);
        bool hasDbArg = p.Has("storage") || p.Has("connection");
        bool dbConnected = false;
        int? schemaVersion = null;
        string? storageName = null;

        if (hasDbArg)
        {
            (MaguireStorageProvider storage, string conn) = ResolveStorage(p);
            storageName = storage.ToString().ToLowerInvariant();
            await using HostStoreScope scope = await HostStoreScope.OpenAsync(storage, conn).ConfigureAwait(false);
            await scope.OpenControlStore.CheckConnectivityAsync().ConfigureAwait(false);
            dbConnected = true;
            schemaVersion = storage == MaguireStorageProvider.Postgres
                ? PostgresDatabaseMigrator.CurrentSchemaVersion
                : SqliteDatabaseMigrator.CurrentSchemaVersion;
        }

        return WriteJson(new
        {
            ok = true,
            product = MaguireFrameworkVersion.ProductName,
            targetFramework = MaguireFrameworkVersion.TargetFramework,
            languageVersion = MaguireFrameworkVersion.LanguageVersion,
            runtimeVersion = Environment.Version.ToString(),
            storage = storageName,
            dbConnected,
            schemaVersion,
        });
    }

    private static (MaguireStorageProvider Storage, string ConnectionString) ResolveStorage(ParsedArgs p)
    {
        string rawStorage = p.Get("storage") ?? Environment.GetEnvironmentVariable("MAGUIRE_STORAGE") ?? "sqlite";
        MaguireStorageProvider storage = string.Equals(rawStorage, "postgres", StringComparison.OrdinalIgnoreCase)
            ? MaguireStorageProvider.Postgres
            : MaguireStorageProvider.Sqlite;

        string? conn = p.Get("connection") ?? Environment.GetEnvironmentVariable("MAGUIRE_CONNECTION_STRING");
        if (string.IsNullOrWhiteSpace(conn))
        {
            if (storage == MaguireStorageProvider.Postgres)
            {
                throw new InvalidOperationException("PostgreSQL storage requires --connection or MAGUIRE_CONNECTION_STRING.");
            }

            string dbPath = Path.Combine(Path.GetTempPath(), "maguire_host_default.db");
            conn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
        }

        return (storage, conn);
    }

    private static HttpClient CreateApiHttpClient(string apiUrl, string? token)
    {
        HttpClient http = new() { BaseAddress = new Uri(apiUrl, UriKind.Absolute) };
        if (!string.IsNullOrWhiteSpace(token))
        {
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token.Trim());
        }

        return http;
    }

    private static async Task<int> ForwardHttpJsonResponseAsync(HttpResponseMessage resp)
    {
        string text = await resp.Content.ReadAsStringAsync().ConfigureAwait(false);
        if (resp.IsSuccessStatusCode)
        {
            Console.WriteLine(string.IsNullOrWhiteSpace(text) ? "{\"ok\":true}" : text);
            return 0;
        }

        Console.Error.WriteLine(string.IsNullOrWhiteSpace(text)
            ? $"{{\"ok\":false,\"status\":{(int)resp.StatusCode}}}"
            : text);
        return 1;
    }

    private static int WriteJson(object payload)
    {
        Console.WriteLine(JsonSerializer.Serialize(payload, JsonOut));
        return 0;
    }

    private static int WriteError(string message)
    {
        Console.Error.WriteLine(JsonSerializer.Serialize(new { ok = false, error = message }, JsonOut));
        return 1;
    }

    private static string ResolveGeneratorsDll(string? explicitPath, string sdkDir)
    {
        if (!string.IsNullOrWhiteSpace(explicitPath) && File.Exists(explicitPath))
        {
            return Path.GetFullPath(explicitPath);
        }

        string direct = Path.Combine(sdkDir, "Maguire.Generators.dll");
        if (File.Exists(direct))
        {
            return direct;
        }

        DirectoryInfo? dir = new(sdkDir);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Maguire.Framework.slnx")))
            {
                string relCandidate = Path.Combine(dir.FullName, "src", "Maguire.Generators", "bin", "Release", "net11.0", "Maguire.Generators.dll");
                if (File.Exists(relCandidate))
                {
                    return relCandidate;
                }

                string dbgCandidate = Path.Combine(dir.FullName, "src", "Maguire.Generators", "bin", "Debug", "net11.0", "Maguire.Generators.dll");
                if (File.Exists(dbgCandidate))
                {
                    return dbgCandidate;
                }
            }

            dir = dir.Parent;
        }

        return direct;
    }

    private static string SanitizeTypeIdentifier(string raw)
    {
        StringBuilder sb = new();
        bool upperNext = true;
        foreach (char c in raw.Trim())
        {
            if (char.IsLetterOrDigit(c))
            {
                sb.Append(upperNext ? char.ToUpperInvariant(c) : c);
                upperNext = false;
            }
            else
            {
                upperNext = true;
            }
        }

        if (sb.Length > 0 && char.IsDigit(sb[0]))
        {
            sb.Insert(0, 'S');
        }

        return sb.ToString();
    }

    private static string SanitizeGeneratorAssemblyIdentifier(string assemblyName)
    {
        StringBuilder sb = new(assemblyName.Length);
        foreach (char ch in assemblyName)
        {
            sb.Append(char.IsLetterOrDigit(ch) ? ch : '_');
        }

        return sb.Length == 0 || char.IsDigit(sb[0]) ? $"_{sb}" : sb.ToString();
    }

    internal static bool IsValidConfigurationSegment(string? configuration)
    {
        if (string.IsNullOrWhiteSpace(configuration))
        {
            return false;
        }

        string trimmed = configuration.Trim();
        return trimmed != "." &&
               trimmed != ".." &&
               !trimmed.Contains("..", StringComparison.Ordinal) &&
               !ObjectStoreKeyUtility.IsWindowsReservedSegment(trimmed) &&
               SafeConfigurationRegex().IsMatch(trimmed);
    }

    private static async Task<string?> TryResolveMsBuildTargetDirAsync(
        string fullProject,
        string configuration,
        string workingDirectory)
    {
        try
        {
            (int code, string stdout, _) = await RunProcessAsync(
                "dotnet",
                ["msbuild", fullProject, "-nologo", $"-p:Configuration={configuration}", "-getProperty:TargetDir"],
                workingDirectory).ConfigureAwait(false);
            if (code == 0 && !string.IsNullOrWhiteSpace(stdout))
            {
                string[] lines = stdout.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
                if (lines.Length > 0)
                {
                    string candidate = lines[^1];
                    if (Directory.Exists(candidate))
                    {
                        return candidate;
                    }
                }
            }
        }
        catch
        {
        }

        return null;
    }

    [GeneratedRegex("^[A-Za-z0-9._-]{1,64}$", RegexOptions.CultureInvariant)]
    private static partial Regex SafeConfigurationRegex();

    private static async Task<(int ExitCode, string Stdout, string Stderr)> RunProcessAsync(
        string fileName,
        IReadOnlyList<string> args,
        string workingDirectory)
    {
        ProcessStartInfo psi = new(fileName)
        {
            WorkingDirectory = workingDirectory,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        foreach (string a in args)
        {
            psi.ArgumentList.Add(a);
        }

        using Process proc = Process.Start(psi) ?? throw new InvalidOperationException($"Failed to start '{fileName}'.");
        Task<string> outTask = proc.StandardOutput.ReadToEndAsync();
        Task<string> errTask = proc.StandardError.ReadToEndAsync();
        await proc.WaitForExitAsync().ConfigureAwait(false);
        return (proc.ExitCode, await outTask.ConfigureAwait(false), await errTask.ConfigureAwait(false));
    }

    private sealed class HostStoreScope : IAsyncDisposable
    {
        private readonly IAsyncDisposable? _owner;

        private HostStoreScope(
            IFrontierStore frontierStore,
            IRunStore runStore,
            IPluginRegistryStore pluginStore,
            IOpenControlStore openControlStore,
            IAsyncDisposable? owner)
        {
            FrontierStore = frontierStore;
            RunStore = runStore;
            PluginStore = pluginStore;
            OpenControlStore = openControlStore;
            _owner = owner;
        }

        public IFrontierStore FrontierStore { get; }
        public IRunStore RunStore { get; }
        public IPluginRegistryStore PluginStore { get; }
        public IOpenControlStore OpenControlStore { get; }

        public static async ValueTask<HostStoreScope> OpenAsync(MaguireStorageProvider storage, string conn)
        {
            if (storage == MaguireStorageProvider.Postgres)
            {
                Npgsql.NpgsqlDataSource ds = Npgsql.NpgsqlDataSource.Create(conn);
                await PostgresDatabaseMigrator.MigrateAsync(ds).ConfigureAwait(false);
                PostgresFrontierStore frontier = new(ds);
                return new HostStoreScope(
                    frontier,
                    frontier,
                    new PostgresPluginRegistryStore(ds),
                    new PostgresOpenControlStore(ds),
                    ds);
            }

            await SqliteDatabaseMigrator.MigrateAsync(conn).ConfigureAwait(false);
            SqliteFrontierStore sqliteFrontier = new(conn);
            return new HostStoreScope(
                sqliteFrontier,
                sqliteFrontier,
                new SqlitePluginRegistryStore(conn),
                new SqliteOpenControlStore(conn),
                sqliteFrontier);
        }

        public async ValueTask DisposeAsync()
        {
            if (_owner is not null)
            {
                await _owner.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private sealed class ParsedArgs
    {
        private readonly Dictionary<string, List<string>> _options = new(StringComparer.OrdinalIgnoreCase);
        public List<string> Positional { get; } = [];

        public static ParsedArgs Parse(string[] args)
        {
            ParsedArgs parsed = new();
            for (int i = 0; i < args.Length; i++)
            {
                string token = args[i];
                if (token.StartsWith("--", StringComparison.Ordinal))
                {
                    string key = token[2..];
                    string val = "true";
                    int eq = key.IndexOf('=', StringComparison.Ordinal);
                    if (eq > 0)
                    {
                        val = key[(eq + 1)..];
                        key = key[..eq];
                    }
                    else if (i + 1 < args.Length && !args[i + 1].StartsWith("--", StringComparison.Ordinal))
                    {
                        val = args[++i];
                    }

                    if (!parsed._options.TryGetValue(key, out List<string>? list))
                    {
                        list = [];
                        parsed._options[key] = list;
                    }

                    list.Add(val);
                }
                else
                {
                    parsed.Positional.Add(token);
                }
            }

            return parsed;
        }

        public bool Has(string key) => _options.ContainsKey(key);
        public bool GetBool(string key)
        {
            if (!_options.TryGetValue(key, out List<string>? list) || list.Count == 0)
            {
                return false;
            }

            string raw = list[^1].Trim();
            if (raw.Equals("false", StringComparison.OrdinalIgnoreCase) || raw == "0" || raw.Equals("no", StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }

            return true;
        }
        public string? Get(string key) => _options.TryGetValue(key, out List<string>? list) && list.Count > 0 ? list[^1] : null;
        public string[] GetMany(string key) => _options.TryGetValue(key, out List<string>? list) ? list.ToArray() : [];
        public int? GetInt(string key) => int.TryParse(Get(key), NumberStyles.Integer, CultureInfo.InvariantCulture, out int v) ? v : null;
        public long? GetLong(string key) => long.TryParse(Get(key), NumberStyles.Integer, CultureInfo.InvariantCulture, out long v) ? v : null;
    }
}
