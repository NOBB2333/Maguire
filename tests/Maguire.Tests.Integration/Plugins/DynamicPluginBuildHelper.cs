using System.Collections.Immutable;
using System.Diagnostics;
using System.Reflection;
using System.Text;
using Maguire.Abstractions;
using Maguire.Generators;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Sdk;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Emit;
using Microsoft.CodeAnalysis.Text;
using Npgsql;

namespace Maguire.Tests.Integration.Plugins;

internal static class DynamicPluginBuildHelper
{
    public static string FindRepoRoot()
    {
        DirectoryInfo? dir = new(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Maguire.Framework.slnx")))
            {
                return dir.FullName;
            }

            dir = dir.Parent;
        }

        throw new InvalidOperationException("Could not locate Maguire.Framework.slnx.");
    }

    public static (string AbstractionsDll, string SdkDll, string GeneratorsDll) GetFrameworkAssemblyPaths()
    {
        string abstractions = typeof(MaguireFrameworkVersion).Assembly.Location;
        string sdk = typeof(Spider).Assembly.Location;
        string generators = typeof(MaguireRegistrationGenerator).Assembly.Location;
        return (abstractions, sdk, generators);
    }

    public static string CompilePrivateLibraryRoslyn(
        string outputDir,
        string assemblyVersion,
        string bannerReturnValue)
    {
        Directory.CreateDirectory(outputDir);
        string dllPath = Path.Combine(outputDir, "PrivateBannerLib.dll");
        string pdbPath = Path.Combine(outputDir, "PrivateBannerLib.pdb");

        string source = $$"""
            using System.Reflection;

            [assembly: AssemblyVersion("{{assemblyVersion}}")]
            [assembly: AssemblyFileVersion("{{assemblyVersion}}")]

            namespace PrivateBanner;

            public static class BannerProvider
            {
                public static string GetBanner() => "{{bannerReturnValue}}";
            }
            """;

        CSharpCompilation compilation = CSharpCompilation.Create(
            "PrivateBannerLib",
            [CSharpSyntaxTree.ParseText(SourceText.From(source, Encoding.UTF8), new CSharpParseOptions(LanguageVersion.Preview), path: "BannerProvider.cs")],
            GetTrustedPlatformMetadataReferences(),
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Release));

        using FileStream dllFs = File.Create(dllPath);
        using FileStream pdbFs = File.Create(pdbPath);
        EmitResult result = compilation.Emit(
            dllFs,
            pdbFs,
            options: new EmitOptions(debugInformationFormat: DebugInformationFormat.PortablePdb));
        if (!result.Success)
        {
            throw new InvalidOperationException(
                "PrivateBannerLib compilation failed: " + string.Join(Environment.NewLine, result.Diagnostics));
        }

        return dllPath;
    }

    public static string CompileSpiderPluginRoslyn(
        string packageDir,
        string assemblyName,
        string packageId,
        string version,
        string spiderId,
        string operationId,
        string sourceCode,
        string? privateLibDllPath = null,
        string sdkVersion = "1.0.0",
        string sourceFileName = "DynamicSpider.cs")
    {
        Directory.CreateDirectory(packageDir);

        (string abstractionsPath, string sdkPath, _) = GetFrameworkAssemblyPaths();
        List<MetadataReference> references =
        [
            .. GetTrustedPlatformMetadataReferences(),
            MetadataReference.CreateFromFile(abstractionsPath),
            MetadataReference.CreateFromFile(sdkPath),
        ];

        if (!string.IsNullOrWhiteSpace(privateLibDllPath))
        {
            references.Add(MetadataReference.CreateFromFile(privateLibDllPath));
            string destLib = Path.Combine(packageDir, Path.GetFileName(privateLibDllPath));
            if (!string.Equals(Path.GetFullPath(privateLibDllPath), Path.GetFullPath(destLib), StringComparison.Ordinal))
            {
                File.Copy(privateLibDllPath, destLib, overwrite: true);
            }

            string srcPdb = Path.ChangeExtension(privateLibDllPath, ".pdb");
            if (File.Exists(srcPdb))
            {
                string destPdb = Path.ChangeExtension(destLib, ".pdb");
                if (!string.Equals(Path.GetFullPath(srcPdb), Path.GetFullPath(destPdb), StringComparison.Ordinal))
                {
                    File.Copy(srcPdb, destPdb, overwrite: true);
                }
            }
        }

        const string implicitUsingsSource = """
            global using System;
            global using System.Collections.Generic;
            global using System.IO;
            global using System.Linq;
            global using System.Threading;
            global using System.Threading.Tasks;
            """;

        CSharpParseOptions parseOptions = new(LanguageVersion.Preview);
        SyntaxTree usingsTree = CSharpSyntaxTree.ParseText(SourceText.From(implicitUsingsSource, Encoding.UTF8), parseOptions, path: "GlobalUsings.cs");
        SyntaxTree userTree = CSharpSyntaxTree.ParseText(SourceText.From(sourceCode, Encoding.UTF8), parseOptions, path: sourceFileName);

        CSharpCompilation baseCompilation = CSharpCompilation.Create(
            assemblyName,
            [usingsTree, userTree],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, optimizationLevel: OptimizationLevel.Debug));

        MaguireRegistrationGenerator generator = new();
        CSharpGeneratorDriver.Create([generator.AsSourceGenerator()], parseOptions: parseOptions)
            .RunGeneratorsAndUpdateCompilation(baseCompilation, out Compilation updatedCompilation, out ImmutableArray<Diagnostic> genDiags);

        Diagnostic[] errors = updatedCompilation.GetDiagnostics()
            .Concat(genDiags)
            .Where(static d => d.Severity == DiagnosticSeverity.Error)
            .ToArray();
        if (errors.Length > 0)
        {
            throw new InvalidOperationException(
                $"Plugin compilation '{assemblyName}' failed:{Environment.NewLine}{string.Join(Environment.NewLine, errors.Select(d => d.ToString()))}");
        }

        string dllPath = Path.Combine(packageDir, $"{assemblyName}.dll");
        string pdbPath = Path.Combine(packageDir, $"{assemblyName}.pdb");

        using (FileStream dllFs = File.Create(dllPath))
        using (FileStream pdbFs = File.Create(pdbPath))
        {
            EmitResult emit = updatedCompilation.Emit(
                dllFs,
                pdbFs,
                options: new EmitOptions(debugInformationFormat: DebugInformationFormat.PortablePdb));
            if (!emit.Success)
            {
                throw new InvalidOperationException(
                    $"Plugin emit '{assemblyName}' failed:{Environment.NewLine}{string.Join(Environment.NewLine, emit.Diagnostics)}");
            }
        }

        string sanitizedAssembly = SanitizeIdentifier(assemblyName);
        SpiderPackageManifest manifest = new()
        {
            ManifestVersion = 1,
            PackageId = packageId,
            Version = version,
            SdkVersion = sdkVersion,
            Runtime = "managed",
            EntryAssembly = $"{assemblyName}.dll",
            EntryType = $"Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_{sanitizedAssembly}",
            Spiders = [new SpiderManifestEntry(spiderId, [operationId])],
            Capabilities = ["http"],
        };

        File.WriteAllText(Path.Combine(packageDir, "spider.json"), manifest.ToJson(), new UTF8Encoding(encoderShouldEmitUTF8Identifier: false));
        return packageDir;
    }

    public static async ValueTask<(string ProjectPath, string OutputDir)> CreateAndBuildExternalDotnetProjectAsync(
        string projectRootDir,
        string projectName,
        string packageId,
        string version,
        string spiderId,
        string operationId,
        string spiderCsSource,
        string? privateLibDllPath = null,
        string sdkVersion = "1.0.0",
        CancellationToken ct = default)
    {
        Directory.CreateDirectory(projectRootDir);
        (string abstractionsPath, string sdkPath, string generatorsPath) = GetFrameworkAssemblyPaths();

        string privateRefXml = string.IsNullOrWhiteSpace(privateLibDllPath)
            ? string.Empty
            : $"""
                  <Reference Include="{privateLibDllPath}">
                    <Private>true</Private>
                  </Reference>
              """;

        string csprojXml = $"""
            <Project Sdk="Microsoft.NET.Sdk">
              <PropertyGroup>
                <TargetFramework>net11.0</TargetFramework>
                <LangVersion>15.0</LangVersion>
                <ImplicitUsings>enable</ImplicitUsings>
                <Nullable>enable</Nullable>
                <DebugType>portable</DebugType>
                <EnableDynamicLoading>true</EnableDynamicLoading>
              </PropertyGroup>
              <ItemGroup>
                <Reference Include="{abstractionsPath}">
                  <Private>false</Private>
                </Reference>
                <Reference Include="{sdkPath}">
                  <Private>false</Private>
                </Reference>
                {privateRefXml}
                <Analyzer Include="{generatorsPath}" />
              </ItemGroup>
              <ItemGroup>
                <None Include="spider.json" CopyToOutputDirectory="PreserveNewest" />
                <None Include="schemas/config.json" Link="schemas/config.json" CopyToOutputDirectory="PreserveNewest" />
              </ItemGroup>
            </Project>
            """;

        string csprojPath = Path.Combine(projectRootDir, $"{projectName}.csproj");
        await File.WriteAllTextAsync(csprojPath, csprojXml, ct).ConfigureAwait(false);
        await File.WriteAllTextAsync(Path.Combine(projectRootDir, "Spider.cs"), spiderCsSource, ct).ConfigureAwait(false);

        string schemasDir = Path.Combine(projectRootDir, "schemas");
        Directory.CreateDirectory(schemasDir);
        await File.WriteAllTextAsync(
            Path.Combine(schemasDir, "config.json"),
            """{"type":"object","properties":{"endpoint":{"type":"string"}}}""",
            ct).ConfigureAwait(false);

        string sanitizedAssembly = SanitizeIdentifier(projectName);
        SpiderPackageManifest manifest = new()
        {
            ManifestVersion = 1,
            PackageId = packageId,
            Version = version,
            SdkVersion = sdkVersion,
            Runtime = "managed",
            EntryAssembly = $"{projectName}.dll",
            EntryType = $"Maguire.Sdk.Generated.GeneratedSpiderPackageRegistration_{sanitizedAssembly}",
            Spiders = [new SpiderManifestEntry(spiderId, [operationId])],
            Capabilities = ["http"],
            ConfigurationSchema = "schemas/config.json",
        };
        await File.WriteAllTextAsync(
            Path.Combine(projectRootDir, "spider.json"),
            manifest.ToJson(),
            new UTF8Encoding(encoderShouldEmitUTF8Identifier: false),
            ct).ConfigureAwait(false);

        (bool ok, string diag) = await RunDotnetBuildAsync(csprojPath, noRestore: false, ct).ConfigureAwait(false);
        if (!ok)
        {
            throw new InvalidOperationException($"External dotnet build failed for '{csprojPath}':{Environment.NewLine}{diag}");
        }

        string outputDir = Path.Combine(projectRootDir, "bin", "Release", "net11.0");
        return (csprojPath, outputDir);
    }

    public static async ValueTask<(bool Succeeded, string Output)> RunDotnetBuildAsync(
        string csprojPath,
        bool noRestore,
        CancellationToken ct = default)
    {
        ProcessStartInfo psi = new("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
        };
        psi.ArgumentList.Add("build");
        psi.ArgumentList.Add(csprojPath);
        psi.ArgumentList.Add("-c");
        psi.ArgumentList.Add("Release");
        if (noRestore)
        {
            psi.ArgumentList.Add("--no-restore");
        }

        psi.ArgumentList.Add("-nologo");
        psi.ArgumentList.Add("-v:q");

        using Process process = Process.Start(psi)
            ?? throw new InvalidOperationException("Failed to start dotnet build.");

        string stdout = await process.StandardOutput.ReadToEndAsync(ct).ConfigureAwait(false);
        string stderr = await process.StandardError.ReadToEndAsync(ct).ConfigureAwait(false);
        await process.WaitForExitAsync(ct).ConfigureAwait(false);
        return (process.ExitCode == 0, $"{stdout}{Environment.NewLine}{stderr}".Trim());
    }

    public static async ValueTask<(string AdminConn, string DbName, string DbConn)> CreateEphemeralPgDatabaseAsync(
        string prefix = "maguire_test_wp09",
        CancellationToken ct = default)
    {
        string adminConnRaw = Environment.GetEnvironmentVariable("MAGUIRE_TEST_PG_ADMIN_CONN")
            ?? "Host=127.0.0.1;Port=5432;Database=postgres;Username=wong";
        string adminConn = new NpgsqlConnectionStringBuilder(adminConnRaw) { Pooling = false }.ConnectionString;
        string dbName = $"{prefix}_{Guid.NewGuid():N}"[..28];

        await using (NpgsqlConnection admin = new(adminConn))
        {
            await admin.OpenAsync(ct).ConfigureAwait(false);
            await using NpgsqlCommand cmd = new($"""CREATE DATABASE "{dbName}";""", admin);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        string dbConn = new NpgsqlConnectionStringBuilder(adminConnRaw)
        {
            Database = dbName,
            MaxPoolSize = 8,
            ConnectionIdleLifetime = 5,
        }.ConnectionString;
        return (adminConn, dbName, dbConn);
    }

    public static async ValueTask DropEphemeralPgDatabaseAsync(string adminConn, string dbName)
    {
        string nonPooledAdmin = new NpgsqlConnectionStringBuilder(adminConn) { Pooling = false }.ConnectionString;
        await using NpgsqlConnection admin = new(nonPooledAdmin);
        await admin.OpenAsync().ConfigureAwait(false);
        await using NpgsqlCommand cmd = new($"""DROP DATABASE IF EXISTS "{dbName}" WITH (FORCE);""", admin);
        await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    private static IReadOnlyList<MetadataReference> GetTrustedPlatformMetadataReferences()
    {
        string? tpa = AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES") as string;
        if (string.IsNullOrWhiteSpace(tpa))
        {
            throw new InvalidOperationException("TRUSTED_PLATFORM_ASSEMBLIES is unavailable.");
        }

        List<MetadataReference> refs = [];
        HashSet<string> seen = new(StringComparer.OrdinalIgnoreCase);
        foreach (string path in tpa.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries))
        {
            string fileName = Path.GetFileName(path);
            if (fileName.StartsWith("Maguire.", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (File.Exists(path) && seen.Add(fileName))
            {
                refs.Add(MetadataReference.CreateFromFile(path));
            }
        }

        return refs;
    }

    private static string SanitizeIdentifier(string name)
    {
        StringBuilder sb = new(name.Length);
        foreach (char c in name)
        {
            sb.Append(char.IsLetterOrDigit(c) ? c : '_');
        }

        return sb.Length == 0 ? "Assembly" : sb.ToString();
    }
}
