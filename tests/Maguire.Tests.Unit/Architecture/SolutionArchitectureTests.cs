using System.Reflection;
using System.Xml.Linq;
using FsCheck;
using FsCheck.Xunit;
using Maguire.Abstractions;
using Maguire.Sdk;
using Xunit;

namespace Maguire.Tests.Unit.Architecture;

public sealed class SolutionArchitectureTests
{
    private static readonly string[] ExpectedProjectPaths =
    [
        "src/Maguire.Abstractions/Maguire.Abstractions.csproj",
        "src/Maguire.Sdk/Maguire.Sdk.csproj",
        "src/Maguire.Runtime/Maguire.Runtime.csproj",
        "src/Maguire.Frontier/Maguire.Frontier.csproj",
        "src/Maguire.Scheduling/Maguire.Scheduling.csproj",
        "src/Maguire.Cluster/Maguire.Cluster.csproj",
        "src/Maguire.Transport.Http/Maguire.Transport.Http.csproj",
        "src/Maguire.Assets/Maguire.Assets.csproj",
        "src/Maguire.Parsing/Maguire.Parsing.csproj",
        "src/Maguire.Delivery/Maguire.Delivery.csproj",
        "src/Maguire.Hosting/Maguire.Hosting.csproj",
        "src/Maguire.Generators/Maguire.Generators.csproj",
        "adapters/Maguire.Persistence.PostgreSql/Maguire.Persistence.PostgreSql.csproj",
        "adapters/Maguire.Persistence.Sqlite/Maguire.Persistence.Sqlite.csproj",
        "adapters/Maguire.Storage.Local/Maguire.Storage.Local.csproj",
        "adapters/Maguire.Storage.S3/Maguire.Storage.S3.csproj",
        "adapters/Maguire.Coordination.Redis/Maguire.Coordination.Redis.csproj",
        "adapters/Maguire.Messaging.RabbitMq/Maguire.Messaging.RabbitMq.csproj",
        "adapters/Maguire.Messaging.Kafka/Maguire.Messaging.Kafka.csproj",
        "adapters/Maguire.Transport.Downloader/Maguire.Transport.Downloader.csproj",
        "adapters/Maguire.Transport.Playwright/Maguire.Transport.Playwright.csproj",
        "adapters/Maguire.JsSandbox.Node/Maguire.JsSandbox.Node.csproj",
        "host/Maguire.Host/Maguire.Host.csproj",
        "tests/Maguire.Tests.Unit/Maguire.Tests.Unit.csproj",
        "tests/Maguire.Tests.Contract/Maguire.Tests.Contract.csproj",
        "tests/Maguire.Tests.Integration/Maguire.Tests.Integration.csproj",
        "tests/Maguire.Tests.Fault/Maguire.Tests.Fault.csproj",
        "benchmarks/Maguire.Benchmarks.Micro/Maguire.Benchmarks.Micro.csproj",
        "benchmarks/Maguire.Benchmarks.EndToEnd/Maguire.Benchmarks.EndToEnd.csproj",
        "benchmarks/Maguire.Benchmarks.WorkloadServer/Maguire.Benchmarks.WorkloadServer.csproj",
        "samples/Maguire.Samples/Maguire.Samples.csproj",
    ];

    private static readonly Dictionary<string, string[]> ProductionProjectReferenceWhitelist = new(StringComparer.Ordinal)
    {
        ["Maguire.Abstractions"] = [],
        ["Maguire.Generators"] = [],
        ["Maguire.Sdk"] = ["Maguire.Abstractions", "Maguire.Generators"],
        ["Maguire.Runtime"] = ["Maguire.Abstractions"],
        ["Maguire.Frontier"] = ["Maguire.Abstractions"],
        ["Maguire.Scheduling"] = ["Maguire.Abstractions"],
        ["Maguire.Cluster"] = ["Maguire.Abstractions"],
        ["Maguire.Transport.Http"] = ["Maguire.Abstractions"],
        ["Maguire.Assets"] = ["Maguire.Abstractions"],
        ["Maguire.Parsing"] = ["Maguire.Abstractions"],
        ["Maguire.Delivery"] = ["Maguire.Abstractions"],
        ["Maguire.Hosting"] =
        [
            "Maguire.Abstractions",
            "Maguire.Sdk",
            "Maguire.Runtime",
            "Maguire.Frontier",
            "Maguire.Scheduling",
            "Maguire.Cluster",
            "Maguire.Transport.Http",
            "Maguire.Assets",
            "Maguire.Parsing",
            "Maguire.Delivery",
        ],
        ["Maguire.Persistence.PostgreSql"] = ["Maguire.Abstractions"],
        ["Maguire.Persistence.Sqlite"] = ["Maguire.Abstractions"],
        ["Maguire.Storage.Local"] = ["Maguire.Abstractions"],
        ["Maguire.Storage.S3"] = ["Maguire.Abstractions"],
        ["Maguire.Coordination.Redis"] = ["Maguire.Abstractions"],
        ["Maguire.Messaging.RabbitMq"] = ["Maguire.Abstractions"],
        ["Maguire.Messaging.Kafka"] = ["Maguire.Abstractions"],
        ["Maguire.Transport.Downloader"] = ["Maguire.Abstractions"],
        ["Maguire.Transport.Playwright"] = ["Maguire.Abstractions"],
        ["Maguire.JsSandbox.Node"] = ["Maguire.Abstractions"],
        ["Maguire.Host"] =
        [
            "Maguire.Hosting",
            "Maguire.Sdk",
            "Maguire.Abstractions",
            "Maguire.Persistence.PostgreSql",
            "Maguire.Persistence.Sqlite",
            "Maguire.Storage.Local",
            "Maguire.Storage.S3",
            "Maguire.Coordination.Redis",
            "Maguire.Messaging.RabbitMq",
            "Maguire.Messaging.Kafka",
            "Maguire.Transport.Downloader",
            "Maguire.Transport.Playwright",
            "Maguire.JsSandbox.Node",
        ],
    };

    private static string FindRepoRoot()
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

        throw new InvalidOperationException("Could not locate Maguire.Framework.slnx from AppContext.BaseDirectory.");
    }

    private static string NormalizePath(string path) => path.Replace('\\', '/');

    private static IReadOnlyDictionary<string, List<string>> LoadProjectDependencyGraph(string repoRoot)
    {
        Dictionary<string, List<string>> graph = new(StringComparer.Ordinal);
        foreach (string relPath in ExpectedProjectPaths)
        {
            string fullPath = Path.Combine(repoRoot, relPath);
            string projectName = Path.GetFileNameWithoutExtension(fullPath);
            XDocument doc = XDocument.Load(fullPath);
            List<string> refs = doc.Descendants("ProjectReference")
                .Select(static e => e.Attribute("Include")?.Value)
                .Where(static v => !string.IsNullOrWhiteSpace(v))
                .Select(static v => Path.GetFileNameWithoutExtension(NormalizePath(v!)))
                .ToList();
            graph[projectName] = refs;
        }

        return graph;
    }

    [Fact]
    public void Repository_Root_Contains_Required_Build_Configuration_Files()
    {
        string repoRoot = FindRepoRoot();

        Assert.True(File.Exists(Path.Combine(repoRoot, "Maguire.Framework.slnx")));
        Assert.False(File.Exists(Path.Combine(repoRoot, "Maguire.Framework.sln")));
        Assert.True(File.Exists(Path.Combine(repoRoot, "global.json")));
        Assert.True(File.Exists(Path.Combine(repoRoot, "Directory.Build.props")));
        Assert.True(File.Exists(Path.Combine(repoRoot, "Directory.Build.targets")));
        Assert.True(File.Exists(Path.Combine(repoRoot, "Directory.Packages.props")));
        Assert.True(File.Exists(Path.Combine(repoRoot, "NuGet.config")));
        Assert.True(File.Exists(Path.Combine(repoRoot, ".editorconfig")));
    }

    [Fact]
    public void Repository_Has_Strictly_Thirty_Projects_Matching_Slnx_And_Spec()
    {
        string repoRoot = FindRepoRoot();

        string[] diskProjects = Directory
            .EnumerateFiles(repoRoot, "*.csproj", SearchOption.AllDirectories)
            .Select(p => NormalizePath(Path.GetRelativePath(repoRoot, p)))
            .Where(static p =>
                !p.StartsWith("benchmarks/baselines/", StringComparison.Ordinal) &&
                !p.StartsWith("platform/", StringComparison.Ordinal))
            .OrderBy(static p => p, StringComparer.Ordinal)
            .ToArray();

        XDocument slnx = XDocument.Load(Path.Combine(repoRoot, "Maguire.Framework.slnx"));
        string[] slnxProjects = slnx.Descendants("Project")
            .Select(static e => e.Attribute("Path")?.Value)
            .Where(static p => !string.IsNullOrWhiteSpace(p))
            .Select(static p => NormalizePath(p!))
            .OrderBy(static p => p, StringComparer.Ordinal)
            .ToArray();

        string[] expectedSorted = ExpectedProjectPaths
            .OrderBy(static p => p, StringComparer.Ordinal)
            .ToArray();

        Assert.Equal(31, diskProjects.Length);
        Assert.Equal(31, slnxProjects.Length);
        Assert.Equal(expectedSorted, diskProjects);
        Assert.Equal(expectedSorted, slnxProjects);
    }

    [Fact]
    public void Production_ProjectReferences_Match_Exact_Dependency_Whitelist()
    {
        string repoRoot = FindRepoRoot();

        foreach ((string projectName, string[] allowedRefs) in ProductionProjectReferenceWhitelist)
        {
            string relPath = ExpectedProjectPaths.Single(p =>
                Path.GetFileNameWithoutExtension(p).Equals(projectName, StringComparison.Ordinal));
            string fullPath = Path.Combine(repoRoot, relPath);
            XDocument doc = XDocument.Load(fullPath);

            List<XElement> projectRefs = doc.Descendants("ProjectReference").ToList();
            string[] actualNames = projectRefs
                .Select(static e => Path.GetFileNameWithoutExtension(NormalizePath(e.Attribute("Include")!.Value)))
                .OrderBy(static x => x, StringComparer.Ordinal)
                .ToArray();

            string[] expectedSorted = allowedRefs.OrderBy(static x => x, StringComparer.Ordinal).ToArray();
            Assert.Equal(expectedSorted, actualNames);

            foreach (string actualRef in actualNames)
            {
                Assert.False(actualRef.StartsWith("Maguire.Tests.", StringComparison.Ordinal));
                Assert.False(actualRef.StartsWith("Maguire.Benchmarks.", StringComparison.Ordinal));
                Assert.NotEqual("Maguire.Samples", actualRef);
            }

            if (projectName == "Maguire.Abstractions")
            {
                Assert.Empty(projectRefs);
                Assert.Empty(doc.Descendants("PackageReference"));
            }

            if (projectName == "Maguire.Sdk")
            {
                XElement generatorRef = Assert.Single(projectRefs, static e =>
                    NormalizePath(e.Attribute("Include")?.Value ?? string.Empty).EndsWith("Maguire.Generators.csproj", StringComparison.Ordinal));
                Assert.Equal("false", generatorRef.Attribute("ReferenceOutputAssembly")?.Value);
                Assert.Equal("Analyzer", generatorRef.Attribute("OutputItemType")?.Value);
            }
        }
    }

    [Fact]
    public void Project_Dependency_Graph_Is_Acyclic_Dag()
    {
        string repoRoot = FindRepoRoot();
        IReadOnlyDictionary<string, List<string>> graph = LoadProjectDependencyGraph(repoRoot);

        Dictionary<string, int> state = new(StringComparer.Ordinal); // 0=unvisited, 1=visiting, 2=visited
        foreach (string node in graph.Keys)
        {
            Assert.False(HasCycle(node, graph, state), $"Cycle detected starting at {node}");
        }
    }

    [Property(MaxTest = 100)]
    public bool Random_Graph_Walks_Never_Revisit_An_Ancestor_In_Project_Dag(NonNegativeInt[] choices)
    {
        if (choices.Length == 0)
        {
            return true;
        }

        string repoRoot = FindRepoRoot();
        IReadOnlyDictionary<string, List<string>> graph = LoadProjectDependencyGraph(repoRoot);
        string[] nodes = graph.Keys.OrderBy(static k => k, StringComparer.Ordinal).ToArray();

        string current = nodes[choices[0].Get % nodes.Length];
        HashSet<string> visited = [current];
        for (int i = 1; i < choices.Length; i++)
        {
            List<string> nexts = graph[current];
            if (nexts.Count == 0)
            {
                break;
            }

            current = nexts[choices[i].Get % nexts.Count];
            if (!visited.Add(current))
            {
                return false;
            }
        }

        return true;
    }

    [Fact]
    public void Central_Package_Versions_Have_No_Floating_Or_Prerelease_And_All_Projects_Have_Lock_Files()
    {
        string repoRoot = FindRepoRoot();
        XDocument packagesDoc = XDocument.Load(Path.Combine(repoRoot, "Directory.Packages.props"));
        List<XElement> versions = packagesDoc.Descendants("PackageVersion").ToList();
        Assert.NotEmpty(versions);

        foreach (XElement pkg in versions)
        {
            string? include = pkg.Attribute("Include")?.Value;
            string? version = pkg.Attribute("Version")?.Value;
            Assert.False(string.IsNullOrWhiteSpace(include));
            Assert.False(string.IsNullOrWhiteSpace(version));
            Assert.DoesNotContain("*", version, StringComparison.Ordinal);
            Assert.DoesNotContain("-", version, StringComparison.Ordinal);
        }

        foreach (string relPath in ExpectedProjectPaths)
        {
            string projectDir = Path.GetDirectoryName(Path.Combine(repoRoot, relPath))!;
            string lockFile = Path.Combine(projectDir, "packages.lock.json");
            Assert.True(File.Exists(lockFile), $"Missing packages.lock.json for {relPath}");
        }
    }

    [Fact]
    public void Abstractions_And_Sdk_Assemblies_Do_Not_Reference_Forbidden_External_Packages()
    {
        string[] forbiddenPrefixes =
        [
            "Npgsql",
            "StackExchange.Redis",
            "RabbitMQ",
            "Confluent.Kafka",
            "Serilog",
            "Microsoft.Data.Sqlite",
            "AWSSDK",
            "Downloader",
            "Microsoft.Playwright",
            "Hardware.Info",
        ];

        Assembly[] targetAssemblies =
        [
            typeof(MaguireFrameworkVersion).Assembly,
            typeof(MaguireSdkInfo).Assembly,
        ];

        foreach (Assembly assembly in targetAssemblies)
        {
            foreach (AssemblyName referenced in assembly.GetReferencedAssemblies())
            {
                string name = referenced.Name ?? string.Empty;
                foreach (string forbidden in forbiddenPrefixes)
                {
                    Assert.False(
                        name.StartsWith(forbidden, StringComparison.OrdinalIgnoreCase),
                        $"Assembly {assembly.GetName().Name} unexpectedly references {name}");
                }
            }
        }

        Assert.Equal("Maguire.Framework", MaguireFrameworkVersion.ProductName);
        Assert.Equal("net11.0", MaguireFrameworkVersion.TargetFramework);
        Assert.Equal("15.0", MaguireFrameworkVersion.LanguageVersion);
        Assert.Equal("Maguire.Generators.MaguireRegistrationGenerator", MaguireSdkInfo.GeneratorName);
    }

    private static bool HasCycle(
        string node,
        IReadOnlyDictionary<string, List<string>> graph,
        Dictionary<string, int> state)
    {
        if (state.TryGetValue(node, out int currentState))
        {
            if (currentState == 1)
            {
                return true;
            }

            if (currentState == 2)
            {
                return false;
            }
        }

        state[node] = 1;
        foreach (string next in graph[node])
        {
            if (HasCycle(next, graph, state))
            {
                return true;
            }
        }

        state[node] = 2;
        return false;
    }
}
