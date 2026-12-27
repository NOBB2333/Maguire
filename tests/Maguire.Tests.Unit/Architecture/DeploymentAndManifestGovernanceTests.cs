using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using Xunit;

namespace Maguire.Tests.Unit.Architecture;

public sealed partial class DeploymentAndManifestGovernanceTests
{
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly string[] RequiredComposeFiles =
    [
        "deploy/compose/Dockerfile",
        "deploy/compose/docker-compose.local.yml",
        "deploy/compose/docker-compose.central.yml",
        "deploy/compose/docker-compose.cluster.yml",
        "deploy/compose/docker-compose.observability.yml",
        "deploy/compose/otel-collector-config.yaml",
        "deploy/compose/prometheus.yml",
    ];

    private static readonly string[] RequiredKubernetesFiles =
    [
        "deploy/kubernetes/base/kustomization.yaml",
        "deploy/kubernetes/base/namespace.yaml",
        "deploy/kubernetes/base/services.yaml",
        "deploy/kubernetes/base/api-deployment.yaml",
        "deploy/kubernetes/base/coordinator-deployment.yaml",
        "deploy/kubernetes/base/worker-deployment.yaml",
        "deploy/kubernetes/base/pdb.yaml",
        "deploy/kubernetes/base/hpa-worker.yaml",
        "deploy/kubernetes/overlays/cluster/kustomization.yaml",
    ];

    private static readonly string[] RequiredConfigFiles =
    [
        "deploy/config/appsettings.sample.json",
        "deploy/config/maguire.config.schema.json",
    ];

    private static readonly string[] KubernetesDeployments =
    [
        "deploy/kubernetes/base/api-deployment.yaml",
        "deploy/kubernetes/base/coordinator-deployment.yaml",
        "deploy/kubernetes/base/worker-deployment.yaml",
    ];

    [GeneratedRegex(@"(?:^|\s)(?:image:\s*|FROM\s+)(?<imgRef>[^\s#]+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ContainerImagePattern();

    [GeneratedRegex(@"^\s*newTag\s*:\s*[""']?(?<tag>[^""'#\s]+)[""']?", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex KustomizeNewTagPattern();

    [GeneratedRegex(@"Password=(?<val>[^;\s""']+)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ConnectionStringPasswordPattern();

    [GeneratedRegex(@"amqp://[^:\s""']+:?(?<val>[^@\s""']+)@", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex AmqpCredentialPattern();

    [GeneratedRegex(@"^\s*[""']?(?<key>[A-Za-z0-9_.-]*(?:PASSWORD|DEFAULT_PASS|SECRET_?KEY|ACCESS_?KEY|ADMIN_?TOKEN|API_?TOKEN|BEARER_?TOKEN|SECRET_MASTER_KEY)[A-Za-z0-9_.-]*)[""']?\s*:\s*[""']?(?<val>[^""'#\r\n]+?)[""']?\s*,?\s*$", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex SensitiveKeyValuePattern();

    [Fact]
    public void RequiredDeploymentConfigsAndScripts_Exist_AreValidUtf8_AndValidJson()
    {
        string repoRoot = FindRepositoryRoot();
        string[] allRequired = RequiredComposeFiles
            .Concat(RequiredKubernetesFiles)
            .Concat(RequiredConfigFiles)
            .Concat([".github/workflows/ci.yml", "scripts/pack-sdk.ps1", "scripts/verify.ps1"])
            .ToArray();

        List<string> violations = [];
        foreach (string relPath in allRequired)
        {
            string fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            if (!File.Exists(fullPath))
            {
                violations.Add($"Missing required deployment/governance file: {relPath}");
                continue;
            }

            byte[] bytes = File.ReadAllBytes(fullPath);
            if (bytes.Length == 0)
            {
                violations.Add($"Required file is empty: {relPath}");
                continue;
            }

            string text;
            try
            {
                text = StrictUtf8.GetString(bytes);
            }
            catch (DecoderFallbackException ex)
            {
                violations.Add($"Invalid UTF-8 encoding in {relPath}: {ex.Message}");
                continue;
            }

            if (relPath.EndsWith(".json", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    using JsonDocument doc = JsonDocument.Parse(text);
                    if (doc.RootElement.ValueKind != JsonValueKind.Object)
                    {
                        violations.Add($"JSON file {relPath} must have a root JSON object.");
                    }
                }
                catch (JsonException ex)
                {
                    violations.Add($"Invalid JSON in {relPath}: {ex.Message}");
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void DeploymentManifests_UsePinnedContainerImageTags_AndZeroLatestTags()
    {
        string repoRoot = FindRepositoryRoot();
        string[] targets = RequiredComposeFiles
            .Where(static p => p.EndsWith("Dockerfile", StringComparison.Ordinal) || p.EndsWith(".yml", StringComparison.OrdinalIgnoreCase))
            .Concat(RequiredKubernetesFiles)
            .ToArray();

        List<string> violations = [];
        int totalImagesChecked = 0;

        foreach (string relPath in targets)
        {
            string fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            string[] lines = File.ReadAllLines(fullPath, StrictUtf8);

            for (int lineNum = 0; lineNum < lines.Length; lineNum++)
            {
                string line = lines[lineNum];
                string trimmed = line.TrimStart();
                if (trimmed.StartsWith('#'))
                {
                    continue;
                }

                Match newTagMatch = KustomizeNewTagPattern().Match(line);
                if (newTagMatch.Success)
                {
                    string newTag = newTagMatch.Groups["tag"].Value;
                    if (string.Equals(newTag, "latest", StringComparison.OrdinalIgnoreCase))
                    {
                        violations.Add($"Forbidden Kustomize 'newTag: latest' at {relPath}:{lineNum + 1}.");
                    }
                }

                Match match = ContainerImagePattern().Match(line);
                if (!match.Success)
                {
                    continue;
                }

                string imgRef = match.Groups["imgRef"].Value.Trim('"', '\'');
                if (string.Equals(imgRef, "build", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                totalImagesChecked++;
                if (imgRef.EndsWith(":latest", StringComparison.OrdinalIgnoreCase))
                {
                    violations.Add($"Forbidden ':latest' image tag '{imgRef}' at {relPath}:{lineNum + 1}.");
                }
                else if (!imgRef.Contains(':', StringComparison.Ordinal) && !imgRef.Contains("@sha256:", StringComparison.Ordinal))
                {
                    violations.Add($"Unpinned container image '{imgRef}' (missing explicit tag or digest) at {relPath}:{lineNum + 1}.");
                }
            }
        }

        Assert.True(totalImagesChecked >= 12, $"Expected at least 12 container image references, found {totalImagesChecked}.");
        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void DeploymentManifestsConfigsAndCi_ContainZeroHardcodedSecrets()
    {
        string repoRoot = FindRepositoryRoot();
        string[] filesToScan = RequiredComposeFiles
            .Concat(RequiredKubernetesFiles)
            .Concat(RequiredConfigFiles)
            .Concat([".github/workflows/ci.yml"])
            .ToArray();

        List<string> violations = [];

        foreach (string relPath in filesToScan)
        {
            string fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            string[] lines = File.ReadAllLines(fullPath, StrictUtf8);

            for (int lineNum = 0; lineNum < lines.Length; lineNum++)
            {
                string line = lines[lineNum];
                string trimmed = line.TrimStart();
                if (trimmed.StartsWith('#'))
                {
                    continue;
                }

                foreach (Match pwMatch in ConnectionStringPasswordPattern().Matches(line))
                {
                    string val = pwMatch.Groups["val"].Value;
                    if (!IsSafeSecretPlaceholder(val))
                    {
                        violations.Add($"Hardcoded DB password literal '{val}' at {relPath}:{lineNum + 1}.");
                    }
                }

                foreach (Match amqpMatch in AmqpCredentialPattern().Matches(line))
                {
                    string val = amqpMatch.Groups["val"].Value;
                    if (!IsSafeSecretPlaceholder(val))
                    {
                        violations.Add($"Hardcoded AMQP credential literal at {relPath}:{lineNum + 1}.");
                    }
                }

                Match kvMatch = SensitiveKeyValuePattern().Match(line);
                if (kvMatch.Success)
                {
                    string key = kvMatch.Groups["key"].Value;
                    string val = kvMatch.Groups["val"].Value.Trim();

                    if (val is "{" or "[" ||
                        relPath.EndsWith(".schema.json", StringComparison.OrdinalIgnoreCase) ||
                        string.Equals(key, "key", StringComparison.OrdinalIgnoreCase) ||
                        key.EndsWith("EnvVar", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    if (!IsSafeSecretPlaceholder(val))
                    {
                        violations.Add($"Potential hardcoded secret for '{key}' at {relPath}:{lineNum + 1} (value='{val}').");
                    }
                }
            }
        }

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    [Fact]
    public void KubernetesDeploymentsComposeAndCi_EnforceHardeningInvariants()
    {
        string repoRoot = FindRepositoryRoot();
        List<string> violations = [];

        foreach (string relPath in KubernetesDeployments)
        {
            string fullPath = Path.Combine(repoRoot, relPath.Replace('/', Path.DirectorySeparatorChar));
            string content = File.ReadAllText(fullPath, StrictUtf8);

            AssertContainsToken(relPath, content, "runAsNonRoot: true", violations);
            AssertContainsToken(relPath, content, "runAsUser: 1654", violations);
            AssertContainsToken(relPath, content, "readOnlyRootFilesystem: true", violations);
            AssertContainsToken(relPath, content, "allowPrivilegeEscalation: false", violations);
            AssertContainsToken(relPath, content, "capabilities:", violations);
            AssertContainsToken(relPath, content, "- ALL", violations);
            AssertContainsToken(relPath, content, "seccompProfile:", violations);
            AssertContainsToken(relPath, content, "RuntimeDefault", violations);
            AssertContainsToken(relPath, content, "livenessProbe:", violations);
            AssertContainsToken(relPath, content, "/health/live", violations);
            AssertContainsToken(relPath, content, "readinessProbe:", violations);
            AssertContainsToken(relPath, content, "/health/ready", violations);
            AssertContainsToken(relPath, content, "resources:", violations);
            AssertContainsToken(relPath, content, "requests:", violations);
            AssertContainsToken(relPath, content, "limits:", violations);
            AssertContainsToken(relPath, content, "podAntiAffinity:", violations);
            AssertContainsToken(relPath, content, "secretKeyRef:", violations);
            AssertContainsToken(relPath, content, "--partitions", violations);
        }

        string workerRel = "deploy/kubernetes/base/worker-deployment.yaml";
        string workerContent = File.ReadAllText(Path.Combine(repoRoot, workerRel.Replace('/', Path.DirectorySeparatorChar)), StrictUtf8);
        AssertContainsToken(workerRel, workerContent, "preStop:", violations);
        AssertContainsToken(workerRel, workerContent, "worker drain", violations);
        AssertContainsToken(workerRel, workerContent, "sleep 20", violations);
        AssertContainsToken(workerRel, workerContent, ">&2", violations);
        if (workerContent.Contains("|| true", StringComparison.Ordinal))
        {
            violations.Add($"{workerRel} must not silently swallow worker drain errors with '|| true'.");
        }

        string servicesRel = "deploy/kubernetes/base/services.yaml";
        string servicesContent = File.ReadAllText(Path.Combine(repoRoot, servicesRel.Replace('/', Path.DirectorySeparatorChar)), StrictUtf8);
        AssertContainsToken(servicesRel, servicesContent, "name: maguire-api", violations);
        AssertContainsToken(servicesRel, servicesContent, "name: maguire-coordinator", violations);
        AssertContainsToken(servicesRel, servicesContent, "port: 5080", violations);
        AssertContainsToken(servicesRel, servicesContent, "port: 5081", violations);

        string kustomizationRel = "deploy/kubernetes/base/kustomization.yaml";
        string kustomization = File.ReadAllText(Path.Combine(repoRoot, kustomizationRel.Replace('/', Path.DirectorySeparatorChar)), StrictUtf8);
        AssertContainsToken(kustomizationRel, kustomization, "labels:", violations);
        AssertContainsToken(kustomizationRel, kustomization, "includeSelectors: false", violations);
        AssertContainsToken(kustomizationRel, kustomization, "pdb.yaml", violations);
        AssertContainsToken(kustomizationRel, kustomization, "hpa-worker.yaml", violations);
        if (kustomization.Contains("commonLabels:", StringComparison.Ordinal))
        {
            violations.Add($"{kustomizationRel} must use Kustomize v5+ 'labels:' instead of deprecated 'commonLabels:'.");
        }

        string clusterComposeRel = "deploy/compose/docker-compose.cluster.yml";
        string clusterCompose = File.ReadAllText(Path.Combine(repoRoot, clusterComposeRel.Replace('/', Path.DirectorySeparatorChar)), StrictUtf8);
        AssertContainsToken(clusterComposeRel, clusterCompose, "postgres:16-alpine", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "redis:7.4-alpine", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "--appendonly", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "--requirepass", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "rabbitmq:4.0-alpine", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "apache/kafka:3.9.0", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", violations);
        AssertContainsToken(clusterComposeRel, clusterCompose, "chrislusf/seaweedfs:3.85", violations);

        string dockerfileRel = "deploy/compose/Dockerfile";
        string dockerfile = File.ReadAllText(Path.Combine(repoRoot, dockerfileRel.Replace('/', Path.DirectorySeparatorChar)), StrictUtf8);
        AssertContainsToken(dockerfileRel, dockerfile, "sdk:11.0.101", violations);
        AssertContainsToken(dockerfileRel, dockerfile, "aspnet:11.0.1", violations);
        AssertContainsToken(dockerfileRel, dockerfile, ".editorconfig", violations);
        AssertContainsToken(dockerfileRel, dockerfile, "USER 1654", violations);
        AssertContainsToken(dockerfileRel, dockerfile, "HEALTHCHECK", violations);
        AssertContainsToken(dockerfileRel, dockerfile, "Maguire.Host.dll", violations);

        string ciRel = ".github/workflows/ci.yml";
        string ciContent = File.ReadAllText(Path.Combine(repoRoot, ciRel.Replace('/', Path.DirectorySeparatorChar)), StrictUtf8);
        AssertContainsToken(ciRel, ciContent, "postgres:16-alpine", violations);
        AssertContainsToken(ciRel, ciContent, "redis:7.4-alpine", violations);
        AssertContainsToken(ciRel, ciContent, "rabbitmq:4.0-alpine", violations);
        AssertContainsToken(ciRel, ciContent, "apache/kafka:3.9.0", violations);
        AssertContainsToken(ciRel, ciContent, "--locked-mode", violations);
        AssertContainsToken(ciRel, ciContent, "--max-threads", violations);

        if (violations.Count > 0)
        {
            Assert.Fail(string.Join(Environment.NewLine, violations));
        }
    }

    private static bool IsSafeSecretPlaceholder(string value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return true;
        }

        return value.Contains("${", StringComparison.Ordinal) ||
               value.Contains("CHANGE_ME", StringComparison.Ordinal) ||
               value.Contains("secretKeyRef", StringComparison.Ordinal) ||
               value.Contains("secrets.", StringComparison.Ordinal) ||
               value.StartsWith('/') ||
               value.StartsWith("MAGUIRE_", StringComparison.Ordinal);
    }

    private static void AssertContainsToken(string relPath, string content, string requiredToken, List<string> violations)
    {
        if (!content.Contains(requiredToken, StringComparison.Ordinal))
        {
            violations.Add($"{relPath} is missing required governance token '{requiredToken}'.");
        }
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? current = new(AppContext.BaseDirectory);
        while (current is not null)
        {
            if (File.Exists(Path.Combine(current.FullName, "Maguire.Framework.slnx")))
            {
                return current.FullName;
            }

            current = current.Parent;
        }

        throw new InvalidOperationException("Could not locate repository root containing Maguire.Framework.slnx.");
    }
}
