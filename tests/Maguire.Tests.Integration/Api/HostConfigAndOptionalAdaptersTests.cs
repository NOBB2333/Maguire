using Maguire.Abstractions.Ports;
using Maguire.Cluster;
using Maguire.Coordination.Redis;
using Maguire.Delivery;
using Maguire.Host;
using Maguire.Hosting.Server;
using Maguire.Messaging.Kafka;
using Maguire.Messaging.RabbitMq;
using Maguire.Storage.S3;
using Microsoft.Extensions.DependencyInjection;
using Serilog.Events;
using Xunit;

namespace Maguire.Tests.Integration.Api;

public sealed class HostConfigAndOptionalAdaptersTests
{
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

        throw new InvalidOperationException("Could not locate Maguire.Framework.slnx.");
    }

    [Fact]
    public void LoadLaunchConfig_Parses_SampleAppSettings_With_EnvVar_Expansion_And_Cli_Precedence()
    {
        string repoRoot = FindRepoRoot();
        string samplePath = Path.Combine(repoRoot, "deploy", "config", "appsettings.sample.json");
        Assert.True(File.Exists(samplePath), $"Sample config not found at {samplePath}");

        Dictionary<string, string?> env = new(StringComparer.Ordinal)
        {
            ["MAGUIRE_PG_CONNECTION"] = "Host=127.0.0.1;Port=5432;Database=sample_pg;Username=maguire",
            ["MAGUIRE_API_KEYS"] = "sample-key=tenant-a:true:runs:write,cluster:write",
        };

        HostLaunchConfig cfg = HostConfigurationLoader.LoadLaunchConfig(["--config", samplePath], env);

        Assert.Equal(MaguireHostRole.All, cfg.Role);
        Assert.Equal(MaguireStorageProvider.Postgres, cfg.Storage);
        Assert.Equal("Host=127.0.0.1;Port=5432;Database=sample_pg;Username=maguire", cfg.ConnectionString);
        Assert.Equal("/var/lib/maguire/packages", cfg.PackagesRoot);
        Assert.Equal("0.0.0.0", cfg.HttpHost);
        Assert.Equal(8080, cfg.HttpPort);
        Assert.Equal(8081, cfg.GrpcPort);
        Assert.Equal(4, cfg.PartitionCount);
        Assert.Equal(32, cfg.WorkerConcurrency);
        Assert.Equal(5000, cfg.DefaultWaitTimeoutMs);
        Assert.Equal(30000, cfg.MaxWaitTimeoutMs);
        Assert.Equal(65536, cfg.MaxInlineResultBytes);
        Assert.Equal("sample-key=tenant-a:true:runs:write,cluster:write", cfg.ApiKeysEncoded);
        Assert.NotNull(cfg.Observability);
        Assert.Equal("Serilog", cfg.Observability!.LogProvider);
        Assert.Equal(LogEventLevel.Information, cfg.Observability.MinimumLevel);
        Assert.Equal(8192, cfg.Observability.BoundedQueueCapacity);
        Assert.Equal(8192, cfg.Observability.MaxEventBytes);
        Assert.Equal(67108864L, cfg.Observability.MaxBufferedBytes);
        Assert.Equal(3000, cfg.Observability.FlushTimeoutMs);
        Assert.False(cfg.Redis!.Enabled);
        Assert.Equal("Local", cfg.ObjectStorage!.Provider);
        Assert.False(cfg.Messaging!.RabbitMq.Enabled);
        Assert.False(cfg.Messaging.Kafka.Enabled);

        // Env overrides JSON; CLI overrides both Env and JSON!
        env["MAGUIRE_PARTITIONS"] = "6";
        env["MAGUIRE_HTTP_PORT"] = "7070";

        HostLaunchConfig envOverridden = HostConfigurationLoader.LoadLaunchConfig(["--config", samplePath], env);
        Assert.Equal(6, envOverridden.PartitionCount);
        Assert.Equal(7070, envOverridden.HttpPort);

        HostLaunchConfig cliOverridden = HostConfigurationLoader.LoadLaunchConfig(
            [
                "--config", samplePath,
                "--role", "worker",
                "--storage", "sqlite",
                "--connection", "Data Source=/tmp/override.db",
                "--port", "9091",
                "--partitions", "12",
                "--coordinator-grpc", "http://127.0.0.1:18081",
            ],
            env);

        Assert.Equal(MaguireHostRole.Worker, cliOverridden.Role);
        Assert.Equal(MaguireStorageProvider.Sqlite, cliOverridden.Storage);
        Assert.Equal("Data Source=/tmp/override.db", cliOverridden.ConnectionString);
        Assert.Equal(9091, cliOverridden.HttpPort);
        Assert.Equal(12, cliOverridden.PartitionCount);
        Assert.Equal("http://127.0.0.1:18081", cliOverridden.CoordinatorGrpcUrl);
    }

    [Fact]
    public async Task ConfigureServices_Resolves_S3_Redis_RabbitMq_And_Kafka_Adapters_When_Enabled()
    {
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_host_adapters_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string configPath = Path.Combine(tempRoot, "appsettings.json");
            string dbPath = Path.Combine(tempRoot, "host.db");
            string packagesRoot = Path.Combine(tempRoot, "packages");
            Directory.CreateDirectory(packagesRoot);
            string connJson = System.Text.Json.JsonSerializer.Serialize($"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared");
            string packagesRootJson = System.Text.Json.JsonSerializer.Serialize(packagesRoot);

            string json = $$"""
                {
                  "Maguire": {
                    "Role": "All",
                    "Storage": "Sqlite",
                    "ConnectionString": {{connJson}},
                    "PackagesRoot": {{packagesRootJson}},
                    "HttpHost": "127.0.0.1",
                    "HttpPort": 0,
                    "ObjectStorage": {
                      "Provider": "S3",
                      "StoreId": "s3-test",
                      "S3ProviderKind": "AwsS3",
                      "EndpointUrl": "http://127.0.0.1:19000",
                      "Region": "us-east-1",
                      "AccessKeyEnvVar": "MAGUIRE_S3_ACCESS_KEY",
                      "SecretKeyEnvVar": "MAGUIRE_S3_SECRET_KEY",
                      "ForcePathStyle": true
                    },
                    "Redis": {
                      "Enabled": true,
                      "ConnectionString": "${MAGUIRE_REDIS_CONNECTION}",
                      "KeyPrefix": "maguire:quota:test"
                    },
                    "Messaging": {
                      "RabbitMq": {
                        "Enabled": true,
                        "Host": "127.0.0.1",
                        "Port": 5672,
                        "VirtualHost": "/",
                        "UserNameEnvVar": "MAGUIRE_RABBITMQ_USER",
                        "PasswordEnvVar": "MAGUIRE_RABBITMQ_PASSWORD",
                        "DefaultExchange": "maguire.events"
                      },
                      "Kafka": {
                        "Enabled": true,
                        "BootstrapServers": "127.0.0.1:19092",
                        "ClientId": "maguire-host-test"
                      }
                    }
                  }
                }
                """;
            await File.WriteAllTextAsync(configPath, json, TestContext.Current.CancellationToken);

            Dictionary<string, string?> env = new(StringComparer.Ordinal)
            {
                ["MAGUIRE_S3_ACCESS_KEY"] = "test-access-key",
                ["MAGUIRE_S3_SECRET_KEY"] = "test-secret-key",
                ["MAGUIRE_REDIS_CONNECTION"] = "127.0.0.1:16379",
                ["MAGUIRE_RABBITMQ_USER"] = "guest",
                ["MAGUIRE_RABBITMQ_PASSWORD"] = "guest",
                ["MAGUIRE_API_KEYS"] = "k1=t1:true:cluster:write",
            };

            HostLaunchConfig launchConfig = HostConfigurationLoader.LoadLaunchConfig(["--config", configPath], env);
            ServiceCollection services = new();
            HostWiring.ConfigureServices(services, launchConfig);

            await using ServiceProvider provider = services.BuildServiceProvider();

            IObjectStore objectStore = provider.GetRequiredService<IObjectStore>();
            Assert.IsType<S3ObjectStore>(objectStore);

            IQuotaGrantAuthority quotaAuthority = provider.GetRequiredService<IQuotaGrantAuthority>();
            Assert.IsType<RedisQuotaAndCacheAdapter>(quotaAuthority);

            IDeliveryTransport[] transports = provider.GetServices<IDeliveryTransport>().ToArray();
            Assert.Contains(transports, static t => t is WebhookDeliveryTransport);
            Assert.Contains(transports, static t => t is RabbitMqDeliveryTransport);
            Assert.Contains(transports, static t => t is KafkaEventStreamTransport);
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
    public async Task ConfigureServices_WorkerRole_With_CoordinatorGrpcUrl_Wires_GrpcClusterClient_And_RemoteDataPlane()
    {
        string tempRoot = Path.Combine(Path.GetTempPath(), $"maguire_worker_grpc_di_{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempRoot);

        try
        {
            string packagesRoot = Path.Combine(tempRoot, "packages");
            string dbPath = Path.Combine(tempRoot, "worker.db");
            Directory.CreateDirectory(packagesRoot);

            HostLaunchConfig cfg = HostConfigurationLoader.LoadLaunchConfig(
                [
                    "--role", "worker",
                    "--storage", "sqlite",
                    "--connection", $"Data Source={dbPath}",
                    "--packages-root", packagesRoot,
                    "--coordinator-grpc", "http://127.0.0.1:18081",
                    "--api-keys", "wk-tok=t1:true:cluster:write",
                ],
                new Dictionary<string, string?>());

            ServiceCollection services = new();
            HostWiring.ConfigureServices(services, cfg);
            await using ServiceProvider provider = services.BuildServiceProvider();

            Assert.IsType<GrpcClusterClient>(provider.GetRequiredService<IClusterCoordinator>());
            Assert.IsType<GrpcRemoteFrontierDataPlane>(provider.GetRequiredService<IFrontierStore>());

            // U4-08 / U4-10: Postgres defaults RequirePersistentMasterKey=true (overridable via --allow-ephemeral-secret-key),
            // Security:AllowedArtifactRoots parses JSON arrays, and MAGUIRE_S3_PROVIDER_KIND binds cleanly.
            string samplePath = Path.Combine(Maguire.Tests.Integration.Plugins.DynamicPluginBuildHelper.FindRepoRoot(), "deploy", "config", "appsettings.sample.json");
            Dictionary<string, string?> pgEnv = new(StringComparer.Ordinal)
            {
                ["MAGUIRE_PG_CONNECTION"] = "Host=127.0.0.1;Port=5432;Database=maguire;Username=maguire",
                ["MAGUIRE_S3_PROVIDER_KIND"] = "SeaweedFs",
            };
            HostLaunchConfig pgCfg = HostConfigurationLoader.LoadLaunchConfig(["--config", samplePath], pgEnv);
            Assert.True(pgCfg.RequirePersistentMasterKey);
            Assert.Contains("/var/lib/maguire/packages", pgCfg.AllowedArtifactRoots!);
            Assert.Equal(S3StorageProviderKind.SeaweedFs, pgCfg.ObjectStorage!.S3ProviderKind);

            HostLaunchConfig optOutCfg = HostConfigurationLoader.LoadLaunchConfig(
                ["--storage", "postgres", "--connection", "Host=127.0.0.1;Database=maguire", "--allow-ephemeral-secret-key"],
                new Dictionary<string, string?>());
            Assert.False(optOutCfg.RequirePersistentMasterKey);
        }
        finally
        {
            if (Directory.Exists(tempRoot))
            {
                Directory.Delete(tempRoot, recursive: true);
            }
        }
    }
}
