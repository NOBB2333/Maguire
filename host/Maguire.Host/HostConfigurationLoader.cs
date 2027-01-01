using System.Globalization;
using System.Text.RegularExpressions;
using Maguire.Abstractions.Ports;
using Maguire.Hosting.Server;
using Maguire.Storage.S3;
using Microsoft.Extensions.Configuration;
using Serilog.Events;

namespace Maguire.Host;

internal sealed record HostObservabilityConfig(
    string LogProvider = "Serilog",
    LogEventLevel MinimumLevel = LogEventLevel.Warning,
    int BoundedQueueCapacity = 8192,
    int MaxEventBytes = 8192,
    long MaxBufferedBytes = 8L * 1024 * 1024,
    int FlushTimeoutMs = 1000,
    string? OtlpEndpoint = null,
    bool HardwareSamplingEnabled = false,
    int ProcessSampleIntervalSeconds = 10,
    int VolumeSampleIntervalSeconds = 60,
    int HardwareSampleIntervalSeconds = 60,
    string? LocalStagingVolumePath = null);

internal sealed record HostObjectStorageConfig(
    string Provider = "Local",
    string StoreId = "s3-default",
    S3StorageProviderKind S3ProviderKind = S3StorageProviderKind.AwsS3,
    string? EndpointUrl = null,
    string Region = "us-east-1",
    string? AccessKey = null,
    string? SecretKey = null,
    bool ForcePathStyle = false,
    bool EnforceTenantNamespacing = true,
    bool OwnerApprovalGranted = false);

internal sealed record HostRedisConfig(
    bool Enabled = false,
    string? ConnectionString = null,
    string KeyPrefix = "maguire:quota:default");

internal sealed record HostRabbitMqConfig(
    bool Enabled = false,
    string Host = "127.0.0.1",
    int Port = 5672,
    string VirtualHost = "/",
    string UserName = "guest",
    string Password = "guest",
    string DefaultExchange = "");

internal sealed record HostKafkaConfig(
    bool Enabled = false,
    string BootstrapServers = "127.0.0.1:9092",
    string ClientId = "maguire-host");

internal sealed record HostJsSandboxConfig(
    bool Enabled = false,
    string NodeExecutable = "node",
    string? RunnerScriptPath = null,
    int MaxProcesses = 4,
    int MaxTimeoutMs = 3000,
    int MaxMemoryMb = 256,
    bool EnablePermissionFlag = true);

internal sealed record HostMessagingConfig(
    HostRabbitMqConfig RabbitMq,
    HostKafkaConfig Kafka)
{
    public static HostMessagingConfig Default { get; } = new(new HostRabbitMqConfig(), new HostKafkaConfig());
}

internal static partial class HostConfigurationLoader
{
    [GeneratedRegex(@"\$\{([A-Za-z0-9_]+)\}", RegexOptions.CultureInvariant)]
    private static partial Regex EnvVarPlaceholderRegex();

    public static HostLaunchConfig LoadLaunchConfig(
        string[] args,
        IReadOnlyDictionary<string, string?>? envOverride = null)
    {
        ArgumentNullException.ThrowIfNull(args);
        ParsedCliArgs p = ParsedCliArgs.Parse(args);
        Func<string, string?> getEnv = envOverride is null
            ? Environment.GetEnvironmentVariable
            : key => envOverride.TryGetValue(key, out string? v) ? v : null;

        string? explicitConfigPath = p.Get("config") ?? getEnv("MAGUIRE_CONFIG_FILE");
        string? configPath = explicitConfigPath;
        bool isExplicitConfig = !string.IsNullOrWhiteSpace(configPath);
        if (!isExplicitConfig)
        {
            string defaultJson = Path.Combine(Directory.GetCurrentDirectory(), "appsettings.json");
            if (File.Exists(defaultJson))
            {
                configPath = defaultJson;
            }
        }

        if (isExplicitConfig)
        {
            string fullExplicit = Path.GetFullPath(configPath!);
            if (!File.Exists(fullExplicit))
            {
                throw new FileNotFoundException($"Configuration file '{fullExplicit}' does not exist.", fullExplicit);
            }

            configPath = fullExplicit;
        }

        ConfigurationBuilder cfgBuilder = new();
        if (!string.IsNullOrWhiteSpace(configPath))
        {
            cfgBuilder.AddJsonFile(Path.GetFullPath(configPath), optional: !isExplicitConfig, reloadOnChange: false);
        }

        if (envOverride is null)
        {
            cfgBuilder.AddEnvironmentVariables();
        }
        else
        {
            Dictionary<string, string?> mappedEnv = new(StringComparer.OrdinalIgnoreCase);
            foreach ((string k, string? v) in envOverride)
            {
                mappedEnv[k.Replace("__", ":", StringComparison.Ordinal)] = v;
            }

            cfgBuilder.AddInMemoryCollection(mappedEnv);
        }

        IConfigurationRoot root = cfgBuilder.Build();
        IConfigurationSection maguire = root.GetSection("Maguire");

        string? ResolveValue(string? cliVal, string? flatEnvName, string configKey)
        {
            if (!string.IsNullOrWhiteSpace(cliVal))
            {
                return cliVal.Trim();
            }

            if (!string.IsNullOrWhiteSpace(flatEnvName))
            {
                string? envVal = getEnv(flatEnvName);
                if (!string.IsNullOrWhiteSpace(envVal))
                {
                    return envVal.Trim();
                }
            }

            // Hierarchical env vars (e.g. MAGUIRE__STORAGE) already override JSON in IConfiguration.
            string? cfgVal = maguire[configKey];
            if (cfgVal is null)
            {
                return null;
            }

            string expanded = ExpandPlaceholders(cfgVal, getEnv);
            return string.IsNullOrWhiteSpace(expanded) ? null : expanded.Trim();
        }

        int ResolveInt(string? cliKey, string? flatEnvName, string configKey, int defaultValue)
        {
            if (cliKey is not null && p.GetInt(cliKey) is int cliInt)
            {
                return cliInt;
            }

            if (!string.IsNullOrWhiteSpace(flatEnvName) &&
                int.TryParse(getEnv(flatEnvName), NumberStyles.Integer, CultureInfo.InvariantCulture, out int envInt))
            {
                return envInt;
            }

            string? cfgRaw = ResolveValue(null, null, configKey);
            return int.TryParse(cfgRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out int cfgInt)
                ? cfgInt
                : defaultValue;
        }

        long ResolveLong(string? cliKey, string? flatEnvName, string configKey, long defaultValue)
        {
            if (cliKey is not null && p.GetLong(cliKey) is long cliLong)
            {
                return cliLong;
            }

            if (!string.IsNullOrWhiteSpace(flatEnvName) &&
                long.TryParse(getEnv(flatEnvName), NumberStyles.Integer, CultureInfo.InvariantCulture, out long envLong))
            {
                return envLong;
            }

            string? cfgRaw = ResolveValue(null, null, configKey);
            return long.TryParse(cfgRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out long cfgLong)
                ? cfgLong
                : defaultValue;
        }

        bool ResolveBool(string? cliKey, string? flatEnvName, string configKey, bool defaultValue)
        {
            if (cliKey is not null && p.Has(cliKey))
            {
                string? raw = p.Get(cliKey);
                if (bool.TryParse(raw, out bool b))
                {
                    return b;
                }

                return true;
            }

            if (!string.IsNullOrWhiteSpace(flatEnvName) &&
                bool.TryParse(getEnv(flatEnvName), out bool envBool))
            {
                return envBool;
            }

            string? cfgRaw = ResolveValue(null, null, configKey);
            return bool.TryParse(cfgRaw, out bool cfgBool) ? cfgBool : defaultValue;
        }

        string rawRole = ResolveValue(p.Get("role"), "MAGUIRE_ROLE", "Role") ?? "All";
        MaguireHostRole role = Enum.TryParse<MaguireHostRole>(rawRole, ignoreCase: true, out MaguireHostRole parsedRole)
            ? parsedRole
            : MaguireHostRole.All;

        string rawStorage = ResolveValue(p.Get("storage"), "MAGUIRE_STORAGE", "Storage") ?? "Sqlite";
        MaguireStorageProvider storage = string.Equals(rawStorage, "postgres", StringComparison.OrdinalIgnoreCase)
            ? MaguireStorageProvider.Postgres
            : MaguireStorageProvider.Sqlite;

        string? conn = ResolveValue(p.Get("connection"), "MAGUIRE_CONNECTION_STRING", "ConnectionString");
        if (string.IsNullOrWhiteSpace(conn))
        {
            if (storage == MaguireStorageProvider.Postgres)
            {
                throw new InvalidOperationException(
                    "PostgreSQL storage requires --connection, MAGUIRE_CONNECTION_STRING, or Maguire:ConnectionString.");
            }

            string dbPath = Path.Combine(Path.GetTempPath(), "maguire_host_default.db");
            conn = $"Data Source={dbPath};Mode=ReadWriteCreate;Cache=Shared";
        }

        string packagesRoot = ResolveValue(p.Get("packages-root"), "MAGUIRE_PACKAGES_ROOT", "PackagesRoot")
            ?? Path.Combine(Path.GetTempPath(), "maguire_packages");
        string httpHost = ResolveValue(p.Get("host"), "MAGUIRE_HTTP_HOST", "HttpHost") ?? "127.0.0.1";
        int httpPort = ResolveInt("port", "MAGUIRE_HTTP_PORT", "HttpPort", 8080);

        int? grpcPort = null;
        if (p.Has("grpc-port"))
        {
            grpcPort = p.GetInt("grpc-port") ?? 0;
        }
        else if (int.TryParse(getEnv("MAGUIRE_GRPC_PORT"), NumberStyles.Integer, CultureInfo.InvariantCulture, out int envGrpc))
        {
            grpcPort = envGrpc;
        }
        else if (int.TryParse(ResolveValue(null, null, "GrpcPort"), NumberStyles.Integer, CultureInfo.InvariantCulture, out int cfgGrpc))
        {
            grpcPort = cfgGrpc;
        }

        string workerId = ResolveValue(p.Get("worker-id"), "MAGUIRE_WORKER_ID", "WorkerId")
            ?? $"worker-{Environment.MachineName}";
        string? workerZone = ResolveValue(p.Get("zone"), "MAGUIRE_WORKER_ZONE", "WorkerZone");
        long incarnation = ResolveLong("incarnation", "MAGUIRE_WORKER_INCARNATION", "WorkerIncarnation", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        int concurrency = ResolveInt("concurrency", "MAGUIRE_WORKER_CONCURRENCY", "WorkerConcurrency", 8);

        string apiKeysEnvVar = ResolveValue(null, null, "Security:ApiKeysEnvVar") ?? "MAGUIRE_API_KEYS";
        string? apiKeys = ResolveValue(p.Get("api-keys"), apiKeysEnvVar, "Security:ApiKeys");

        string[] allowedLoopback = p.GetMany("allow-loopback");
        bool allowLoopbackWebhooks = ResolveBool("allow-loopback-webhooks", "MAGUIRE_ALLOW_INSECURE_LOOPBACK_WEBHOOKS", "AllowInsecureLoopbackWebhooks", false);
        bool printReady = p.Has("print-ready-json");
        int defaultWait = ResolveInt("default-wait-ms", "MAGUIRE_DEFAULT_WAIT_TIMEOUT_MS", "DefaultWaitTimeoutMs", 5000);
        int maxWait = ResolveInt("max-wait-ms", "MAGUIRE_MAX_WAIT_TIMEOUT_MS", "MaxWaitTimeoutMs", 30_000);
        int maxInline = ResolveInt("max-inline-bytes", "MAGUIRE_MAX_INLINE_RESULT_BYTES", "MaxInlineResultBytes", 256 * 1024);

        int partitions = ResolveInt("partitions", "MAGUIRE_PARTITIONS", "PartitionCount", 1);
        if (partitions < 1)
        {
            throw new InvalidOperationException("--partitions / MAGUIRE_PARTITIONS / Maguire:PartitionCount must be >= 1.");
        }

        string? secretMasterKey = ResolveValue(p.Get("secret-master-key"), "MAGUIRE_SECRET_MASTER_KEY", "SecretMasterKeyBase64");
        bool requirePersistentMasterKey = p.Has("allow-ephemeral-secret-key")
            ? false
            : ResolveBool(
                "require-persistent-master-key",
                "MAGUIRE_REQUIRE_PERSISTENT_MASTER_KEY",
                "Security:RequirePersistentMasterKey",
                defaultValue: storage == MaguireStorageProvider.Postgres);

        List<string> allowedArtifactRoots = [.. p.GetMany("allowed-artifact-root")];
        string? envArtifactRoots = ResolveValue(null, "MAGUIRE_ALLOWED_ARTIFACT_ROOTS", "Security:AllowedArtifactRoots");
        if (!string.IsNullOrWhiteSpace(envArtifactRoots))
        {
            foreach (string rootEntry in envArtifactRoots.Split([';', Path.PathSeparator], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                if (!string.IsNullOrWhiteSpace(rootEntry))
                {
                    allowedArtifactRoots.Add(rootEntry);
                }
            }
        }

        foreach (IConfigurationSection child in maguire.GetSection("Security:AllowedArtifactRoots").GetChildren())
        {
            if (string.IsNullOrWhiteSpace(child.Value))
            {
                continue;
            }

            string expanded = ExpandPlaceholders(child.Value, getEnv).Trim();
            if (!string.IsNullOrWhiteSpace(expanded))
            {
                allowedArtifactRoots.Add(expanded);
            }
        }

        string? coordinatorGrpcUrl = ResolveValue(p.Get("coordinator-grpc"), "MAGUIRE_COORDINATOR_GRPC_URL", "CoordinatorGrpcUrl");
        string? coordinatorGrpcToken = ResolveValue(p.Get("coordinator-token"), "MAGUIRE_COORDINATOR_TOKEN", "CoordinatorGrpcToken");

        // Observability
        string logProvider = ResolveValue(null, null, "Observability:LogProvider") ?? "Serilog";
        string? rawMinLevel = ResolveValue(null, "MAGUIRE_LOG_LEVEL", "Observability:MinimumLevel");
        LogEventLevel minLevel = !string.IsNullOrWhiteSpace(rawMinLevel) &&
                                 Enum.TryParse<LogEventLevel>(rawMinLevel, ignoreCase: true, out LogEventLevel parsedLevel)
            ? parsedLevel
            : LogEventLevel.Warning;
        int queueCap = ResolveInt(null, null, "Observability:BoundedQueueCapacity", 8192);
        int maxEvBytes = ResolveInt(null, null, "Observability:MaxEventBytes", 8192);
        long maxBufBytes = ResolveLong(null, null, "Observability:MaxBufferedBytes", 8L * 1024 * 1024);
        int flushMs = ResolveInt(null, null, "Observability:FlushTimeoutMs", 1000);
        string otlpEnvVar = ResolveValue(null, null, "Observability:OtlpEndpointEnvVar") ?? "OTEL_EXPORTER_OTLP_ENDPOINT";
        string? otlpEndpoint = getEnv(otlpEnvVar);
        bool hardwareSamplingEnabled = ResolveBool("enable-hardware-sampling", "MAGUIRE_HARDWARE_SAMPLING_ENABLED", "Observability:HardwareSamplingEnabled", false);
        int procSampleSec = Math.Max(1, ResolveInt("process-sample-interval-sec", "MAGUIRE_PROCESS_SAMPLE_INTERVAL_SEC", "Observability:ProcessSampleIntervalSeconds", 10));
        int volSampleSec = Math.Max(1, ResolveInt("volume-sample-interval-sec", "MAGUIRE_VOLUME_SAMPLE_INTERVAL_SEC", "Observability:VolumeSampleIntervalSeconds", 60));
        int hwSampleSec = Math.Max(1, ResolveInt("hardware-sample-interval-sec", "MAGUIRE_HARDWARE_SAMPLE_INTERVAL_SEC", "Observability:HardwareSampleIntervalSeconds", 60));
        string? localStagingVolPath = ResolveValue(p.Get("local-staging-volume-path"), "MAGUIRE_LOCAL_STAGING_VOLUME_PATH", "Observability:LocalStagingVolumePath");
        HostObservabilityConfig observability = new(
            logProvider,
            minLevel,
            queueCap,
            maxEvBytes,
            maxBufBytes,
            flushMs,
            otlpEndpoint,
            hardwareSamplingEnabled,
            procSampleSec,
            volSampleSec,
            hwSampleSec,
            localStagingVolPath);

        // Object Storage (Local vs S3)
        string objProvider = ResolveValue(p.Get("object-store"), "MAGUIRE_OBJECT_STORE", "ObjectStorage:Provider") ?? "Local";
        string s3StoreId = ResolveValue(p.Get("s3-store-id"), null, "ObjectStorage:StoreId") ?? "s3-default";
        string rawS3Kind = ResolveValue(p.Get("s3-provider-kind"), "MAGUIRE_S3_PROVIDER_KIND", "ObjectStorage:S3ProviderKind") ?? "AwsS3";
        S3StorageProviderKind s3Kind = Enum.TryParse<S3StorageProviderKind>(rawS3Kind, ignoreCase: true, out S3StorageProviderKind parsedS3Kind)
            ? parsedS3Kind
            : S3StorageProviderKind.AwsS3;
        string? s3Endpoint = ResolveValue(p.Get("s3-endpoint"), "MAGUIRE_S3_ENDPOINT", "ObjectStorage:EndpointUrl");
        string s3Region = ResolveValue(p.Get("s3-region"), "MAGUIRE_S3_REGION", "ObjectStorage:Region") ?? "us-east-1";
        string s3AccessEnvVar = ResolveValue(null, null, "ObjectStorage:AccessKeyEnvVar") ?? "MAGUIRE_S3_ACCESS_KEY";
        string s3SecretEnvVar = ResolveValue(null, null, "ObjectStorage:SecretKeyEnvVar") ?? "MAGUIRE_S3_SECRET_KEY";
        string? s3AccessKey = ResolveValue(p.Get("s3-access-key"), s3AccessEnvVar, "ObjectStorage:AccessKey");
        string? s3SecretKey = ResolveValue(p.Get("s3-secret-key"), s3SecretEnvVar, "ObjectStorage:SecretKey");
        bool s3PathStyle = ResolveBool("s3-force-path-style", null, "ObjectStorage:ForcePathStyle", !string.IsNullOrWhiteSpace(s3Endpoint));
        bool s3EnforceTenant = ResolveBool(null, null, "ObjectStorage:EnforceTenantNamespacing", true);
        bool s3OwnerApproval = ResolveBool(null, null, "ObjectStorage:OwnerApprovalGranted", false);
        HostObjectStorageConfig objectStorage = new(
            objProvider,
            s3StoreId,
            s3Kind,
            s3Endpoint,
            s3Region,
            s3AccessKey,
            s3SecretKey,
            s3PathStyle,
            s3EnforceTenant,
            s3OwnerApproval);

        // Redis Quota & Cache
        string? redisConn = ResolveValue(p.Get("redis"), "MAGUIRE_REDIS_CONNECTION", "Redis:ConnectionString");
        string? redisEnabledCfg = ResolveValue(null, "MAGUIRE_REDIS_ENABLED", "Redis:Enabled");
        bool redisEnabled =
            p.Has("redis") ||
            !string.IsNullOrWhiteSpace(getEnv("MAGUIRE_REDIS_CONNECTION")) ||
            (bool.TryParse(redisEnabledCfg, out bool cfgRedisEnabled)
                ? cfgRedisEnabled
                : !string.IsNullOrWhiteSpace(redisConn));
        string redisPrefix = ResolveValue(p.Get("redis-prefix"), "MAGUIRE_REDIS_PREFIX", "Redis:KeyPrefix")
            ?? "maguire:quota:default";
        HostRedisConfig redis = new(redisEnabled, redisConn, redisPrefix);

        // Messaging: RabbitMQ & Kafka
        string? rabbitHostCli = p.Get("rabbitmq-host");
        string? rabbitHostEnv = getEnv("MAGUIRE_RABBITMQ_HOST");
        string? rabbitEnabledCfg = ResolveValue(null, "MAGUIRE_RABBITMQ_ENABLED", "Messaging:RabbitMq:Enabled");
        bool rabbitEnabled =
            !string.IsNullOrWhiteSpace(rabbitHostCli) ||
            !string.IsNullOrWhiteSpace(rabbitHostEnv) ||
            (bool.TryParse(rabbitEnabledCfg, out bool cfgRabbitEnabled) && cfgRabbitEnabled);
        string rabbitHost = ResolveValue(rabbitHostCli, "MAGUIRE_RABBITMQ_HOST", "Messaging:RabbitMq:Host") ?? "127.0.0.1";
        int rabbitPort = ResolveInt("rabbitmq-port", "MAGUIRE_RABBITMQ_PORT", "Messaging:RabbitMq:Port", 5672);
        string rabbitVhost = ResolveValue(p.Get("rabbitmq-vhost"), null, "Messaging:RabbitMq:VirtualHost") ?? "/";
        string rabbitUserEnv = ResolveValue(null, null, "Messaging:RabbitMq:UserNameEnvVar") ?? "MAGUIRE_RABBITMQ_USER";
        string rabbitPassEnv = ResolveValue(null, null, "Messaging:RabbitMq:PasswordEnvVar") ?? "MAGUIRE_RABBITMQ_PASSWORD";
        string rabbitUser = ResolveValue(p.Get("rabbitmq-user"), rabbitUserEnv, "Messaging:RabbitMq:UserName") ?? "guest";
        string rabbitPass = ResolveValue(p.Get("rabbitmq-password"), rabbitPassEnv, "Messaging:RabbitMq:Password") ?? "guest";
        string rabbitExchange = ResolveValue(p.Get("rabbitmq-exchange"), null, "Messaging:RabbitMq:DefaultExchange") ?? "";

        string? kafkaBrokersCli = p.Get("kafka-brokers");
        string? kafkaBrokersEnv = getEnv("MAGUIRE_KAFKA_BROKERS");
        string? kafkaEnabledCfg = ResolveValue(null, "MAGUIRE_KAFKA_ENABLED", "Messaging:Kafka:Enabled");
        bool kafkaEnabled =
            !string.IsNullOrWhiteSpace(kafkaBrokersCli) ||
            !string.IsNullOrWhiteSpace(kafkaBrokersEnv) ||
            (bool.TryParse(kafkaEnabledCfg, out bool cfgKafkaEnabled) && cfgKafkaEnabled);
        string kafkaBrokers = ResolveValue(kafkaBrokersCli, "MAGUIRE_KAFKA_BROKERS", "Messaging:Kafka:BootstrapServers") ?? "127.0.0.1:9092";
        string kafkaClientId = ResolveValue(p.Get("kafka-client-id"), null, "Messaging:Kafka:ClientId") ?? "maguire-host";

        HostMessagingConfig messaging = new(
            new HostRabbitMqConfig(rabbitEnabled, rabbitHost, rabbitPort, rabbitVhost, rabbitUser, rabbitPass, rabbitExchange),
            new HostKafkaConfig(kafkaEnabled, kafkaBrokers, kafkaClientId));

        string rawTraceLevel = ResolveValue(p.Get("http-trace-level"), "MAGUIRE_HTTP_TRACE_LEVEL", "HttpTrace:CaptureLevel") ?? "Full";
        HttpTraceCaptureLevel traceLevel = Enum.TryParse<HttpTraceCaptureLevel>(rawTraceLevel, ignoreCase: true, out HttpTraceCaptureLevel parsedTraceLevel)
            ? parsedTraceLevel
            : HttpTraceCaptureLevel.Full;
        int traceMaxBodyBytes = Math.Max(0, ResolveInt("http-trace-max-body-bytes", "MAGUIRE_HTTP_TRACE_MAX_BODY_BYTES", "HttpTrace:MaxCapturedBodyBytes", HttpTraceOptions.DefaultMaxCapturedBodyBytes));
        int traceRetentionDays = Math.Max(1, ResolveInt("http-trace-retention-days", "MAGUIRE_HTTP_TRACE_RETENTION_DAYS", "HttpTrace:RetentionDays", HttpTraceOptions.DefaultRetentionDays));
        bool traceAutoPurge = ResolveBool("http-trace-auto-purge", "MAGUIRE_HTTP_TRACE_AUTO_PURGE", "HttpTrace:AutoPurgeEnabled", false);
        HttpTraceOptions httpTraceOptions = new()
        {
            CaptureLevel = traceLevel,
            MaxCapturedBodyBytes = traceMaxBodyBytes,
            RetentionDays = traceRetentionDays,
            AutoPurgeEnabled = traceAutoPurge,
        };

        bool jsEnabled = ResolveBool("enable-js-sandbox", "MAGUIRE_JS_SANDBOX_ENABLED", "JsSandbox:Enabled", false);
        string jsNodeExecutable = ResolveValue(p.Get("js-node-path"), "MAGUIRE_JS_NODE_PATH", "JsSandbox:NodeExecutable") ?? "node";
        string? jsRunnerPath = ResolveValue(p.Get("js-runner-path"), "MAGUIRE_JS_RUNNER_PATH", "JsSandbox:RunnerScriptPath");
        int jsMaxProcesses = Math.Max(1, ResolveInt("js-max-processes", "MAGUIRE_JS_MAX_PROCESSES", "JsSandbox:MaxProcesses", 4));
        int jsMaxTimeoutMs = Math.Max(50, ResolveInt("js-max-timeout-ms", "MAGUIRE_JS_MAX_TIMEOUT_MS", "JsSandbox:MaxTimeoutMs", 3000));
        int jsMaxMemoryMb = Math.Max(32, ResolveInt("js-max-memory-mb", "MAGUIRE_JS_MAX_MEMORY_MB", "JsSandbox:MaxMemoryMb", 256));
        bool jsEnablePermission = ResolveBool("js-enable-permission", "MAGUIRE_JS_ENABLE_PERMISSION", "JsSandbox:EnablePermissionFlag", true);
        HostJsSandboxConfig jsSandboxConfig = new(
            jsEnabled,
            jsNodeExecutable,
            jsRunnerPath,
            jsMaxProcesses,
            jsMaxTimeoutMs,
            jsMaxMemoryMb,
            jsEnablePermission);

        string? playwrightExecutablePath = ResolveValue(
            p.Get("playwright-executable"),
            "MAGUIRE_PLAYWRIGHT_EXECUTABLE",
            "Playwright:ExecutablePath");

        return new HostLaunchConfig(
            role,
            storage,
            conn,
            packagesRoot,
            httpHost,
            httpPort,
            grpcPort,
            workerId,
            incarnation,
            concurrency,
            apiKeys,
            allowedLoopback,
            allowLoopbackWebhooks,
            printReady,
            defaultWait,
            maxWait,
            maxInline,
            partitions,
            secretMasterKey,
            coordinatorGrpcUrl,
            coordinatorGrpcToken,
            observability,
            objectStorage,
            redis,
            messaging,
            allowedArtifactRoots,
            requirePersistentMasterKey,
            httpTraceOptions,
            workerZone,
            jsSandboxConfig,
            playwrightExecutablePath);
    }

    internal static string ExpandPlaceholders(string raw, Func<string, string?> getEnv)
    {
        if (string.IsNullOrEmpty(raw) || !raw.Contains("${", StringComparison.Ordinal))
        {
            return raw;
        }

        return EnvVarPlaceholderRegex().Replace(raw, match =>
        {
            string varName = match.Groups[1].Value;
            return getEnv(varName) ?? string.Empty;
        });
    }

    internal sealed class ParsedCliArgs
    {
        private readonly Dictionary<string, List<string>> _options = new(StringComparer.OrdinalIgnoreCase);
        public List<string> Positional { get; } = [];

        public static ParsedCliArgs Parse(string[] args)
        {
            ParsedCliArgs parsed = new();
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
        public string? Get(string key) => _options.TryGetValue(key, out List<string>? list) && list.Count > 0 ? list[^1] : null;
        public string[] GetMany(string key) => _options.TryGetValue(key, out List<string>? list) ? list.ToArray() : [];
        public int? GetInt(string key) => int.TryParse(Get(key), NumberStyles.Integer, CultureInfo.InvariantCulture, out int v) ? v : null;
        public long? GetLong(string key) => long.TryParse(Get(key), NumberStyles.Integer, CultureInfo.InvariantCulture, out long v) ? v : null;
    }
}
