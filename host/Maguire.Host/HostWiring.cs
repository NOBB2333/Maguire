using System.Collections.Concurrent;
using System.Net;
using System.Text.Json;
using Amazon.Runtime;
using Confluent.Kafka;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Assets;
using Maguire.Cluster;
using Maguire.Coordination.Redis;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Hosting.Api;
using Maguire.Hosting.Grpc;
using Maguire.Hosting.Observability;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Server;
using Maguire.Messaging.Kafka;
using Maguire.Messaging.RabbitMq;
using Maguire.Persistence.PostgreSql;
using Maguire.Persistence.Sqlite;
using Maguire.Runtime.Execution;
using Maguire.Runtime.Observability;
using Maguire.Runtime.Session;
using Maguire.Scheduling;
using Maguire.Storage.Local;
using Maguire.Storage.S3;
using Maguire.Transport.Downloader;
using Maguire.Transport.Http;
using Maguire.Transport.Playwright;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Maguire.JsSandbox.Node;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using RabbitMQ.Client;
using Serilog.Core;
using Serilog.Events;
using StackExchange.Redis;

namespace Maguire.Host;

internal sealed record HostLaunchConfig(
    MaguireHostRole Role,
    MaguireStorageProvider Storage,
    string ConnectionString,
    string PackagesRoot,
    string HttpHost,
    int HttpPort,
    int? GrpcPort,
    string WorkerId,
    long WorkerIncarnation,
    int WorkerConcurrency,
    string? ApiKeysEncoded,
    IReadOnlyList<string> AllowedLoopbackAuthorities,
    bool AllowInsecureLoopbackWebhooks,
    bool PrintReadyJson,
    int DefaultWaitTimeoutMs,
    int MaxWaitTimeoutMs,
    int MaxInlineResultBytes,
    int PartitionCount = 1,
    string? SecretMasterKeyBase64 = null,
    string? CoordinatorGrpcUrl = null,
    string? CoordinatorGrpcToken = null,
    HostObservabilityConfig? Observability = null,
    HostObjectStorageConfig? ObjectStorage = null,
    HostRedisConfig? Redis = null,
    HostMessagingConfig? Messaging = null,
    IReadOnlyList<string>? AllowedArtifactRoots = null,
    bool RequirePersistentMasterKey = false,
    HttpTraceOptions? HttpTrace = null,
    string? WorkerZone = null,
    HostJsSandboxConfig? JsSandbox = null,
    string? PlaywrightExecutablePath = null);

internal static class HostWiring
{
    public static async Task<int> RunServerAsync(HostLaunchConfig config, CancellationToken ct = default)
    {
        if (config.Storage == MaguireStorageProvider.Postgres)
        {
            await PostgresDatabaseMigrator.MigrateAsync(config.ConnectionString, ct).ConfigureAwait(false);
        }
        else
        {
            await SqliteDatabaseMigrator.MigrateAsync(config.ConnectionString, ct).ConfigureAwait(false);
        }

        Directory.CreateDirectory(config.PackagesRoot);
        string assetsRoot = Path.GetFullPath(Path.Combine(config.PackagesRoot, "..", "assets"));
        string segmentsRoot = Path.GetFullPath(Path.Combine(config.PackagesRoot, "..", "segments"));
        Directory.CreateDirectory(assetsRoot);
        Directory.CreateDirectory(segmentsRoot);

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();

        ConfigureServices(builder.Services, config);

        bool enableHttp = config.Role is MaguireHostRole.Api or MaguireHostRole.All;
        bool enableGrpc = config.GrpcPort.HasValue &&
                          config.Role is MaguireHostRole.Api or MaguireHostRole.Coordinator or MaguireHostRole.All;
        IPAddress listenIp = IPAddress.TryParse(config.HttpHost, out IPAddress? parsedIp) ? parsedIp : IPAddress.Loopback;

        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            if (enableHttp)
            {
                kestrel.Listen(listenIp, config.HttpPort, o => o.Protocols = HttpProtocols.Http1);
            }
            else
            {
                // Coordinator/Worker-only roles bind the configured HttpHost (default 127.0.0.1; 0.0.0.0 in K8s) for health probes.
                kestrel.Listen(listenIp, config.HttpPort, o => o.Protocols = HttpProtocols.Http1);
            }

            if (enableGrpc)
            {
                kestrel.Listen(listenIp, config.GrpcPort!.Value, o => o.Protocols = HttpProtocols.Http2);
            }
        });

        await using WebApplication app = builder.Build();

        // Fail fast at startup before binding/readiness if RequirePersistentMasterKey is violated,
        // and ensure ephemeral master key warnings always emit at boot across all host roles.
        _ = app.Services.GetRequiredService<ITenantSecretVault>();

        // Idempotent V13 startup backfill when dataset_registry is empty while runtime.result has existing rows.
        if (config.Role is MaguireHostRole.Api or MaguireHostRole.All)
        {
            IDatasetStore? datasetStore = app.Services.GetService<IDatasetStore>();
            if (datasetStore is not null)
            {
                IReadOnlyList<DatasetRegistryEntry> existingDatasets = await datasetStore
                    .ListDatasetsAsync(allowedTenantIds: null, tenantId: null, ct)
                    .ConfigureAwait(false);
                if (existingDatasets.Count == 0)
                {
                    _ = await datasetStore.BackfillFromResultsAsync(ct).ConfigureAwait(false);
                }
            }
        }

        if (enableHttp)
        {
            app.UseExceptionHandler(errApp => errApp.Run(async context =>
            {
                Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature? feat =
                    context.Features.Get<Microsoft.AspNetCore.Diagnostics.IExceptionHandlerFeature>();
                if (feat?.Error is not null)
                {
                    ILoggerFactory? loggerFactory = context.RequestServices.GetService<ILoggerFactory>();
                    ILogger? logger = loggerFactory?.CreateLogger("Maguire.Host.UnhandledException");
                    string sanitized = LogRedactor.SanitizeException(feat.Error, 512);
                    logger?.LogError("Unhandled HTTP exception on {Method} {Path}: {Error}", context.Request.Method, context.Request.Path.Value, sanitized);
                }

                context.Response.StatusCode = StatusCodes.Status500InternalServerError;
                context.Response.ContentType = "application/problem+json";
                Microsoft.AspNetCore.Mvc.ProblemDetails problem = new()
                {
                    Type = "https://maguire.dev/problems/500",
                    Title = "Internal Server Error",
                    Status = StatusCodes.Status500InternalServerError,
                    Detail = "An internal server error occurred.",
                    Instance = context.Request.Path.Value,
                };
                problem.Extensions["traceId"] = System.Diagnostics.Activity.Current?.Id ?? context.TraceIdentifier;
                await context.Response.WriteAsJsonAsync(problem, context.RequestAborted).ConfigureAwait(false);
            }));
            app.UseMaguireOpenControlAuth();
            app.MapMaguireOpenControlEndpoints();
        }
        else
        {
            app.MapGet("/health/live", () => Results.Ok(new { status = "live", role = config.Role.ToString().ToLowerInvariant() }));
            app.MapGet("/health/ready", async (IOpenControlStore store, ILoggerFactory loggerFactory, CancellationToken probeCt) =>
            {
                try
                {
                    await store.CheckConnectivityAsync(probeCt).ConfigureAwait(false);
                    return Results.Ok(new { status = "ready", role = config.Role.ToString().ToLowerInvariant() });
                }
                catch (Exception ex)
                {
                    ILogger logger = loggerFactory.CreateLogger("Maguire.Host.Health");
                    logger.LogWarning(
                        "Readiness probe failed on {Role}: {Error}",
                        config.Role.ToString().ToLowerInvariant(),
                        LogRedactor.SanitizeException(ex, 256));
                    return Results.Problem(new Microsoft.AspNetCore.Mvc.ProblemDetails
                    {
                        Status = StatusCodes.Status503ServiceUnavailable,
                        Title = "Service Unavailable",
                        Detail = "Authoritative database readiness check failed.",
                        Type = "https://maguire.dev/problems/503",
                        Instance = "/health/ready",
                    });
                }
            });
            if (enableGrpc)
            {
                app.MapMaguireClusterGrpcEndpoint();
            }
        }

        await app.StartAsync(ct).ConfigureAwait(false);

        IServerAddressesFeature? addresses = app.Services.GetRequiredService<Microsoft.AspNetCore.Hosting.Server.IServer>().Features.Get<IServerAddressesFeature>();
        string[] boundAddresses = addresses?.Addresses.ToArray() ?? [];
        if (config.PrintReadyJson)
        {
            string? httpUrl = boundAddresses.Length > 0 ? boundAddresses[0] : null;
            string? grpcUrl = boundAddresses.Length > 1 ? boundAddresses[1] : null;
            Console.WriteLine(JsonSerializer.Serialize(new
            {
                @event = "ready",
                role = config.Role.ToString().ToLowerInvariant(),
                storage = config.Storage.ToString().ToLowerInvariant(),
                httpUrl,
                grpcUrl,
            }));
            Console.Out.Flush();
        }

        await app.WaitForShutdownAsync(ct).ConfigureAwait(false);
        return 0;
    }

    internal static (MaguireApiSecurityOptions SecurityOptions, MaguireServerOptions ServerOptions) ConfigureServices(
        IServiceCollection services,
        HostLaunchConfig config)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(config);

        string assetsRoot = Path.GetFullPath(Path.Combine(config.PackagesRoot, "..", "assets"));
        string segmentsRoot = Path.GetFullPath(Path.Combine(config.PackagesRoot, "..", "segments"));

        MaguireApiSecurityOptions securityOptions = new();
        securityOptions.LoadFromEncodedString(config.ApiKeysEncoded ?? Environment.GetEnvironmentVariable("MAGUIRE_API_KEYS"));

        MaguireServerOptions serverOptions = new()
        {
            Role = config.Role,
            Storage = config.Storage,
            PackagesRoot = config.PackagesRoot,
            AssetsRoot = assetsRoot,
            SegmentsRoot = segmentsRoot,
            WorkerId = config.WorkerId,
            WorkerZone = config.WorkerZone,
            WorkerIncarnation = config.WorkerIncarnation,
            WorkerConcurrency = config.WorkerConcurrency,
            AllowedLoopbackAuthorities = config.AllowedLoopbackAuthorities,
            AllowInsecureLoopbackWebhooks = config.AllowInsecureLoopbackWebhooks,
            DefaultWaitTimeoutMs = config.DefaultWaitTimeoutMs,
            MaxWaitTimeoutMs = config.MaxWaitTimeoutMs,
            MaxInlineResultBytes = config.MaxInlineResultBytes,
            PartitionCount = Math.Max(1, config.PartitionCount),
            SecretMasterKeyBase64 = config.SecretMasterKeyBase64 ?? Environment.GetEnvironmentVariable("MAGUIRE_SECRET_MASTER_KEY"),
            RequirePersistentMasterKey = config.RequirePersistentMasterKey,
            AllowedArtifactRoots = config.AllowedArtifactRoots ?? Array.Empty<string>(),
            HttpTrace = config.HttpTrace ?? new HttpTraceOptions(),
        };

        HostObservabilityConfig obs = config.Observability ?? new HostObservabilityConfig();
        services.AddMaguireObservability(
            new BoundedSerilogOptions
            {
                Provider = obs.LogProvider,
                QueueCapacity = obs.BoundedQueueCapacity,
                MaxEventBytes = obs.MaxEventBytes,
                MaxBufferedBytes = obs.MaxBufferedBytes,
                FlushTimeoutMs = obs.FlushTimeoutMs,
            },
            new StderrTextWriterSink(),
            obs.MinimumLevel);

        services.AddMaguireOpenControlApi(securityOptions, serverOptions);

        // F03/F04: Shared browser session & active download registries
        services.AddSingleton<IBrowserSessionTracker, BrowserSessionRegistry>();
        services.AddSingleton<IActiveDownloadTracker, ActiveDownloadRegistry>();

        // M01/M02: Non-overlapping process, optional local staging volume, and default-off Hardware.Info samplers
        if (config.Role is MaguireHostRole.Worker or MaguireHostRole.All)
        {
            services.AddSingleton<ProcessResourceSampler>(sp =>
                new ProcessResourceSampler(
                    TimeSpan.FromSeconds(Math.Max(1, obs.ProcessSampleIntervalSeconds)),
                    logger: sp.GetService<ILogger<ProcessResourceSampler>>()));
            services.AddSingleton<IProcessResourceMetricsSource>(sp => sp.GetRequiredService<ProcessResourceSampler>());
            services.AddHostedService(sp => sp.GetRequiredService<ProcessResourceSampler>());

            if (!string.IsNullOrWhiteSpace(obs.LocalStagingVolumePath))
            {
                services.AddSingleton<LocalVolumeSampler>(sp =>
                    new LocalVolumeSampler(
                        obs.LocalStagingVolumePath!,
                        TimeSpan.FromSeconds(Math.Max(1, obs.VolumeSampleIntervalSeconds)),
                        logger: sp.GetService<ILogger<LocalVolumeSampler>>()));
                services.AddSingleton<ILocalVolumeMetricsSource>(sp => sp.GetRequiredService<LocalVolumeSampler>());
                services.AddHostedService(sp => sp.GetRequiredService<LocalVolumeSampler>());
            }

            if (obs.HardwareSamplingEnabled)
            {
                services.AddSingleton<HardwareInfoSampler>(sp =>
                    new HardwareInfoSampler(
                        TimeSpan.FromSeconds(Math.Max(1, obs.HardwareSampleIntervalSeconds)),
                        logger: sp.GetService<ILogger<HardwareInfoSampler>>()));
                services.AddSingleton<IHostHardwareMetricsSource>(sp => sp.GetRequiredService<HardwareInfoSampler>());
                services.AddHostedService(sp => sp.GetRequiredService<HardwareInfoSampler>());
            }
        }

        RegisterStores(services, config, serverOptions, securityOptions);
        RegisterRuntimeEngines(services, config, serverOptions);

        if (config.Role is MaguireHostRole.Worker or MaguireHostRole.All)
        {
            services.AddHostedService<MaguireWorkerHostedService>();
        }

        if (config.Role is MaguireHostRole.Coordinator or MaguireHostRole.All)
        {
            services.AddHostedService<MaguireCoordinatorHostedService>();
        }

        return (securityOptions, serverOptions);
    }

    private static void RegisterStores(
        IServiceCollection services,
        HostLaunchConfig config,
        MaguireServerOptions serverOptions,
        MaguireApiSecurityOptions securityOptions)
    {
        bool redisEnabled = config.Redis?.Enabled == true;
        bool useRemoteGrpcWorker = config.Role == MaguireHostRole.Worker &&
                                   !string.IsNullOrWhiteSpace(config.CoordinatorGrpcUrl);

        if (config.Storage == MaguireStorageProvider.Postgres)
        {
            NpgsqlDataSource dataSource = NpgsqlDataSource.Create(config.ConnectionString);
            services.AddSingleton(dataSource);
            services.AddSingleton<PostgresDatasetStore>(sp => new PostgresDatasetStore(sp.GetRequiredService<NpgsqlDataSource>()));
            services.AddSingleton<IDatasetStore>(sp => sp.GetRequiredService<PostgresDatasetStore>());
            services.AddSingleton<PostgresHttpExchangeStore>(sp => new PostgresHttpExchangeStore(sp.GetRequiredService<NpgsqlDataSource>()));
            if (!useRemoteGrpcWorker)
            {
                services.AddSingleton<IHttpExchangeStore>(sp => sp.GetRequiredService<PostgresHttpExchangeStore>());
            }

            services.AddSingleton<PostgresFrontierStore>(sp => new PostgresFrontierStore(
                sp.GetRequiredService<NpgsqlDataSource>(),
                new PostgresFrontierStoreOptions { PartitionCount = Math.Max(1, serverOptions.PartitionCount) },
                sp.GetRequiredService<PostgresDatasetStore>()));
            if (!useRemoteGrpcWorker)
            {
                services.AddSingleton<IFrontierStore>(sp => sp.GetRequiredService<PostgresFrontierStore>());
            }

            services.AddSingleton<IRunStore>(sp => sp.GetRequiredService<PostgresFrontierStore>());
            services.AddSingleton<IIdBlockStore>(sp => sp.GetRequiredService<PostgresFrontierStore>());
            services.AddSingleton<IL3BlockStore>(sp => sp.GetRequiredService<PostgresFrontierStore>());
            services.AddSingleton<IAssetCatalogStore>(sp => new PostgresAssetCatalogStore(sp.GetRequiredService<NpgsqlDataSource>()));
            services.AddSingleton<IPluginRegistryStore>(sp => new PostgresPluginRegistryStore(sp.GetRequiredService<NpgsqlDataSource>()));
            services.AddSingleton<PostgresOpenControlStore>(sp => new PostgresOpenControlStore(sp.GetRequiredService<NpgsqlDataSource>()));
            services.AddSingleton<IOpenControlStore>(sp => sp.GetRequiredService<PostgresOpenControlStore>());
            services.AddSingleton<ITenantSecretStore>(sp => sp.GetRequiredService<PostgresOpenControlStore>());
            services.AddSingleton<PostgresDeliveryStore>(sp => new PostgresDeliveryStore(sp.GetRequiredService<NpgsqlDataSource>()));
            services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<PostgresDeliveryStore>());
            services.AddSingleton<ISubscriptionStore>(sp => sp.GetRequiredService<PostgresDeliveryStore>());
            if (!redisEnabled)
            {
                services.AddSingleton<IQuotaGrantAuthority>(sp => new PostgresQuotaGrantAuthority(sp.GetRequiredService<NpgsqlDataSource>()));
            }

            services.AddSingleton<ITriggerStore>(sp => new PostgresTriggerStore(
                sp.GetRequiredService<NpgsqlDataSource>(),
                partitionCount: Math.Max(1, serverOptions.PartitionCount)));
            services.AddSingleton<ICoordinatorSweepLock>(sp => new PostgresCoordinatorSweepLock(sp.GetRequiredService<NpgsqlDataSource>()));
            if (!useRemoteGrpcWorker)
            {
                services.AddSingleton<PostgresClusterCoordinator>(sp => new PostgresClusterCoordinator(sp.GetRequiredService<NpgsqlDataSource>()));
                services.AddSingleton<IClusterCoordinator>(sp => sp.GetRequiredService<PostgresClusterCoordinator>());
                services.AddSingleton<IClusterPartitionRebalancer>(sp => sp.GetRequiredService<PostgresClusterCoordinator>());
                services.AddSingleton<IPlacementReservationStore>(sp => sp.GetRequiredService<PostgresClusterCoordinator>());
                services.AddSingleton<PlacementEngine>(sp => new PlacementEngine(sp.GetRequiredService<IPlacementReservationStore>()));
            }
        }
        else
        {
            services.AddSingleton<SqliteDatasetStore>(_ => new SqliteDatasetStore(config.ConnectionString));
            services.AddSingleton<IDatasetStore>(sp => sp.GetRequiredService<SqliteDatasetStore>());
            services.AddSingleton<SqliteHttpExchangeStore>(_ => new SqliteHttpExchangeStore(config.ConnectionString));
            if (!useRemoteGrpcWorker)
            {
                services.AddSingleton<IHttpExchangeStore>(sp => sp.GetRequiredService<SqliteHttpExchangeStore>());
            }

            services.AddSingleton(sp => new SqliteFrontierStore(
                config.ConnectionString,
                new SqliteFrontierStoreOptions { PartitionCount = Math.Max(1, serverOptions.PartitionCount) },
                sp.GetRequiredService<SqliteDatasetStore>()));
            if (!useRemoteGrpcWorker)
            {
                services.AddSingleton<IFrontierStore>(sp => sp.GetRequiredService<SqliteFrontierStore>());
            }

            services.AddSingleton<IRunStore>(sp => sp.GetRequiredService<SqliteFrontierStore>());
            services.AddSingleton<IIdBlockStore>(sp => sp.GetRequiredService<SqliteFrontierStore>());
            services.AddSingleton<IL3BlockStore>(sp => sp.GetRequiredService<SqliteFrontierStore>());
            services.AddSingleton<IAssetCatalogStore>(_ => new SqliteAssetCatalogStore(config.ConnectionString));
            services.AddSingleton<IPluginRegistryStore>(_ => new SqlitePluginRegistryStore(config.ConnectionString));
            services.AddSingleton<SqliteOpenControlStore>(_ => new SqliteOpenControlStore(config.ConnectionString));
            services.AddSingleton<IOpenControlStore>(sp => sp.GetRequiredService<SqliteOpenControlStore>());
            services.AddSingleton<ITenantSecretStore>(sp => sp.GetRequiredService<SqliteOpenControlStore>());
            services.AddSingleton(new SqliteDeliveryStore(config.ConnectionString));
            services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<SqliteDeliveryStore>());
            services.AddSingleton<ISubscriptionStore>(sp => sp.GetRequiredService<SqliteDeliveryStore>());
            if (!redisEnabled)
            {
                services.AddSingleton<IQuotaGrantAuthority>(_ => new InMemoryQuotaGrantAuthority());
            }

            services.AddSingleton<ITriggerStore>(_ => new SqliteTriggerStore(
                config.ConnectionString,
                partitionCount: Math.Max(1, serverOptions.PartitionCount)));
            if (!useRemoteGrpcWorker)
            {
                services.AddSingleton<SqliteClusterCoordinator>(_ => new SqliteClusterCoordinator(config.ConnectionString));
                services.AddSingleton<IClusterCoordinator>(sp => sp.GetRequiredService<SqliteClusterCoordinator>());
                services.AddSingleton<IClusterPartitionRebalancer>(sp => sp.GetRequiredService<SqliteClusterCoordinator>());
                services.AddSingleton<IPlacementReservationStore>(sp => sp.GetRequiredService<SqliteClusterCoordinator>());
                services.AddSingleton<PlacementEngine>(sp => new PlacementEngine(sp.GetRequiredService<IPlacementReservationStore>()));
            }
        }

        if (useRemoteGrpcWorker)
        {
            string? coordinatorToken = !string.IsNullOrWhiteSpace(config.CoordinatorGrpcToken)
                ? config.CoordinatorGrpcToken
                : ResolveClusterWriteToken(securityOptions);

            services.AddSingleton<GrpcClusterClient>(_ => new GrpcClusterClient(new GrpcClusterClientOptions
            {
                BaseAddress = new Uri(config.CoordinatorGrpcUrl!, UriKind.Absolute),
                BearerToken = coordinatorToken,
            }));
            services.AddSingleton<IClusterCoordinator>(sp => sp.GetRequiredService<GrpcClusterClient>());
            services.AddSingleton<GrpcRemoteFrontierDataPlane>(sp => new GrpcRemoteFrontierDataPlane(
                sp.GetRequiredService<GrpcClusterClient>(),
                new WorkerIdentity(new WorkerId(serverOptions.WorkerId), serverOptions.WorkerIncarnation)));
            services.AddSingleton<IFrontierStore>(sp => sp.GetRequiredService<GrpcRemoteFrontierDataPlane>());
            services.AddSingleton<IHttpExchangeStore>(sp => new GrpcRemoteHttpExchangeStore(
                sp.GetRequiredService<GrpcClusterClient>(),
                new WorkerIdentity(new WorkerId(serverOptions.WorkerId), serverOptions.WorkerIncarnation)));
        }

        if (redisEnabled)
        {
            HostRedisConfig redisCfg = config.Redis!;
            if (string.IsNullOrWhiteSpace(redisCfg.ConnectionString))
            {
                throw new InvalidOperationException("Redis is enabled, but Redis:ConnectionString / --redis is empty.");
            }

            services.AddSingleton<IConnectionMultiplexer>(_ =>
            {
                ConfigurationOptions redisOptions = ConfigurationOptions.Parse(redisCfg.ConnectionString);
                redisOptions.AbortOnConnectFail = false;
                return ConnectionMultiplexer.Connect(redisOptions);
            });
            services.AddSingleton<IRedisQuotaDatabase>(sp =>
                new StackExchangeRedisQuotaDatabase(sp.GetRequiredService<IConnectionMultiplexer>(), ownsMultiplexer: false));
            services.AddSingleton<RedisQuotaAndCacheAdapter>(sp =>
                new RedisQuotaAndCacheAdapter(
                    sp.GetRequiredService<IRedisQuotaDatabase>(),
                    new RedisQuotaOptions { HashSlotTag = redisCfg.KeyPrefix }));
            services.AddSingleton<IQuotaGrantAuthority>(sp => sp.GetRequiredService<RedisQuotaAndCacheAdapter>());
            services.AddSingleton<IQuotaPolicyChangeNotifier>(sp => sp.GetRequiredService<RedisQuotaAndCacheAdapter>());
        }

        services.AddSingleton<CronTriggerEngine>(sp =>
            new CronTriggerEngine(sp.GetRequiredService<ITriggerStore>()));
        services.AddSingleton<ITriggerEngine>(sp => sp.GetRequiredService<CronTriggerEngine>());
    }

    private static void RegisterRuntimeEngines(
        IServiceCollection services,
        HostLaunchConfig config,
        MaguireServerOptions serverOptions)
    {
        services.AddSingleton<IJsSandbox>(sp =>
        {
            HostJsSandboxConfig? jsCfg = config.JsSandbox;
            if (jsCfg is null || !jsCfg.Enabled)
            {
                return DisabledJsSandbox.Instance;
            }

            ILogger<NodeJsSandbox>? jsLogger = sp.GetService<ILogger<NodeJsSandbox>>();
            return new NodeJsSandbox(
                new NodeJsSandboxOptions
                {
                    Enabled = true,
                    NodeExecutable = jsCfg.NodeExecutable,
                    RunnerScriptPath = jsCfg.RunnerScriptPath,
                    MaxProcesses = jsCfg.MaxProcesses,
                    MaxTimeoutMs = jsCfg.MaxTimeoutMs,
                    MaxMemoryMb = jsCfg.MaxMemoryMb,
                    EnablePermissionFlag = jsCfg.EnablePermissionFlag,
                },
                jsLogger is null ? null : msg => jsLogger.LogInformation("{JsSandboxMessage}", msg));
        });
        services.AddSingleton<HostCapabilityProvider>(sp =>
            new HostCapabilityProvider(
                sp.GetRequiredService<PlaywrightBrowserTransport>(),
                sp.GetRequiredService<IJsSandbox>()));
        services.AddSingleton<IHostCapabilityProvider>(sp => sp.GetRequiredService<HostCapabilityProvider>());
        services.AddHostedService(sp => sp.GetRequiredService<HostCapabilityProvider>());
        services.AddSingleton<CollectibleAlcPluginLoader>(sp =>
            new CollectibleAlcPluginLoader(
                jsSandbox: sp.GetRequiredService<IJsSandbox>(),
                hostCapabilitiesProvider: () =>
                    sp.GetRequiredService<IHostCapabilityProvider>().GetRuntimeCapabilities()));
        services.AddSingleton<AuthoritativePluginRegistry>(sp =>
            new AuthoritativePluginRegistry(
                sp.GetRequiredService<IPluginRegistryStore>(),
                sp.GetRequiredService<CollectibleAlcPluginLoader>()));

        services.AddSingleton<IResourceGovernor>(sp =>
        {
            int jsSlots = config.JsSandbox is { Enabled: true, MaxProcesses: > 0 } cfg
                ? cfg.MaxProcesses
                : 4;
            return new ClusterResourceGovernor(
                new WorkerIdentity(new WorkerId(serverOptions.WorkerId), serverOptions.WorkerIncarnation),
                sp.GetRequiredService<IQuotaGrantAuthority>(),
                new ClusterResourceGovernorOptions
                {
                    BrowserSessionTracker = sp.GetRequiredService<IBrowserSessionTracker>(),
                    ConcurrencyOptions = new MaguireConcurrencyOptions
                    {
                        Pipeline = new PipelineSlotOptions
                        {
                            JsSandboxSlots = jsSlots,
                        },
                    },
                });
        });

        services.AddSingleton<ISessionManager, InMemorySessionManager>();
        string assetsRoot = string.IsNullOrWhiteSpace(serverOptions.AssetsRoot)
            ? Path.GetFullPath(Path.Combine(serverOptions.PackagesRoot, "..", "assets"))
            : serverOptions.AssetsRoot;
        string segmentsRoot = string.IsNullOrWhiteSpace(serverOptions.SegmentsRoot)
            ? Path.GetFullPath(Path.Combine(serverOptions.PackagesRoot, "..", "segments"))
            : serverOptions.SegmentsRoot;
        Directory.CreateDirectory(assetsRoot);
        Directory.CreateDirectory(segmentsRoot);

        services.AddSingleton<HttpTransport>(_ =>
        {
            EndpointSecurityPolicy policy = new()
            {
                AllowedLoopbackAuthorities = new HashSet<string>(
                    serverOptions.AllowedLoopbackAuthorities,
                    StringComparer.OrdinalIgnoreCase),
            };
            return new HttpTransport(new HttpTransportOptions(), new EndpointSecurityValidator(policy));
        });
        services.AddSingleton<ITransport>(sp => sp.GetRequiredService<HttpTransport>());

        services.AddSingleton<MeteredMultipartDownloaderTransport>(sp =>
            new MeteredMultipartDownloaderTransport(
                sp.GetRequiredService<IResourceGovernor>(),
                new MeteredDownloaderOptions
                {
                    StagingDirectory = Path.Combine(assetsRoot, ".downloader-staging"),
                    AllowedLoopbackAuthorities = new HashSet<string>(
                        serverOptions.AllowedLoopbackAuthorities,
                        StringComparer.OrdinalIgnoreCase),
                },
                innerHandlerFactory: null,
                downloadTracker: sp.GetRequiredService<IActiveDownloadTracker>()));

        services.AddSingleton<PlaywrightBrowserTransport>(sp =>
            new PlaywrightBrowserTransport(
                sp.GetRequiredService<IResourceGovernor>(),
                new PlaywrightTransportOptions
                {
                    ExecutablePath = string.IsNullOrWhiteSpace(config.PlaywrightExecutablePath)
                        ? null
                        : config.PlaywrightExecutablePath.Trim(),
                    AllowedLoopbackAuthorities = new HashSet<string>(
                        serverOptions.AllowedLoopbackAuthorities,
                        StringComparer.OrdinalIgnoreCase),
                },
                browserProvider: null,
                sessionTracker: sp.GetRequiredService<IBrowserSessionTracker>()));
        services.AddSingleton<IBrowserRuntimeMetricsSource>(sp => sp.GetRequiredService<PlaywrightBrowserTransport>());

        services.AddSingleton<IRequestExecutor>(sp =>
        {
            Dictionary<string, ITransport> transports = new(StringComparer.OrdinalIgnoreCase)
            {
                ["http"] = sp.GetRequiredService<HttpTransport>(),
                ["downloader"] = sp.GetRequiredService<MeteredMultipartDownloaderTransport>(),
                ["playwright"] = sp.GetRequiredService<PlaywrightBrowserTransport>(),
                ["browser"] = sp.GetRequiredService<PlaywrightBrowserTransport>(),
            };
            return new RequestExecutor(
                sp.GetRequiredService<IResourceGovernor>(),
                sp.GetRequiredService<ISessionManager>(),
                transports,
                sp.GetRequiredService<IExecutionObserver>(),
                new RequestExecutorOptions
                {
                    HttpExchangeStore = sp.GetService<IHttpExchangeStore>(),
                    HttpTraceOptions = serverOptions.HttpTrace,
                });
        });

        services.AddSingleton<ISpiderPackageExecutor>(sp =>
            sp.GetRequiredService<CollectibleAlcPluginLoader>()
                .CreatePackageExecutor(
                    sp.GetRequiredService<IRequestExecutor>(),
                    resourceGovernor: sp.GetRequiredService<IResourceGovernor>()));

        // Dispose Playwright gracefully via DI; define lightweight cached capability probe below.
        HostObjectStorageConfig? objCfg = config.ObjectStorage;
        if (objCfg is not null && string.Equals(objCfg.Provider, "S3", StringComparison.OrdinalIgnoreCase))
        {
            services.AddSingleton<S3ObjectStore>(_ =>
            {
                ObjectStoreCapabilities caps = objCfg.S3ProviderKind switch
                {
                    S3StorageProviderKind.AwsS3 =>
                        ObjectStoreCapabilities.ConditionalCreate |
                        ObjectStoreCapabilities.ChecksumVerification |
                        ObjectStoreCapabilities.Versioning |
                        ObjectStoreCapabilities.RangeRead |
                        ObjectStoreCapabilities.MultipartUpload |
                        ObjectStoreCapabilities.ExplicitDurabilityClass,
                    S3StorageProviderKind.SeaweedFs or S3StorageProviderKind.MinIoLegacyComparison =>
                        ObjectStoreCapabilities.ChecksumVerification |
                        ObjectStoreCapabilities.RangeRead |
                        ObjectStoreCapabilities.MultipartUpload,
                    _ =>
                        ObjectStoreCapabilities.ChecksumVerification |
                        ObjectStoreCapabilities.RangeRead,
                };

                S3StorageProfile profile = new(
                    objCfg.S3ProviderKind,
                    objCfg.StoreId,
                    caps,
                    objCfg.EndpointUrl,
                    objCfg.Region,
                    objCfg.ForcePathStyle,
                    objCfg.EnforceTenantNamespacing,
                    boundTenantId: null,
                    ownerApprovalGranted: objCfg.OwnerApprovalGranted);

                AWSCredentials? creds = !string.IsNullOrWhiteSpace(objCfg.AccessKey) && !string.IsNullOrWhiteSpace(objCfg.SecretKey)
                    ? new BasicAWSCredentials(objCfg.AccessKey, objCfg.SecretKey)
                    : null;

                return new S3ObjectStore(profile, creds);
            });
            services.AddSingleton<IObjectStore>(sp => sp.GetRequiredService<S3ObjectStore>());
        }
        else
        {
            services.AddSingleton<IObjectStore>(_ =>
                new LocalObjectStore(new LocalObjectStoreOptions
                {
                    RootDirectory = assetsRoot,
                }));
        }

        services.AddSingleton<ISegmentStore>(_ =>
            new LocalSegmentStore(new LocalSegmentStoreOptions
            {
                RootDirectory = segmentsRoot,
            }));

        services.AddSingleton<AssetEngine>(sp =>
            new AssetEngine(
                sp.GetRequiredService<IRequestExecutor>(),
                sp.GetRequiredService<IObjectStore>(),
                sp.GetRequiredService<IAssetCatalogStore>(),
                sp.GetRequiredService<IResourceGovernor>(),
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(assetsRoot, ".engine-staging"),
                },
                sp.GetRequiredService<IActiveDownloadTracker>()));

        services.AddSingleton<IRuntimeAssetStager>(sp =>
            new RuntimeAssetStager(
                sp.GetRequiredService<IObjectStore>(),
                sp.GetRequiredService<IAssetCatalogStore>(),
                sp.GetRequiredService<AssetEngine>(),
                sp.GetRequiredService<IResourceGovernor>(),
                new AssetEngineOptions
                {
                    StagingDirectory = Path.Combine(assetsRoot, ".engine-staging"),
                }));

        services.AddSingleton<IL3BlockTaskSource>(sp =>
        {
            IObjectStore objectStore = sp.GetRequiredService<IObjectStore>();
            ISegmentStore segmentStore = sp.GetRequiredService<ISegmentStore>();
            return new SegmentStoreL3BlockTaskSource(async (manifest, token) =>
            {
                ObjectMetadata? meta = await objectStore
                    .HeadAsync(manifest.StoreId, manifest.ObjectKey, token)
                    .ConfigureAwait(false);
                if (meta is not null)
                {
                    return new ObjectStoreByteRangeSource(objectStore, manifest.StoreId, manifest.ObjectKey, manifest.ByteLength);
                }

                return new SegmentStoreByteRangeSource(segmentStore, manifest.SegmentId, manifest.ByteLength);
            });
        });

        services.AddSingleton<ExecutionEngine>(sp =>
        {
            ResultPipeline? pipeline = sp.GetService<ResultPipeline>();
            if (pipeline is null)
            {
                IResultSink[] sinks = sp.GetServices<IResultSink>().ToArray();
                if (sinks.Length > 0)
                {
                    IResultSink sink = sinks.Length == 1 ? sinks[0] : new CompositeResultSink(sinks);
                    pipeline = new ResultPipeline(sink, sp.GetRequiredService<IResourceGovernor>());
                }
            }

            return new ExecutionEngine(
                sp.GetRequiredService<ISpiderPackageExecutor>(),
                sp.GetRequiredService<IRequestExecutor>(),
                sp.GetRequiredService<ISessionManager>(),
                sp.GetRequiredService<IResourceGovernor>(),
                pipeline,
                frontierStore: sp.GetRequiredService<IFrontierStore>(),
                observer: sp.GetRequiredService<IExecutionObserver>(),
                workerIdentity: new WorkerIdentity(new WorkerId(serverOptions.WorkerId), serverOptions.WorkerIncarnation),
                assetStager: sp.GetRequiredService<IRuntimeAssetStager>(),
                secretVault: sp.GetService<ITenantSecretVault>(),
                httpExchangeStore: sp.GetService<IHttpExchangeStore>());
        });

        services.AddSingleton<IDeliveryTransport>(sp =>
        {
            ITenantSecretVault? vault = sp.GetService<ITenantSecretVault>();
            return new WebhookDeliveryTransport(
                options: new WebhookTransportOptions
                {
                    SecurityPolicy = serverOptions.AllowInsecureLoopbackWebhooks
                        ? new WebhookSecurityPolicy
                        {
                            BlockLoopback = false,
                            BlockPrivateNetworks = true,
                            BlockLinkLocalAndMetadata = true,
                            ResolveDns = true,
                        }
                        : new WebhookSecurityPolicy(),
                },
                tenantSecretResolver: vault is null
                    ? null
                    : (tenantId, secretRef, token) => string.IsNullOrWhiteSpace(secretRef)
                        ? ValueTask.FromResult<string?>(null)
                        : vault.ResolveSecretAsync(tenantId, secretRef, token));
        });

        if (config.Messaging?.RabbitMq.Enabled == true)
        {
            HostRabbitMqConfig rmq = config.Messaging.RabbitMq;
            services.AddSingleton<IRabbitMqChannelSession>(_ =>
                new LazyRabbitMqChannelSession(new ConnectionFactory
                {
                    HostName = rmq.Host,
                    Port = rmq.Port,
                    VirtualHost = rmq.VirtualHost,
                    UserName = rmq.UserName,
                    Password = rmq.Password,
                }));
            services.AddSingleton<IDeliveryTransport>(sp =>
                new RabbitMqDeliveryTransport(sp.GetRequiredService<IRabbitMqChannelSession>(), rmq.DefaultExchange));
        }

        if (config.Messaging?.Kafka.Enabled == true)
        {
            HostKafkaConfig kafka = config.Messaging.Kafka;
            services.AddSingleton<IKafkaProducerSession>(_ =>
                new ConfluentKafkaProducerSession(new ProducerConfig
                {
                    BootstrapServers = kafka.BootstrapServers,
                    ClientId = kafka.ClientId,
                    EnableIdempotence = true,
                    Acks = Acks.All,
                }));
            services.AddSingleton<IDeliveryTransport>(sp =>
                new KafkaEventStreamTransport(sp.GetRequiredService<IKafkaProducerSession>()));
        }

        services.AddSingleton<OutboxDispatcher>(sp =>
            new OutboxDispatcher(
                sp.GetRequiredService<IOutboxStore>(),
                sp.GetRequiredService<ISubscriptionStore>(),
                sp.GetServices<IDeliveryTransport>(),
                new OutboxDispatcherOptions
                {
                    MaxAttempts = 6,
                    BaseRetryDelay = TimeSpan.FromMilliseconds(250),
                }));
    }

    private static string? ResolveClusterWriteToken(MaguireApiSecurityOptions securityOptions)
    {
        foreach ((string token, ApiKeyPrincipalConfig cfg) in securityOptions.ApiKeys)
        {
            if (cfg.IsOperatorAdmin || cfg.Scopes.Contains("cluster:write", StringComparer.OrdinalIgnoreCase))
            {
                return token;
            }
        }

        return securityOptions.ApiKeys.Keys.FirstOrDefault();
    }

    private sealed class PostgresCoordinatorSweepLock(NpgsqlDataSource dataSource) : ICoordinatorSweepLock
    {
        private const string LockKey = "maguire.coordinator.sweep.leader";

        public async ValueTask<IAsyncDisposable?> TryAcquireAsync(CancellationToken ct = default)
        {
            NpgsqlConnection conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
            try
            {
                await using NpgsqlCommand cmd = new(
                    "SELECT pg_try_advisory_lock(hashtextextended(@lock_key, 0));",
                    conn);
                cmd.Parameters.AddWithValue("@lock_key", LockKey);
                object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is true)
                {
                    return new Lease(conn);
                }

                await conn.DisposeAsync().ConfigureAwait(false);
                return null;
            }
            catch
            {
                await conn.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }

        private sealed class Lease(NpgsqlConnection conn) : IAsyncDisposable
        {
            private int _disposed;

            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                {
                    return;
                }

                try
                {
                    await using NpgsqlCommand unlock = new(
                        "SELECT pg_advisory_unlock(hashtextextended(@lock_key, 0));",
                        conn);
                    unlock.Parameters.AddWithValue("@lock_key", LockKey);
                    _ = await unlock.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    try
                    {
                        NpgsqlConnection.ClearPool(conn);
                    }
                    catch
                    {
                    }
                }
                finally
                {
                    await conn.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }

    private sealed class LazyRabbitMqChannelSession(IConnectionFactory factory) : IRabbitMqChannelSession
    {
        private readonly SemaphoreSlim _initGate = new(1, 1);
        private RabbitMqChannelSession? _inner;
        private int _disposed;

        public long CurrentChannelGeneration => _inner?.CurrentChannelGeneration ?? 0;

        private async ValueTask<RabbitMqChannelSession> EnsureConnectedForPublishAsync(CancellationToken ct)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            RabbitMqChannelSession? existing = _inner;
            if (existing is not null && existing.IsPublisherHealthy)
            {
                return existing;
            }

            await _initGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                if (_inner is null)
                {
                    _inner = await RabbitMqChannelSession.ConnectAsync(factory, ct).ConfigureAwait(false);
                    return _inner;
                }

                if (!_inner.IsPublisherHealthy)
                {
                    await _inner.ReconnectPublisherOnlyAsync(ct).ConfigureAwait(false);
                }

                return _inner;
            }
            finally
            {
                _initGate.Release();
            }
        }

        private async ValueTask<RabbitMqChannelSession> EnsureConnectedForConsumeAsync(CancellationToken ct)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            RabbitMqChannelSession? existing = _inner;
            if (existing is not null && existing.IsConsumerHealthy)
            {
                return existing;
            }

            await _initGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                if (_inner is null)
                {
                    _inner = await RabbitMqChannelSession.ConnectAsync(factory, ct).ConfigureAwait(false);
                    return _inner;
                }

                if (!_inner.IsConsumerHealthy)
                {
                    await _inner.ReconnectConsumerOnlyAsync(ct).ConfigureAwait(false);
                }

                return _inner;
            }
            finally
            {
                _initGate.Release();
            }
        }

        public async ValueTask<RabbitMqPublishResult> PublishMandatoryAsync(string exchange, string routingKey, DeliveryMessage message, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForPublishAsync(ct).ConfigureAwait(false);
            return await inner.PublishMandatoryAsync(exchange, routingKey, message, ct).ConfigureAwait(false);
        }

        public async ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForConsumeAsync(ct).ConfigureAwait(false);
            await inner.SetPrefetchAsync(prefetchCount, ct).ConfigureAwait(false);
        }

        public async ValueTask StartConsumingAsync(string queueName, Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForConsumeAsync(ct).ConfigureAwait(false);
            await inner.StartConsumingAsync(queueName, onMessage, ct).ConfigureAwait(false);
        }

        public async ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForConsumeAsync(ct).ConfigureAwait(false);
            await inner.AckAsync(deliveryTag, ct).ConfigureAwait(false);
        }

        public async ValueTask AckAsync(ulong deliveryTag, long channelGeneration, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForConsumeAsync(ct).ConfigureAwait(false);
            await inner.AckAsync(deliveryTag, channelGeneration, ct).ConfigureAwait(false);
        }

        public async ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForConsumeAsync(ct).ConfigureAwait(false);
            await inner.NackAsync(deliveryTag, requeue, ct).ConfigureAwait(false);
        }

        public async ValueTask NackAsync(ulong deliveryTag, long channelGeneration, bool requeue, CancellationToken ct = default)
        {
            RabbitMqChannelSession inner = await EnsureConnectedForConsumeAsync(ct).ConfigureAwait(false);
            await inner.NackAsync(deliveryTag, channelGeneration, requeue, ct).ConfigureAwait(false);
        }

        public async ValueTask ReconnectAsync(CancellationToken ct = default)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await _initGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                if (_inner is null)
                {
                    _inner = await RabbitMqChannelSession.ConnectAsync(factory, ct).ConfigureAwait(false);
                }
                else
                {
                    await _inner.ReconnectAsync(ct).ConfigureAwait(false);
                }
            }
            finally
            {
                _initGate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await _initGate.WaitAsync().ConfigureAwait(false);
            try
            {
                if (_inner is not null)
                {
                    await _inner.DisposeAsync().ConfigureAwait(false);
                    _inner = null;
                }
            }
            finally
            {
                _initGate.Release();
            }
        }
    }

    private sealed class StderrTextWriterSink : ILogEventSink
    {
        public void Emit(LogEvent logEvent)
        {
            Console.Error.WriteLine($"[{logEvent.Timestamp:O}] [{logEvent.Level}] {logEvent.RenderMessage()}");
        }
    }

    private sealed class CompositeResultSink(IResultSink[] sinks) : IResultSink
    {
        public async ValueTask WriteBatchAsync(
            RunId runId,
            GlobalTaskId taskId,
            IReadOnlyList<ResultEffect> results,
            CancellationToken ct = default)
        {
            foreach (IResultSink sink in sinks)
            {
                await sink.WriteBatchAsync(runId, taskId, results, ct).ConfigureAwait(false);
            }
        }
    }

    private sealed class InMemoryClusterCoordinator : IClusterCoordinator, IClusterPartitionRebalancer
    {
        private readonly ConcurrentDictionary<string, (WorkerState State, long Incarnation, string? Zone, DateTimeOffset LastSeenUtc)> _workers = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<int, (PartitionOwnership Ownership, long Incarnation)> _partitions = new();

        public ValueTask<WorkerState> RegisterWorkerAsync(WorkerIdentity worker, IReadOnlyList<SpiderVersionId> pluginVersions, CancellationToken ct = default, string? zone = null)
        {
            string? normalizedZone = string.IsNullOrWhiteSpace(zone) ? null : zone.Trim();
            _workers[worker.WorkerId.Value] = (WorkerState.Active, worker.Incarnation, normalizedZone, DateTimeOffset.UtcNow);
            return ValueTask.FromResult(WorkerState.Active);
        }

        public ValueTask<bool> HeartbeatAsync(WorkerIdentity worker, long telemetrySequence, CancellationToken ct = default)
        {
            if (!_workers.TryGetValue(worker.WorkerId.Value, out var existing) || existing.Incarnation != worker.Incarnation)
            {
                return ValueTask.FromResult(false);
            }

            _workers[worker.WorkerId.Value] = (existing.State, existing.Incarnation, existing.Zone, DateTimeOffset.UtcNow);
            return ValueTask.FromResult(true);
        }

        public ValueTask<PartitionOwnership?> AcquirePartitionAsync(PartitionId partitionId, WorkerIdentity candidateOwner, TimeSpan leaseDuration, CancellationToken ct = default)
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            var updated = _partitions.AddOrUpdate(
                partitionId.Value,
                _ => (new PartitionOwnership(partitionId, candidateOwner.WorkerId, new OwnerEpoch(1), now + leaseDuration, RebalancePhase.Active), candidateOwner.Incarnation),
                (_, existing) =>
                {
                    if (existing.Ownership.OwnerWorkerId == candidateOwner.WorkerId &&
                        existing.Incarnation == candidateOwner.Incarnation &&
                        existing.Ownership.Phase == RebalancePhase.Active &&
                        existing.Ownership.LeaseExpiresAtUtc > now)
                    {
                        DateTimeOffset targetLease = now + leaseDuration;
                        DateTimeOffset effectiveLease = existing.Ownership.LeaseExpiresAtUtc >= targetLease
                            ? existing.Ownership.LeaseExpiresAtUtc
                            : targetLease;
                        return (existing.Ownership with { LeaseExpiresAtUtc = effectiveLease }, existing.Incarnation);
                    }

                    return existing.Ownership.LeaseExpiresAtUtc <= now
                        ? (new PartitionOwnership(partitionId, candidateOwner.WorkerId, existing.Ownership.OwnerEpoch.Next(), now + leaseDuration, RebalancePhase.Active), candidateOwner.Incarnation)
                        : existing;
                });

            return ValueTask.FromResult<PartitionOwnership?>(
                updated.Ownership.OwnerWorkerId == candidateOwner.WorkerId && updated.Incarnation == candidateOwner.Incarnation
                    ? updated.Ownership
                    : null);
        }

        public ValueTask<PartitionOwnership?> RenewPartitionAsync(PartitionId partitionId, WorkerIdentity currentOwner, OwnerEpoch expectedEpoch, TimeSpan leaseExtension, CancellationToken ct = default)
        {
            if (_partitions.TryGetValue(partitionId.Value, out var existing) &&
                existing.Ownership.OwnerWorkerId == currentOwner.WorkerId &&
                existing.Incarnation == currentOwner.Incarnation &&
                existing.Ownership.OwnerEpoch == expectedEpoch)
            {
                PartitionOwnership renewed = existing.Ownership with { LeaseExpiresAtUtc = DateTimeOffset.UtcNow + leaseExtension };
                _partitions[partitionId.Value] = (renewed, existing.Incarnation);
                return ValueTask.FromResult<PartitionOwnership?>(renewed);
            }

            return ValueTask.FromResult<PartitionOwnership?>(null);
        }

        public ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult<IReadOnlyList<PartitionOwnership>>(_partitions.Values.Select(static v => v.Ownership).OrderBy(static p => p.PartitionId.Value).ToArray());

        public ValueTask<bool> ReportWorkerTelemetryAsync(WorkerTelemetryReport report, CancellationToken ct = default) =>
            ValueTask.FromResult(_workers.ContainsKey(report.WorkerId.Value));

        public ValueTask<ClusterRebalanceResult> RebalancePartitionsAsync(
            int partitionCount,
            TimeSpan leaseDuration,
            TimeSpan workerStaleThreshold,
            CancellationToken ct = default)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            DateTimeOffset staleCutoff = now - workerStaleThreshold;
            ActiveWorkerCandidate[] active = _workers
                .Where(kv => kv.Value.State == WorkerState.Active && kv.Value.LastSeenUtc >= staleCutoff)
                .OrderBy(static kv => kv.Key, StringComparer.Ordinal)
                .Select(kv => new ActiveWorkerCandidate(new WorkerId(kv.Key), kv.Value.Incarnation, kv.Value.Zone))
                .ToArray();

            if (active.Length == 0)
            {
                return ValueTask.FromResult(new ClusterRebalanceResult(
                    0,
                    0,
                    partitionCount,
                    _partitions.Values.Select(static v => v.Ownership).OrderBy(static p => p.PartitionId.Value).ToArray()));
            }

            IReadOnlyDictionary<int, ActiveWorkerCandidate> target = BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount, active);
            int rebalanced = 0;
            List<PartitionOwnership> result = new(partitionCount);

            for (int p = 0; p < partitionCount; p++)
            {
                ActiveWorkerCandidate owner = target[p];
                bool hasExisting = _partitions.TryGetValue(p, out var existing);
                bool needsUpdate = !hasExisting ||
                                   existing.Ownership.OwnerWorkerId != owner.WorkerId ||
                                   existing.Incarnation != owner.Incarnation ||
                                   existing.Ownership.Phase != RebalancePhase.Active ||
                                   existing.Ownership.LeaseExpiresAtUtc <= now;
                if (needsUpdate)
                {
                    OwnerEpoch nextEpoch = hasExisting ? existing.Ownership.OwnerEpoch.Next() : new OwnerEpoch(1);
                    PartitionOwnership updated = new(new PartitionId(p), owner.WorkerId, nextEpoch, now + leaseDuration, RebalancePhase.Active);
                    _partitions[p] = (updated, owner.Incarnation);
                    result.Add(updated);
                    rebalanced++;
                }
                else
                {
                    result.Add(existing.Ownership);
                }
            }

            return ValueTask.FromResult(new ClusterRebalanceResult(rebalanced, active.Length, partitionCount, result));
        }
    }
}

internal sealed class HostCapabilityProvider(
    PlaywrightBrowserTransport playwright,
    IJsSandbox jsSandbox) : IHostCapabilityProvider, IHostedService
{
    private HostPlaywrightCapability _playwrightStatus = new(Available: false, Detail: "Pending startup probe.");
    private long _nextProbeTicks;
    private int _probing;
    private CancellationTokenSource? _probeCts;
    private Task? _probeTask;

    public HostPlaywrightCapability GetPlaywrightStatus()
    {
        HostPlaywrightCapability current = Volatile.Read(ref _playwrightStatus);
        if (!current.Available && _probeCts is not null && Environment.TickCount64 >= Interlocked.Read(ref _nextProbeTicks))
        {
            TriggerBackgroundProbe();
        }

        return current;
    }

    public JsSandboxPoolStats GetJsSandboxStatus()
    {
        if (jsSandbox is IJsSandboxMetricsSource metricsSource)
        {
            return metricsSource.GetPoolStats();
        }

        if (jsSandbox.SupportedProfiles.Count > 0)
        {
            return new JsSandboxPoolStats(true, jsSandbox.SupportedProfiles, 0, 0, 0, 0, PermissionFlag: true);
        }

        return new JsSandboxPoolStats(false, Array.Empty<string>(), 0, 0, 0, 0, PermissionFlag: true);
    }

    public IReadOnlyCollection<string> GetRuntimeCapabilities()
    {
        List<string> caps = [RuntimeCapabilityNames.Http, RuntimeCapabilityNames.Downloader];
        JsSandboxPoolStats js = GetJsSandboxStatus();
        if (js.Enabled)
        {
            foreach (string profile in js.SupportedProfiles)
            {
                if (!string.IsNullOrWhiteSpace(profile) && !caps.Contains(profile, StringComparer.Ordinal))
                {
                    caps.Add(profile.Trim());
                }
            }
        }

        if (GetPlaywrightStatus().Available && !caps.Contains(RuntimeCapabilityNames.PlaywrightV1, StringComparer.Ordinal))
        {
            caps.Add(RuntimeCapabilityNames.PlaywrightV1);
        }

        return caps;
    }

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _probeCts = new CancellationTokenSource();
        TriggerBackgroundProbe();
        return Task.CompletedTask;
    }

    private void TriggerBackgroundProbe()
    {
        CancellationTokenSource? cts = _probeCts;
        if (cts is null || cts.IsCancellationRequested || Interlocked.CompareExchange(ref _probing, 1, 0) != 0)
        {
            return;
        }

        Interlocked.Exchange(ref _nextProbeTicks, Environment.TickCount64 + 60_000);
        CancellationToken ct = cts.Token;
        // Start the underlying probe once and clear _probing ONLY when the underlying probe task actually completes,
        // preventing overlapping hung Playwright.CreateAsync() calls after the 8s status deadline fires.
        Task<BrowserAvailabilityProbeResult> underlyingProbe = Task.Run(async () =>
        {
            try
            {
                return await playwright.ProbeBrowserAvailabilityAsync(ct).ConfigureAwait(false);
            }
            finally
            {
                Volatile.Write(ref _probing, 0);
            }
        }, CancellationToken.None);

        _probeTask = Task.Run(async () =>
        {
            try
            {
                BrowserAvailabilityProbeResult probe = await underlyingProbe
                    .WaitAsync(TimeSpan.FromSeconds(8), ct)
                    .ConfigureAwait(false);
                Volatile.Write(ref _playwrightStatus, new HostPlaywrightCapability(probe.IsAvailable, probe.Reason));
            }
            catch (TimeoutException)
            {
                Volatile.Write(ref _playwrightStatus, new HostPlaywrightCapability(false, "Playwright probe timed out after 8s; waiting for active probe to settle."));
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                Volatile.Write(ref _playwrightStatus, new HostPlaywrightCapability(false, ex.Message));
            }
        }, CancellationToken.None);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_probeCts is not null)
        {
            await _probeCts.CancelAsync().ConfigureAwait(false);
            _probeCts.Dispose();
            _probeCts = null;
        }

        if (_probeTask is not null)
        {
            try
            {
                await _probeTask.WaitAsync(TimeSpan.FromSeconds(2), cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // Ignore shutdown race.
            }
        }
    }
}
