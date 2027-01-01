using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Maguire.Delivery;
using Maguire.Frontier;
using Maguire.Hosting.Grpc;
using Maguire.Hosting.Observability;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Loading;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Plugins.Registry;
using Maguire.Hosting.Security;
using Maguire.Hosting.Server;
using Maguire.Runtime.Observability;
using Maguire.Scheduling;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Maguire.Hosting.Api;

/// <summary>
/// Dependency injection and ASP.NET Core endpoint registration for the Maguire <c>/v1</c> Open Control
/// REST, SSE, OpenAPI, Prometheus <c>/metrics</c>, Health, and gRPC endpoints
/// (<c>TECHNICAL-SPEC.md</c> §13.1, <c>09-OPERATION-API.md</c>, <c>ADR-0006</c>).
/// </summary>
public static class MaguireOpenControlExtensions
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    /// <summary>
    /// Registers Open Control API services, OpenAPI generation, gRPC, Prometheus metrics collector,
    /// and runtime completion notifier.
    /// </summary>
    public static IServiceCollection AddMaguireOpenControlApi(
        this IServiceCollection services,
        MaguireApiSecurityOptions? securityOptions = null,
        MaguireServerOptions? serverOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        MaguireApiSecurityOptions sec = securityOptions ?? new MaguireApiSecurityOptions();
        MaguireServerOptions srv = serverOptions ?? new MaguireServerOptions();

        services.TryAddSingleton(sec);
        services.TryAddSingleton(srv);
        services.TryAddSingleton<RunCompletionNotifier>();
        services.TryAddSingleton<MaguirePrometheusMetricsCollector>();
        services.TryAddSingleton<ITenantSecretStore, InMemoryTenantSecretStore>();
        services.TryAddSingleton<ITenantSecretVault>(sp =>
        {
            MaguireServerOptions opts = sp.GetRequiredService<MaguireServerOptions>();
            ILogger<AesGcmTenantSecretVault>? vaultLogger = sp.GetService<ILoggerFactory>()?.CreateLogger<AesGcmTenantSecretVault>();
            return new AesGcmTenantSecretVault(
                sp.GetRequiredService<ITenantSecretStore>(),
                opts.SecretMasterKeyBase64,
                opts.RequirePersistentMasterKey,
                vaultLogger);
        });
        services.TryAddSingleton<DevelopmentSessionManager>(sp =>
        {
            CollectibleAlcPluginLoader loader = sp.GetService<CollectibleAlcPluginLoader>()
                ?? sp.GetRequiredService<AuthoritativePluginRegistry>().Loader;
            return new DevelopmentSessionManager(sp.GetRequiredService<IPluginRegistryStore>(), loader);
        });
        services.AddProblemDetails();
        services.AddOpenApi();
        services.AddGrpc();

        return services;
    }

    /// <summary>
    /// Adds Bearer / <c>X-Maguire-Api-Key</c> authentication middleware for <c>/v1/*</c> routes
    /// and maps all Open Control REST, SSE, OpenAPI, Health, Prometheus <c>/metrics</c>, and gRPC endpoints.
    /// </summary>
    public static IApplicationBuilder UseMaguireOpenControlAuth(this IApplicationBuilder app)
    {
        ArgumentNullException.ThrowIfNull(app);

        return app.Use(async (context, next) =>
        {
            bool isV1 = context.Request.Path.StartsWithSegments("/v1", StringComparison.OrdinalIgnoreCase);
            bool isMetrics = context.Request.Path.StartsWithSegments("/metrics", StringComparison.OrdinalIgnoreCase);
            if (isV1 || isMetrics)
            {
                MaguireApiSecurityOptions security = context.RequestServices.GetRequiredService<MaguireApiSecurityOptions>();
                string? token = MaguireAuthHttpContextExtensions.ExtractCredentialToken(context.Request);
                if (!security.TryAuthenticate(token, out CallerPrincipal? principal) || principal is null)
                {
                    context.Response.StatusCode = StatusCodes.Status401Unauthorized;
                    context.Response.ContentType = "application/problem+json";
                    ProblemDetails problem = new()
                    {
                        Status = StatusCodes.Status401Unauthorized,
                        Title = "Unauthorized",
                        Detail = "A valid Bearer token or X-Maguire-Api-Key header is required.",
                        Type = "https://maguire.dev/problems/401",
                        Instance = context.Request.Path.Value,
                    };
                    await context.Response.WriteAsJsonAsync(problem, JsonOptions, "application/problem+json", context.RequestAborted)
                        .ConfigureAwait(false);
                    return;
                }

                if (isMetrics && !principal.IsOperatorAdmin && !principal.HasScope("metrics:read"))
                {
                    context.Response.StatusCode = StatusCodes.Status403Forbidden;
                    context.Response.ContentType = "application/problem+json";
                    ProblemDetails problem = new()
                    {
                        Status = StatusCodes.Status403Forbidden,
                        Title = "Forbidden",
                        Detail = "Operator admin or metrics:read permission is required to access /metrics.",
                        Type = "https://maguire.dev/problems/403",
                        Instance = context.Request.Path.Value,
                    };
                    await context.Response.WriteAsJsonAsync(problem, JsonOptions, "application/problem+json", context.RequestAborted)
                        .ConfigureAwait(false);
                    return;
                }

                context.SetCallerPrincipal(principal);
            }

            await next(context).ConfigureAwait(false);
        });
    }

    /// <summary>
    /// Maps the <c>MaguireClusterControl</c> gRPC endpoint (used by Coordinator-only hosts that do not expose HTTP <c>/v1</c>).
    /// </summary>
    public static IEndpointRouteBuilder MapMaguireClusterGrpcEndpoint(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        endpoints.MapGrpcService<MaguireClusterGrpcService>();
        return endpoints;
    }

    /// <summary>
    /// Maps all Maguire Open Control REST, SSE, OpenAPI, Health, Prometheus <c>/metrics</c>, and gRPC endpoints.
    /// </summary>
    public static IEndpointRouteBuilder MapMaguireOpenControlEndpoints(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        // Ensure Prometheus MeterListener and TenantSecretVault are instantiated at endpoint mapping time
        // so misconfigured RequirePersistentMasterKey fails fast BEFORE /health/ready goes green.
        _ = endpoints.ServiceProvider.GetRequiredService<MaguirePrometheusMetricsCollector>();
        _ = endpoints.ServiceProvider.GetRequiredService<ITenantSecretVault>();

        endpoints.MapOpenApi("/openapi/v1.json");
        endpoints.MapGrpcService<MaguireClusterGrpcService>();

        endpoints.MapGet("/health/live", (MaguireServerOptions opts) =>
            Results.Ok(new
            {
                status = "live",
                product = MaguireFrameworkVersion.ProductName,
                role = opts.Role.ToString().ToLowerInvariant(),
                utc = DateTimeOffset.UtcNow,
            }));

        endpoints.MapGet("/health/ready", async (IOpenControlStore store, MaguireServerOptions opts, ILoggerFactory loggerFactory, CancellationToken ct) =>
        {
            try
            {
                await store.CheckConnectivityAsync(ct).ConfigureAwait(false);
                return Results.Ok(new
                {
                    status = "ready",
                    storage = opts.Storage.ToString().ToLowerInvariant(),
                    utc = DateTimeOffset.UtcNow,
                });
            }
            catch (Exception ex)
            {
                ILogger logger = loggerFactory.CreateLogger("Maguire.Hosting.Health");
                logger.LogWarning("Readiness probe failed: {Error}", LogRedactor.SanitizeException(ex, 256));
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status503ServiceUnavailable,
                    "Service Unavailable",
                    "Authoritative database readiness check failed.");
            }
        });

        endpoints.MapGet("/metrics", (
            HttpContext ctx,
            MaguireApiSecurityOptions security,
            MaguirePrometheusMetricsCollector collector) =>
        {
            // Defense-in-depth auth check directly inside the endpoint handler (in addition to middleware)
            // so even non-canonical paths (e.g., /metrics/) or custom middleware orderings cannot bypass auth,
            // and fail closed when ApiKeys is empty.
            CallerPrincipal? principal = ctx.GetCallerPrincipal();
            if (principal is null)
            {
                string? token = MaguireAuthHttpContextExtensions.ExtractCredentialToken(ctx.Request);
                if (!security.TryAuthenticate(token, out principal) || principal is null)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status401Unauthorized,
                        "Unauthorized",
                        "A valid Bearer token or X-Maguire-Api-Key header is required.",
                        instance: ctx.Request.Path.Value);
                }
            }

            if (!principal.IsOperatorAdmin && !principal.HasScope("metrics:read"))
            {
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status403Forbidden,
                    "Forbidden",
                    "Operator admin or metrics:read permission is required to access /metrics.",
                    instance: ctx.Request.Path.Value);
            }

            return Results.Text(collector.RenderPrometheusText(), "text/plain; version=0.0.4; charset=utf-8");
        });

        RouteGroupBuilder v1 = endpoints.MapGroup("/v1")
            .AddEndpointFilter(async (efiContext, next) =>
            {
                try
                {
                    return await next(efiContext).ConfigureAwait(false);
                }
                catch (IdempotencyConflictException ex)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status409Conflict,
                        "Idempotency Conflict",
                        ex.Message,
                        instance: efiContext.HttpContext.Request.Path.Value);
                }
                catch (InvalidStateTransitionException ex)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status409Conflict,
                        "Invalid State Transition",
                        ex.Message,
                        instance: efiContext.HttpContext.Request.Path.Value);
                }
                catch (PluginVersionConflictException ex)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status409Conflict,
                        "Plugin Version Conflict",
                        ex.Message,
                        instance: efiContext.HttpContext.Request.Path.Value);
                }
                catch (UnauthorizedAccessException ex)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status403Forbidden,
                        "Forbidden",
                        ex.Message,
                        instance: efiContext.HttpContext.Request.Path.Value);
                }
                catch (KeyNotFoundException ex)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status404NotFound,
                        "Not Found",
                        ex.Message,
                        instance: efiContext.HttpContext.Request.Path.Value);
                }
                catch (BadHttpRequestException)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status400BadRequest,
                        "Invalid Request",
                        "Malformed HTTP request payload.",
                        instance: efiContext.HttpContext.Request.Path.Value);
                }
                catch (Exception ex)
                {
                    ILoggerFactory? loggerFactory = efiContext.HttpContext.RequestServices.GetService<ILoggerFactory>();
                    ILogger? logger = loggerFactory?.CreateLogger("Maguire.Hosting.OpenControl");
                    logger?.LogError(
                        "OpenControl endpoint error on {Method} {Path}: {Error}",
                        efiContext.HttpContext.Request.Method,
                        efiContext.HttpContext.Request.Path.Value,
                        LogRedactor.SanitizeException(ex, 512));

                    ProblemDetails problem = new()
                    {
                        Status = StatusCodes.Status500InternalServerError,
                        Title = "Internal Server Error",
                        Detail = "An internal error occurred processing the request.",
                        Type = "https://maguire.dev/problems/500",
                        Instance = efiContext.HttpContext.Request.Path.Value,
                    };
                    problem.Extensions["traceId"] = Activity.Current?.Id ?? efiContext.HttpContext.TraceIdentifier;
                    return Results.Problem(problem);
                }
            });

        v1.MapGet("/capabilities", (MaguireServerOptions opts, HttpContext httpContext) =>
        {
            List<string> features =
            [
                "spiders",
                "operations",
                "runs",
                "runs-catalog",
                "runs-summary",
                "failures-catalog",
                "tasks",
                "attempts",
                "replay",
                "resource-policies",
                "resources-snapshot",
                "plans",
                "plans-catalog",
                "plan-executions",
                "workers",
                "worker-activity",
                "run-workers",
                "run-assets",
                "partitions",
                "subscriptions",
                "outbox-dlq",
                "secrets",
                "dev-sessions",
                "attempt-phase-timings",
                "wait-age-histogram",
                "prometheus-histograms",
                "cluster-plugins-matrix",
                "outputs-summary",
                "plan-manual-trigger",
                "http-trace",
                "datasets",
                "cluster-rebalance",
                "run-routing",
            ];
            if (opts.EnablePackageUploads)
            {
                features.Add("package-uploads");
            }

            IHostCapabilityProvider? capProvider = httpContext.RequestServices.GetService<IHostCapabilityProvider>();
            IJsSandbox? jsSandbox = httpContext.RequestServices.GetService<IJsSandbox>();
            JsSandboxPoolStats jsPool = capProvider is not null
                ? capProvider.GetJsSandboxStatus()
                : jsSandbox is IJsSandboxMetricsSource metricsSource
                    ? metricsSource.GetPoolStats()
                    : jsSandbox is { SupportedProfiles.Count: > 0 }
                        ? new JsSandboxPoolStats(true, jsSandbox.SupportedProfiles, 0, 0, 0, 0, PermissionFlag: true)
                        : new JsSandboxPoolStats(false, Array.Empty<string>(), 0, 0, 0, 0, PermissionFlag: true);
            JsSandboxStatusDto jsStatus = new(
                jsPool.Enabled,
                jsPool.SupportedProfiles,
                jsPool.ActiveProcesses,
                jsPool.MaxProcesses,
                jsPool.MaxTimeoutMs,
                jsPool.MaxMemoryMb,
                jsPool.PermissionFlag);
            if (jsPool.Enabled)
            {
                features.Add("js-sandbox");
            }

            PlaywrightStatusDto? pwStatus = null;
            List<string> runtimeCapabilities;
            if (capProvider is not null)
            {
                HostPlaywrightCapability pw = capProvider.GetPlaywrightStatus();
                pwStatus = new PlaywrightStatusDto(pw.Available, pw.Detail);
                if (pw.Available)
                {
                    features.Add("playwright");
                }

                runtimeCapabilities = [.. capProvider.GetRuntimeCapabilities()];
            }
            else
            {
                runtimeCapabilities = [RuntimeCapabilityNames.Http, RuntimeCapabilityNames.Downloader];
                if (jsPool.Enabled)
                {
                    foreach (string profile in jsPool.SupportedProfiles)
                    {
                        if (!runtimeCapabilities.Contains(profile, StringComparer.Ordinal))
                        {
                            runtimeCapabilities.Add(profile);
                        }
                    }
                }
            }

            return Results.Ok(new CapabilitiesDto(
                MaguireFrameworkVersion.ProductName,
                MaguireFrameworkVersion.TargetFramework,
                opts.Storage.ToString().ToLowerInvariant(),
                14,
                opts.Role.ToString().ToLowerInvariant(),
                ["http/1.1", "sse", "grpc", "openapi"],
                features,
                runtimeCapabilities,
                jsStatus,
                pwStatus));
        });

        MaguireOpenControlCatalogEndpoints.MapCatalogEndpoints(v1);
        MaguireDatasetAndTraceEndpoints.MapDatasetAndTraceEndpoints(v1);
        MaguireDevSessionEndpoints.MapDevSessionEndpoints(v1);

        v1.MapPost("/spiders", InstallSpiderAsync);
        v1.MapGet("/spiders", ListSpidersAsync);
        v1.MapGet("/spiders/{id}/operations", GetSpiderOperationsAsync);
        v1.MapPost("/spiders/{id}/versions/{version}/activate", ActivateSpiderVersionAsync);
        v1.MapPost("/spiders/{id}/versions/{version}/drain", DrainSpiderVersionAsync);
        v1.MapPost("/spiders/{id}/versions/{version}/unload", UnloadSpiderVersionAsync);
        v1.MapPost("/spiders/{id}/operations/{operation}/invoke", InvokeSpiderOperationAsync);

        v1.MapGet("/invocations/{id}", GetInvocationAsync);

        v1.MapPost("/runs", CreateRunAsync);
        v1.MapPost("/runs/{id}/rerun", RerunRunAsync);
        v1.MapPost("/runs/{id}/tasks", SubmitRunTasksAsync);
        v1.MapPatch("/runs/{id}/routing", UpdateRunRoutingAsync);
        v1.MapPost("/runs/{id}/pause", PauseRunAsync);
        v1.MapPost("/runs/{id}/resume", ResumeRunAsync);
        v1.MapPost("/runs/{id}/cancel", CancelRunAsync);
        v1.MapGet("/runs/{id}", GetRunAsync);
        v1.MapGet("/runs/{id}/progress", GetRunProgressAsync);
        v1.MapGet("/runs/{id}/tasks", GetRunTasksAsync);
        v1.MapGet("/runs/{id}/results", GetRunResultsAsync);
        v1.MapGet("/runs/{id}/events", StreamRunEventsSseAsync);

        v1.MapGet("/tasks/{id}/attempts", GetTaskAttemptsAsync);
        v1.MapPost("/tasks/{id}/replay", ReplayTaskAsync);

        v1.MapGet("/resource-policies/{scope}/{id}", GetResourcePolicyAsync);
        v1.MapPatch("/resource-policies/{scope}/{id}", PatchResourcePolicyAsync);

        v1.MapPost("/plans", CreatePlanAsync);
        v1.MapGet("/plans/{id}", GetPlanAsync);
        v1.MapPatch("/plans/{id}", PatchPlanAsync);
        v1.MapDelete("/plans/{id}", DeletePlanAsync);
        v1.MapPost("/plans/{id}/trigger", TriggerPlanAsync);

        v1.MapGet("/workers", ListWorkersAsync);
        v1.MapPost("/workers/{id}/drain", DrainWorkerAsync);
        v1.MapGet("/partitions", ListPartitionsAsync);
        v1.MapPost("/cluster/rebalance", RebalanceClusterAsync);
        v1.MapGet("/operations/{id}", GetControlOperationAsync);

        v1.MapGet("/subscriptions", ListSubscriptionsAsync);
        v1.MapPost("/subscriptions", CreateSubscriptionAsync);
        v1.MapPatch("/subscriptions/{id}", PatchSubscriptionAsync);
        v1.MapDelete("/subscriptions/{id}", DeleteSubscriptionAsync);
        v1.MapGet("/subscriptions/{id}/deliveries", GetSubscriptionDeliveriesAsync);

        v1.MapGet("/outbox", QueryOutboxAsync);
        v1.MapPost("/outbox/{eventId}/replay", ReplayOutboxEventAsync);

        v1.MapPut("/secrets/{secretRef}", UpsertTenantSecretAsync);

        return endpoints;
    }

    private static async Task<IResult> InstallSpiderAsync(
        HttpContext ctx,
        InstallSpiderRequest request,
        AuthoritativePluginRegistry registry,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:write permission.");
        }

        if (string.IsNullOrWhiteSpace(request.SourcePath))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Request", "sourcePath is required.");
        }

        IResult? sourcePathError = ValidateInstallSourcePath(request.SourcePath, serverOptions, out string validatedSourcePath);
        if (sourcePathError is not null)
        {
            return sourcePathError;
        }

        PluginActivationMode mode = ParseActivationMode(request.ActivationMode);
        try
        {
            PluginVersionRecord installed = await registry.InstallAndLoadAsync(
                validatedSourcePath,
                serverOptions.PackagesRoot,
                activate: request.Activate,
                activationMode: mode,
                ct).ConfigureAwait(false);

            ctx.RequestServices.GetService<RunCompletionNotifier>()?.NotifyWorkAvailable();
            return Results.Created($"/v1/spiders/{installed.VersionId.PackageId}", ToSpiderDto(installed));
        }
        catch (SpiderPackageValidationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Spider Package", ex.Message);
        }
        catch (PluginDuplicateVersionException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Package Version Conflict", ex.Message);
        }
        catch (PluginVersionConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Version Conflict", ex.Message);
        }
    }

    private static async Task<IResult> ListSpidersAsync(
        HttpContext ctx,
        IPluginRegistryStore store,
        string? packageId,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:read") &&
            !caller.HasScope("spiders:write") &&
            !caller.HasScope("spiders:invoke") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:read permission.");
        }

        IReadOnlyList<PluginVersionRecord> records = await store
            .ListVersionsAsync(packageId, includeDevSessions: false, ct)
            .ConfigureAwait(false);

        ILogger? catalogLogger = ctx.RequestServices.GetService<ILoggerFactory>()?.CreateLogger("Maguire.Hosting.Catalog");
        CollectibleAlcPluginLoader? alcLoader = ctx.RequestServices.GetService<CollectibleAlcPluginLoader>();
        return Results.Ok(new
        {
            items = records.Select(r => ToSpiderDto(r, catalogLogger, alcLoader)).ToArray(),
        });
    }

    private static async Task<IResult> GetSpiderOperationsAsync(
        HttpContext ctx,
        string id,
        string? version,
        IPluginRegistryStore store,
        AuthoritativePluginRegistry registry,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:read") &&
            !caller.HasScope("spiders:write") &&
            !caller.HasScope("spiders:invoke") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:read permission.");
        }

        SpiderId spiderId = new(id);
        PluginVersionRecord? resolved = null;
        if (!string.IsNullOrWhiteSpace(version))
        {
            IReadOnlyList<PluginVersionRecord> all = await store.ListVersionsAsync(packageId: null, includeDevSessions: false, ct).ConfigureAwait(false);
            resolved = all.FirstOrDefault(r =>
                r.SpiderIds.Any(s => string.Equals(s.Value, spiderId.Value, StringComparison.Ordinal)) &&
                string.Equals(r.VersionId.Version, version.Trim(), StringComparison.Ordinal));
        }
        else
        {
            resolved = await store.ResolveDefaultVersionAsync(spiderId, ct).ConfigureAwait(false);
            if (resolved is null)
            {
                IReadOnlyList<PluginVersionRecord> all = await store.ListVersionsAsync(packageId: null, includeDevSessions: false, ct).ConfigureAwait(false);
                resolved = all.FirstOrDefault(r =>
                    r.SpiderIds.Any(s => string.Equals(s.Value, spiderId.Value, StringComparison.Ordinal)) &&
                    r.State is PluginLifecycleState.Active or PluginLifecycleState.Loaded);
            }
        }

        if (resolved is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Spider Not Found", $"No registered version found for spider '{id}'.");
        }

        if (!registry.Loader.IsLoaded(resolved.VersionId))
        {
            SpiderPackageInstaller installer = new(registryStore: store);
            InstalledSpiderPackage staged = installer.VerifyStagedDirectory(resolved.ArtifactPath);
            await registry.Loader.LoadPackageAsync(staged, ct).ConfigureAwait(false);
        }

        IReadOnlyList<LoadedSpiderMetadata>? metaList = registry.Loader.TryGetLoadedSpiderMetadata(resolved.VersionId);
        LoadedSpiderMetadata? spiderMeta = metaList?.FirstOrDefault(m => string.Equals(m.SpiderId, spiderId.Value, StringComparison.Ordinal));
        if (spiderMeta is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Spider Not Found", $"Spider '{id}' was not found in package '{resolved.VersionId}'.");
        }

        SpiderOperationDto[] ops = spiderMeta.Operations
            .Where(static o => o.IsOpenApi)
            .Select(static o => new SpiderOperationDto(
                o.OperationId,
                o.InputType,
                o.OutputType,
                o.HasTypedInput,
                o.HasTypedOutput,
                o.IsOpenApi,
                o.IsRetryable,
                o.Description))
            .ToArray();

        JsonElement? configSchema = SpiderPackageMetadataProvider.TryGetConfigurationSchema(serverOptions.PackagesRoot, resolved);

        return Results.Ok(new SpiderOperationsResponseDto(
            spiderId.Value,
            resolved.VersionId.PackageId,
            resolved.VersionId.Version,
            resolved.VersionId.ContentHash,
            ops,
            spiderMeta.HandlerIds,
            configSchema));
    }

    private static Task<IResult> ActivateSpiderVersionAsync(
        HttpContext ctx,
        string id,
        string version,
        SpiderVersionControlRequest? request,
        AuthoritativePluginRegistry registry,
        IPluginRegistryStore store,
        IOpenControlStore openControlStore,
        CancellationToken ct) =>
        ExecuteSpiderVersionControlAsync(ctx, id, version, "spider.activate", request, registry, store, openControlStore, ct);

    private static Task<IResult> DrainSpiderVersionAsync(
        HttpContext ctx,
        string id,
        string version,
        SpiderVersionControlRequest? request,
        AuthoritativePluginRegistry registry,
        IPluginRegistryStore store,
        IOpenControlStore openControlStore,
        CancellationToken ct) =>
        ExecuteSpiderVersionControlAsync(ctx, id, version, "spider.drain", request, registry, store, openControlStore, ct);

    private static Task<IResult> UnloadSpiderVersionAsync(
        HttpContext ctx,
        string id,
        string version,
        SpiderVersionControlRequest? request,
        AuthoritativePluginRegistry registry,
        IPluginRegistryStore store,
        IOpenControlStore openControlStore,
        CancellationToken ct) =>
        ExecuteSpiderVersionControlAsync(ctx, id, version, "spider.unload", request, registry, store, openControlStore, ct);

    private static async Task<IResult> ExecuteSpiderVersionControlAsync(
        HttpContext ctx,
        string id,
        string version,
        string operationKind,
        SpiderVersionControlRequest? request,
        AuthoritativePluginRegistry registry,
        IPluginRegistryStore store,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:write permission.");
        }

        IReadOnlyList<PluginVersionRecord> all = await store.ListVersionsAsync(packageId: null, includeDevSessions: false, ct).ConfigureAwait(false);
        PluginVersionRecord? match = all.FirstOrDefault(r =>
            (string.Equals(r.VersionId.PackageId, id, StringComparison.Ordinal) ||
             r.SpiderIds.Any(s => string.Equals(s.Value, id, StringComparison.Ordinal))) &&
            string.Equals(r.VersionId.Version, version, StringComparison.Ordinal));

        if (match is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plugin Version Not Found", $"No version '{version}' found for '{id}'.");
        }

        string? idemKey = ExtractIdempotencyKey(ctx, null);
        string bodyHash = ComputeSha256Hex($"{operationKind}|{match.VersionId}|{request?.ActivationMode}|{request?.Reason}");
        string opId = $"op-{Guid.NewGuid():N}";
        DateTimeOffset now = DateTimeOffset.UtcNow;

        ControlOperationRecord? recorded = null;
        try
        {
            recorded = await openControlStore.UpsertControlOperationAsync(
                new ControlOperationRecord(
                    opId,
                    caller.TenantId,
                    operationKind,
                    match.VersionId.ToString(),
                    idemKey,
                    bodyHash,
                    ControlOperationStatus.Pending,
                    operationKind,
                    match.Revision,
                    "{}",
                    now,
                    null),
                ct).ConfigureAwait(false);

            if (!string.Equals(recorded.OperationId, opId, StringComparison.Ordinal))
            {
                if (recorded.Status == ControlOperationStatus.Completed)
                {
                    return Results.Ok(new
                    {
                        operationId = recorded.OperationId,
                        status = recorded.Status.ToString(),
                        targetState = recorded.TargetState,
                        revision = recorded.AppliedRevision,
                    });
                }

                if (recorded.Status == ControlOperationStatus.Pending)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status409Conflict,
                        "Operation In Progress",
                        $"Control operation '{recorded.OperationId}' with the same Idempotency-Key is currently pending.");
                }

                recorded = await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = ControlOperationStatus.Pending,
                        TargetState = operationKind,
                        DetailJson = "{}",
                        CompletedAtUtc = null,
                    },
                    ct).ConfigureAwait(false);
            }

            PluginVersionRecord updated;
            try
            {
                updated = operationKind switch
                {
                    "spider.activate" => await registry.ActivateVersionAsync(match.VersionId, ParseActivationMode(request?.ActivationMode), ct).ConfigureAwait(false),
                    "spider.drain" => await store.TransitionStateAsync(match.VersionId, PluginLifecycleState.Draining, request?.Reason, ct: ct).ConfigureAwait(false),
                    "spider.unload" => await registry.UnloadAsync(match.VersionId, ct).ConfigureAwait(false),
                    _ => throw new InvalidOperationException($"Unsupported spider operation '{operationKind}'."),
                };
            }
            catch (Exception ex) when (ex is InvalidStateTransitionException or InvalidOperationException or ArgumentException)
            {
                await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = ControlOperationStatus.Failed,
                        DetailJson = JsonSerializer.Serialize(new { error = ex.Message }, JsonOptions),
                        CompletedAtUtc = DateTimeOffset.UtcNow,
                    },
                    ct).ConfigureAwait(false);
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Version Control Conflict", ex.Message);
            }

            string detailJson = JsonSerializer.Serialize(ToSpiderDto(updated), JsonOptions);
            await openControlStore.UpsertControlOperationAsync(
                recorded with
                {
                    Status = updated.State == PluginLifecycleState.UnloadFailed ? ControlOperationStatus.Failed : ControlOperationStatus.Completed,
                    TargetState = updated.State.ToString(),
                    AppliedRevision = updated.Revision,
                    DetailJson = detailJson,
                    CompletedAtUtc = DateTimeOffset.UtcNow,
                },
                ct).ConfigureAwait(false);

            ctx.RequestServices.GetService<RunCompletionNotifier>()?.NotifyWorkAvailable();

            return Results.Ok(new
            {
                operationId = recorded.OperationId,
                status = updated.State == PluginLifecycleState.UnloadFailed ? "Failed" : "Completed",
                packageId = updated.VersionId.PackageId,
                version = updated.VersionId.Version,
                contentHash = updated.VersionId.ContentHash,
                state = updated.State.ToString(),
                isDefaultActive = updated.IsDefaultActive,
                revision = updated.Revision,
            });
        }
        catch (IdempotencyConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
        }
        catch (InvalidStateTransitionException ex)
        {
            if (recorded is not null)
            {
                await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = ControlOperationStatus.Failed,
                        DetailJson = JsonSerializer.Serialize(new { error = ex.Message }, JsonOptions),
                        CompletedAtUtc = DateTimeOffset.UtcNow,
                    },
                    ct).ConfigureAwait(false);
            }

            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Invalid State Transition", ex.Message);
        }
        catch (PluginVersionConflictException ex)
        {
            if (recorded is not null)
            {
                await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = ControlOperationStatus.Failed,
                        DetailJson = JsonSerializer.Serialize(new { error = ex.Message }, JsonOptions),
                        CompletedAtUtc = DateTimeOffset.UtcNow,
                    },
                    ct).ConfigureAwait(false);
            }

            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Version Conflict", ex.Message);
        }
    }

    private static async Task<IResult> InvokeSpiderOperationAsync(
        HttpContext ctx,
        string id,
        string operation,
        InvokeSpiderOperationRequest request,
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        IRunStore runStore,
        IFrontierStore frontierStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        MaguireServerOptions serverOptions,
        IHostApplicationLifetime appLifetime)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:invoke") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:invoke or runs:write permission.");
        }

        TenantId tenantId = string.IsNullOrWhiteSpace(request.TenantId) ? caller.TenantId : new TenantId(request.TenantId.Trim());
        if (!caller.CanAccessTenant(tenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot invoke spider operations for another tenant.");
        }

        CancellationToken durableCt = appLifetime.ApplicationStopping;
        SpiderId spiderId = new(id.Trim());
        string operationTrimmed = operation.Trim();
        string? clientIdemKey = ExtractIdempotencyKey(ctx, request.IdempotencyKey);
        string requestedVersion = string.IsNullOrWhiteSpace(request.SpiderVersion)
            ? string.Empty
            : request.SpiderVersion.Trim();

        SolutionId solutionId = new(string.IsNullOrWhiteSpace(request.SolutionId) ? "default" : request.SolutionId.Trim());
        string sourceId = string.IsNullOrWhiteSpace(request.SourceId) ? "default-source" : request.SourceId.Trim();
        string authScope = string.IsNullOrWhiteSpace(request.AuthorizationScope) ? $"tenant:{tenantId.Value}" : request.AuthorizationScope.Trim();
        string? businessKey = string.IsNullOrWhiteSpace(request.BusinessKey) ? null : request.BusinessKey.Trim();

        byte[] canonicalInputBytes = request.Input.ValueKind == JsonValueKind.Undefined
            ? "{}"u8.ToArray()
            : JsonSerializer.SerializeToUtf8Bytes(request.Input, JsonOptions);

        // Canonical request hash over client-submitted fields only (never dynamic version resolution),
        // enabling safe idempotent receipt lookup even after the original version enters Draining/Unloaded (Q02/Q07).
        string bodyHash = ComputeCanonicalSha256Hex(
            tenantId.Value,
            solutionId.Value,
            spiderId.Value,
            requestedVersion,
            operationTrimmed,
            sourceId,
            authScope,
            businessKey ?? string.Empty,
            Convert.ToBase64String(canonicalInputBytes));

        if (clientIdemKey is not null)
        {
            InvocationRecord? existing = await openControlStore
                .GetInvocationByIdempotencyKeyAsync(tenantId, clientIdemKey, durableCt)
                .ConfigureAwait(false);
            if (existing is not null)
            {
                if (!string.Equals(existing.RequestBodySha256, bodyHash, StringComparison.Ordinal) ||
                    existing.SpiderId != spiderId ||
                    !string.Equals(existing.OperationId, operationTrimmed, StringComparison.Ordinal))
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status409Conflict,
                        "Idempotency Conflict",
                        $"Idempotency-Key '{clientIdemKey}' was already used with a different request payload.");
                }

                return await BuildInvokeWaitResponseAsync(
                    ctx,
                    existing,
                    request.WaitTimeoutMs,
                    frontierStore,
                    runStore,
                    notifier,
                    serverOptions,
                    durableCt).ConfigureAwait(false);
            }
        }

        (AdmittedExternalSpiderTarget? admitted, IResult? admissionError) = await TryAdmitExternalSpiderAsync(
            pluginStore,
            registry,
            spiderId,
            requestedVersion: string.IsNullOrEmpty(requestedVersion) ? null : requestedVersion,
            pinnedVersion: null,
            requireActive: true,
            requireMetadata: true,
            requiredOpenApiOperations: [operationTrimmed],
            durableCt).ConfigureAwait(false);
        if (admissionError is not null || admitted is null)
        {
            return admissionError!;
        }

        PluginVersionRecord versionRecord = admitted.Version;
        IResult? capabilityError = ValidateRequiredCapabilities(versionRecord, spiderId, serverOptions, ctx);
        if (capabilityError is not null)
        {
            return capabilityError;
        }

        if (admitted.SpiderMeta is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Plugin Not Loaded",
                $"Spider '{spiderId.Value}' metadata is not currently loaded on this host.");
        }

        LoadedOperationMetadata opMeta = admitted.SpiderMeta.Operations
            .First(o => string.Equals(o.OperationId, operationTrimmed, StringComparison.Ordinal));

        string idempotencyKey = clientIdemKey ?? $"auto-{Guid.NewGuid():N}";
        int maxAttempts = opMeta.IsRetryable ? RetryPolicy.Default.MaxAttempts : 1;

        try
        {
            // Single-transaction atomic idempotency check + Run/Task/Invocation creation (NEVER linked to RequestAborted!).
            AtomicInvocationResult atomic = await openControlStore.GetOrCreateAtomicInvocationAsync(
                new AtomicInvocationRequest(
                    tenantId,
                    solutionId,
                    spiderId,
                    versionRecord.VersionId,
                    operationTrimmed,
                    sourceId,
                    authScope,
                    businessKey,
                    canonicalInputBytes,
                    idempotencyKey,
                    bodyHash,
                    maxAttempts,
                    Math.Max(1, serverOptions.PartitionCount)),
                durableCt).ConfigureAwait(false);

            if (atomic.CreatedNew)
            {
                if (ctx.RequestServices.GetService<IExecutionObserver>() is IExecutionObserver observer)
                {
                    ExecutionInfo runStarted = new(
                        ExecutionStage.Run,
                        atomic.Invocation.CreatedAtUtc,
                        tenantId,
                        solutionId,
                        spiderId,
                        versionRecord.VersionId,
                        atomic.Invocation.RunId,
                        traceId: Activity.Current?.TraceId.ToString(),
                        spanId: Activity.Current?.SpanId.ToString());
                    observer.OnStarted(in runStarted);
                }

                notifier.NotifyRunUpdated(atomic.Invocation.RunId);
            }

            return await BuildInvokeWaitResponseAsync(
                ctx,
                atomic.Invocation,
                request.WaitTimeoutMs,
                frontierStore,
                runStore,
                notifier,
                serverOptions,
                durableCt).ConfigureAwait(false);
        }
        catch (IdempotencyConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
        }
        catch (PluginVersionConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Plugin Version Not Active", ex.Message);
        }
    }

    private static async Task<IResult> BuildInvokeWaitResponseAsync(
        HttpContext ctx,
        InvocationRecord inv,
        int? requestedWaitMs,
        IFrontierStore frontierStore,
        IRunStore runStore,
        RunCompletionNotifier notifier,
        MaguireServerOptions serverOptions,
        CancellationToken appStoppingCt)
    {
        int waitMs = Math.Clamp(
            requestedWaitMs ?? serverOptions.DefaultWaitTimeoutMs,
            0,
            serverOptions.MaxWaitTimeoutMs);

        if (waitMs > 0)
        {
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddMilliseconds(waitMs);
            while (DateTimeOffset.UtcNow < deadline && !ctx.RequestAborted.IsCancellationRequested)
            {
                TaskQueryRecord? task = await frontierStore.QueryTaskAsync(inv.RootTaskId, appStoppingCt).ConfigureAwait(false);
                if (task is not null && TaskStateMachine.IsTerminal(task.State))
                {
                    InvocationResponseDto completedDto = await BuildInvocationResponseDtoAsync(inv, task, runStore, serverOptions, appStoppingCt)
                        .ConfigureAwait(false);
                    return Results.Ok(completedDto);
                }

                TimeSpan remaining = deadline - DateTimeOffset.UtcNow;
                if (remaining <= TimeSpan.Zero)
                {
                    break;
                }

                TimeSpan stepWait = remaining < TimeSpan.FromMilliseconds(50) ? remaining : TimeSpan.FromMilliseconds(50);
                using CancellationTokenSource waitCts = CancellationTokenSource.CreateLinkedTokenSource(appStoppingCt, ctx.RequestAborted);
                try
                {
                    await notifier.WaitForUpdateAsync(inv.RunId, stepWait, waitCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ctx.RequestAborted.IsCancellationRequested)
                {
                    break;
                }
            }
        }

        TaskQueryRecord? finalTask = await frontierStore.QueryTaskAsync(inv.RootTaskId, appStoppingCt).ConfigureAwait(false);
        if (finalTask is not null && TaskStateMachine.IsTerminal(finalTask.State))
        {
            InvocationResponseDto completedDto = await BuildInvocationResponseDtoAsync(inv, finalTask, runStore, serverOptions, appStoppingCt)
                .ConfigureAwait(false);
            return Results.Ok(completedDto);
        }

        InvocationResponseDto pendingDto = new(
            inv.InvocationId.ToString(),
            inv.RunId.ToString(),
            inv.RootTaskId.ToString(),
            inv.SpiderId.Value,
            inv.OperationId,
            inv.BusinessKey,
            finalTask?.State.ToString() ?? TaskState.Ready.ToString(),
            $"/v1/invocations/{inv.InvocationId}",
            CreatedAtUtc: inv.CreatedAtUtc);

        ctx.Response.Headers.Location = pendingDto.StatusUrl;
        return Results.Accepted(pendingDto.StatusUrl, pendingDto);
    }

    private static async Task<IResult> GetInvocationAsync(
        HttpContext ctx,
        string id,
        IOpenControlStore openControlStore,
        IFrontierStore frontierStore,
        IRunStore runStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!InvocationId.TryParse(id, CultureInfo.InvariantCulture, out InvocationId invId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Invocation ID", "Invocation ID must be a positive decimal integer.");
        }

        InvocationRecord? inv = await openControlStore.GetInvocationAsync(invId, ct).ConfigureAwait(false);
        if (inv is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Invocation Not Found", $"Invocation '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(inv.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's invocation is forbidden.");
        }

        TaskQueryRecord? task = await frontierStore.QueryTaskAsync(inv.RootTaskId, ct).ConfigureAwait(false);
        InvocationResponseDto dto = await BuildInvocationResponseDtoAsync(inv, task, runStore, serverOptions, ct).ConfigureAwait(false);
        return Results.Ok(dto);
    }

    private static async ValueTask<InvocationResponseDto> BuildInvocationResponseDtoAsync(
        InvocationRecord inv,
        TaskQueryRecord? task,
        IRunStore runStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        JsonElement? inlineResult = null;
        string? resultRef = null;
        if (task?.State == TaskState.Succeeded)
        {
            IReadOnlyList<CommittedResultRecord> results = await runStore.QueryResultsAsync(inv.RunId, ct: ct).ConfigureAwait(false);
            if (results.Count > 0)
            {
                CommittedResultRecord last = results[^1];
                if (last.PayloadUtf8Json.Length <= serverOptions.MaxInlineResultBytes)
                {
                    using JsonDocument doc = JsonDocument.Parse(last.PayloadUtf8Json);
                    inlineResult = doc.RootElement.Clone();
                }
                else
                {
                    resultRef = $"/v1/runs/{inv.RunId}/results";
                }
            }
        }

        return new InvocationResponseDto(
            inv.InvocationId.ToString(),
            inv.RunId.ToString(),
            inv.RootTaskId.ToString(),
            inv.SpiderId.Value,
            inv.OperationId,
            inv.BusinessKey,
            task?.State.ToString() ?? TaskState.Ready.ToString(),
            $"/v1/invocations/{inv.InvocationId}",
            Result: inlineResult,
            ResultRef: resultRef,
            ErrorCategory: task?.State is TaskState.Dead or TaskState.Cancelled ? task.State.ToString() : null,
            ErrorMessage: task?.State is TaskState.Dead or TaskState.Cancelled ? $"Task ended in state {task.State}." : null,
            CreatedAtUtc: inv.CreatedAtUtc);
    }

    private static async Task<IResult> CreateRunAsync(
        HttpContext ctx,
        CreateRunHttpRequest request,
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:write permission.");
        }

        TenantId tenantId = string.IsNullOrWhiteSpace(request.TenantId) ? caller.TenantId : new TenantId(request.TenantId.Trim());
        if (!caller.CanAccessTenant(tenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot create a Run for another tenant.");
        }

        if (string.IsNullOrWhiteSpace(request.SpiderId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Request", "spiderId is required.");
        }

        string? normalizedRoutingJson = null;
        if (request.RoutingPolicy is not null)
        {
            RunRoutingPolicy rawPolicy = new(
                request.RoutingPolicy.Strategy,
                request.RoutingPolicy.TargetZones,
                request.RoutingPolicy.TargetWorkerIds);
            if (!RunRoutingPolicy.TryValidate(rawPolicy, out RunRoutingPolicy validatedPolicy, out string? routingError))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Routing Policy", routingError!);
            }

            normalizedRoutingJson = validatedPolicy.SerializeOrNull();
        }

        SpiderId spiderId = new(request.SpiderId.Trim());
        SolutionId solutionId = new(string.IsNullOrWhiteSpace(request.SolutionId) ? "default" : request.SolutionId.Trim());
        RunState initialState = string.Equals(request.InitialState, "Created", StringComparison.OrdinalIgnoreCase)
            ? RunState.Created
            : RunState.Running;
        string? idemKey = ExtractIdempotencyKey(ctx, request.IdempotencyKey);
        string requestedVersion = string.IsNullOrWhiteSpace(request.SpiderVersion)
            ? string.Empty
            : request.SpiderVersion.Trim();
        string tasksCanonical = request.Tasks is { Count: > 0 }
            ? JsonSerializer.Serialize(request.Tasks, JsonOptions)
            : "[]";
        string bodyHash = string.IsNullOrWhiteSpace(request.SourceKind) &&
                          string.IsNullOrWhiteSpace(request.PlanId) &&
                          normalizedRoutingJson is null
            ? ComputeCanonicalSha256Hex(
                tenantId.Value,
                solutionId.Value,
                spiderId.Value,
                requestedVersion,
                initialState.ToString(),
                request.SealInput ? "1" : "0",
                tasksCanonical)
            : normalizedRoutingJson is null
                ? ComputeCanonicalSha256Hex(
                    tenantId.Value,
                    solutionId.Value,
                    spiderId.Value,
                    requestedVersion,
                    initialState.ToString(),
                    request.SealInput ? "1" : "0",
                    tasksCanonical,
                    request.SourceKind?.Trim() ?? string.Empty,
                    request.PlanId?.Trim() ?? string.Empty)
                : ComputeCanonicalSha256Hex(
                    tenantId.Value,
                    solutionId.Value,
                    spiderId.Value,
                    requestedVersion,
                    initialState.ToString(),
                    request.SealInput ? "1" : "0",
                    tasksCanonical,
                    request.SourceKind?.Trim() ?? string.Empty,
                    request.PlanId?.Trim() ?? string.Empty,
                    normalizedRoutingJson);

        if (idemKey is not null)
        {
            try
            {
                RunRecord? existing = await openControlStore
                    .TryGetRunIdempotencyAsync(tenantId, idemKey, bodyHash, ct)
                    .ConfigureAwait(false);
                if (existing is not null)
                {
                    return Results.Ok(ToRunDto(existing));
                }
            }
            catch (IdempotencyConflictException ex)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
            }
        }

        string[] requiredOpTargets = ExtractOperationTargets(request.Tasks);
        (AdmittedExternalSpiderTarget? admitted, IResult? admissionError) = await TryAdmitExternalSpiderAsync(
            pluginStore,
            registry,
            spiderId,
            requestedVersion: string.IsNullOrEmpty(requestedVersion) ? null : requestedVersion,
            pinnedVersion: null,
            requireActive: true,
            requireMetadata: requiredOpTargets.Length > 0,
            requiredOpenApiOperations: requiredOpTargets,
            ct).ConfigureAwait(false);

        if (admissionError is not null || admitted is null)
        {
            return admissionError!;
        }

        PluginVersionRecord versionRecord = admitted.Version;
        IResult? capabilityError = ValidateRequiredCapabilities(versionRecord, spiderId, serverOptions, ctx);
        if (capabilityError is not null)
        {
            return capabilityError;
        }

        TaskSubmissionItem[]? initialTasks = null;
        if (request.Tasks is { Count: > 0 })
        {
            if (!TryBuildTaskSubmissionItems(
                new RunId(1),
                tenantId,
                solutionId,
                spiderId,
                versionRecord.VersionId,
                request.Tasks,
                admitted.SpiderMeta,
                out TaskSubmissionItem[] builtItems,
                out string? validationError))
            {
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status400BadRequest,
                    "Invalid Task Specification",
                    validationError!);
            }

            initialTasks = builtItems;
        }

        try
        {
            AtomicRunResult atomic = await openControlStore.GetOrCreateAtomicRunAsync(
                new AtomicRunRequest(
                    tenantId,
                    solutionId,
                    spiderId,
                    versionRecord.VersionId,
                    initialState,
                    request.SealInput,
                    idemKey,
                    bodyHash,
                    initialTasks,
                    Math.Max(1, serverOptions.PartitionCount),
                    SourceKind: string.IsNullOrWhiteSpace(request.SourceKind) ? null : request.SourceKind.Trim(),
                    PlanId: string.IsNullOrWhiteSpace(request.PlanId) ? null : request.PlanId.Trim(),
                    RoutingPolicyJson: normalizedRoutingJson),
                ct).ConfigureAwait(false);

            if (atomic.CreatedNew)
            {
                if (ctx.RequestServices.GetService<IExecutionObserver>() is IExecutionObserver observer)
                {
                    ExecutionInfo runStarted = new(
                        ExecutionStage.Run,
                        atomic.Run.CreatedAtUtc,
                        tenantId,
                        solutionId,
                        spiderId,
                        versionRecord.VersionId,
                        atomic.Run.RunId,
                        traceId: Activity.Current?.TraceId.ToString(),
                        spanId: Activity.Current?.SpanId.ToString());
                    observer.OnStarted(in runStarted);
                }

                notifier.NotifyRunUpdated(atomic.Run.RunId);
                return Results.Created($"/v1/runs/{atomic.Run.RunId}", ToRunDto(atomic.Run));
            }

            return Results.Ok(ToRunDto(atomic.Run));
        }
        catch (IdempotencyConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
        }
        catch (PluginVersionConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Plugin Version Not Active", ex.Message);
        }
    }

    private static async Task<IResult> RerunRunAsync(
        HttpContext ctx,
        string id,
        RerunRunHttpRequest? request,
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        MaguireServerOptions serverOptions,
        RunCompletionNotifier notifier,
        CancellationToken ct)
    {
        const int maxRerunRootTasks = 5_000;

        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:write permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId sourceRunId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? sourceRun = await runStore.GetRunAsync(sourceRunId, ct).ConfigureAwait(false);
        if (sourceRun is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(sourceRun.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Rerunning another tenant's Run is forbidden.");
        }

        bool scrubSecrets = request?.ScrubSecrets ?? true;
        string normalizedReason = string.IsNullOrWhiteSpace(request?.Reason)
            ? string.Empty
            : LogRedactor.Sanitize(request.Reason.Trim(), 256);
        string? idemKey = ExtractIdempotencyKey(ctx, request?.IdempotencyKey);
        string bodyHash = ComputeCanonicalSha256Hex(
            "rerun",
            sourceRun.TenantId.Value,
            sourceRun.RunId.ToString(),
            scrubSecrets ? "1" : "0",
            normalizedReason);

        if (idemKey is not null)
        {
            try
            {
                RunRecord? existing = await openControlStore
                    .TryGetRunIdempotencyAsync(sourceRun.TenantId, idemKey, bodyHash, ct)
                    .ConfigureAwait(false);
                if (existing is not null)
                {
                    return Results.Ok(ToRunDto(existing));
                }
            }
            catch (IdempotencyConflictException ex)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
            }
        }

        (AdmittedExternalSpiderTarget? admitted, IResult? admissionError) = await TryAdmitExternalSpiderAsync(
            pluginStore,
            registry,
            sourceRun.SpiderId,
            requestedVersion: sourceRun.SpiderVersion.Version,
            pinnedVersion: null,
            requireActive: true,
            requireMetadata: false,
            requiredOpenApiOperations: [],
            ct).ConfigureAwait(false);

        if (admissionError is not null || admitted is null)
        {
            return admissionError!;
        }

        PluginVersionRecord versionRecord = admitted.Version;
        IResult? capabilityError = ValidateRequiredCapabilities(versionRecord, sourceRun.SpiderId, serverOptions, ctx);
        if (capabilityError is not null)
        {
            return capabilityError;
        }

        IReadOnlyList<TaskQueryRecord> rootTasks = await openControlStore
            .QueryRunRootTasksAsync(sourceRunId, maxRerunRootTasks + 1, ct)
            .ConfigureAwait(false);

        if (rootTasks.Count == 0)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "No Root Tasks",
                $"Source run '{id}' has no durable root tasks to rerun.");
        }

        if (rootTasks.Count > maxRerunRootTasks)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Rerun Limit Exceeded",
                $"Source run '{id}' exceeds the maximum supported rerun root task count ({maxRerunRootTasks}).");
        }

        TaskSubmissionItem[] clonedItems = new TaskSubmissionItem[rootTasks.Count];
        int totalScrubbedFields = 0;
        for (int i = 0; i < rootTasks.Count; i++)
        {
            if (!RunRerunSanitizer.TryCloneTaskSpec(
                rootTasks[i].Spec,
                versionRecord.VersionId,
                scrubSecrets,
                out TaskSpec? clonedSpec,
                out int removedFields,
                out string? scrubError) || clonedSpec is null)
            {
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status400BadRequest,
                    "Rerun Payload Unsupported",
                    scrubError ?? "Failed to clone source task specification.");
            }

            totalScrubbedFields += removedFields;
            DedupKey placeholderKey = DedupKeyFactory.CreateForTask(new RunId(1), clonedSpec);
            clonedItems[i] = new TaskSubmissionItem(clonedSpec, placeholderKey);
        }

        try
        {
            AtomicRunResult atomic = await openControlStore.GetOrCreateAtomicRunAsync(
                new AtomicRunRequest(
                    sourceRun.TenantId,
                    sourceRun.SolutionId,
                    sourceRun.SpiderId,
                    versionRecord.VersionId,
                    RunState.Running,
                    sourceRun.IsInputSealed,
                    idemKey,
                    bodyHash,
                    clonedItems,
                    Math.Max(1, serverOptions.PartitionCount),
                    SourceKind: scrubSecrets ? "RerunScrubbed" : "Rerun",
                    PlanId: null,
                    RoutingPolicyJson: sourceRun.RoutingPolicyJson),
                ct).ConfigureAwait(false);

            if (atomic.CreatedNew)
            {
                byte[] auditBytes = JsonSerializer.SerializeToUtf8Bytes(new
                {
                    sourceRunId = sourceRun.RunId.ToString(),
                    scrubSecrets,
                    scrubbedFieldCount = totalScrubbedFields,
                    clonedTaskCount = clonedItems.Length,
                    actor = caller.TenantId.Value,
                    reason = string.IsNullOrEmpty(normalizedReason) ? null : normalizedReason,
                }, JsonOptions);
                await openControlStore
                    .AppendRunEventAsync(atomic.Run.RunId, sourceRun.TenantId, "run.rerun", auditBytes, ct)
                    .ConfigureAwait(false);

                if (ctx.RequestServices.GetService<IExecutionObserver>() is IExecutionObserver observer)
                {
                    ExecutionInfo runStarted = new(
                        ExecutionStage.Run,
                        atomic.Run.CreatedAtUtc,
                        sourceRun.TenantId,
                        sourceRun.SolutionId,
                        sourceRun.SpiderId,
                        versionRecord.VersionId,
                        atomic.Run.RunId,
                        traceId: Activity.Current?.TraceId.ToString(),
                        spanId: Activity.Current?.SpanId.ToString());
                    observer.OnStarted(in runStarted);
                }

                notifier.NotifyRunUpdated(atomic.Run.RunId);
                RunRecordDto dto = ToRunDto(atomic.Run);
                return Results.Created($"/v1/runs/{atomic.Run.RunId}", new
                {
                    runId = dto.RunId,
                    tenantId = dto.TenantId,
                    solutionId = dto.SolutionId,
                    spiderId = dto.SpiderId,
                    packageId = dto.PackageId,
                    spiderVersion = dto.SpiderVersion,
                    contentHash = dto.ContentHash,
                    state = dto.State,
                    pauseMode = dto.PauseMode,
                    generation = dto.Generation,
                    commandRevision = dto.CommandRevision,
                    isInputSealed = dto.IsInputSealed,
                    discoveredCount = dto.DiscoveredCount,
                    duplicateCount = dto.DuplicateCount,
                    createdAtUtc = dto.CreatedAtUtc,
                    updatedAtUtc = dto.UpdatedAtUtc,
                    startedAtUtc = dto.StartedAtUtc,
                    terminalAtUtc = dto.TerminalAtUtc,
                    sourceKind = dto.SourceKind,
                    planId = dto.PlanId,
                    routingPolicy = dto.RoutingPolicy,
                    sourceRunId = sourceRun.RunId.ToString(),
                    scrubSecrets,
                    scrubbedFieldCount = totalScrubbedFields,
                    clonedTaskCount = clonedItems.Length,
                });
            }

            return Results.Ok(ToRunDto(atomic.Run));
        }
        catch (IdempotencyConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
        }
        catch (PluginVersionConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Plugin Version Not Active", ex.Message);
        }
    }

    private static async Task<IResult> SubmitRunTasksAsync(
        HttpContext ctx,
        string id,
        SubmitRunTasksHttpRequest request,
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        IRunStore runStore,
        IFrontierStore frontierStore,
        RunCompletionNotifier notifier,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:write permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot submit tasks to another tenant's Run.");
        }

        if (run.IsInputSealed)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Run Input Sealed",
                $"Run '{id}' input is already sealed and cannot accept external tasks.");
        }

        if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Invalid Run State",
                $"Run '{id}' is in state '{run.State}' and cannot accept external tasks.");
        }

        if (request?.Tasks is null || (request.Tasks.Count == 0 && !request.Seal))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Task Specification",
                "Request body must contain a non-empty 'tasks' array (or set 'seal': true to seal without adding tasks).");
        }

        string[] requiredOpTargets = ExtractOperationTargets(request.Tasks);
        (AdmittedExternalSpiderTarget? admitted, IResult? admissionError) = await TryAdmitExternalSpiderAsync(
            pluginStore,
            registry,
            run.SpiderId,
            requestedVersion: null,
            pinnedVersion: run.SpiderVersion,
            requireActive: true,
            requireMetadata: requiredOpTargets.Length > 0,
            requiredOpenApiOperations: requiredOpTargets,
            ct).ConfigureAwait(false);
        if (admissionError is not null || admitted is null)
        {
            return admissionError!;
        }

        if (!TryBuildTaskSubmissionItems(
            run.RunId,
            run.TenantId,
            run.SolutionId,
            run.SpiderId,
            run.SpiderVersion,
            request.Tasks,
            admitted.SpiderMeta,
            out TaskSubmissionItem[] items,
            out string? validationError))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Task Specification",
                validationError!);
        }
        try
        {
            IReadOnlyList<TaskSubmissionReceipt> receipts = items.Length > 0
                ? await frontierStore.SubmitAsync(runId, items, ct).ConfigureAwait(false)
                : [];
            if (request.Seal)
            {
                run = await runStore.SealInputAsync(runId, ct).ConfigureAwait(false);
            }

            notifier.NotifyRunUpdated(runId);

            int acceptedNew = receipts.Count(static r => r.AcceptedAsNew);
            return Results.Ok(new
            {
                runId = run.RunId.ToString(),
                submittedCount = receipts.Count,
                acceptedNewCount = acceptedNew,
                duplicateCount = receipts.Count - acceptedNew,
                isInputSealed = run.IsInputSealed,
                tasks = receipts.Select(static r => new
                {
                    taskId = r.TaskId.ToString(),
                    acceptedAsNew = r.AcceptedAsNew,
                    existingTaskId = r.ExistingTaskId?.ToString(),
                }).ToArray(),
            });
        }
        catch (InvalidStateTransitionException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Invalid Run State", ex.Message);
        }
    }

    private static Task<IResult> PauseRunAsync(
        HttpContext ctx,
        string id,
        RunControlHttpRequest? request,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        CancellationToken ct) =>
        ControlRunAsync(ctx, id, "run.pause", request, runStore, openControlStore, notifier, ct);

    private static Task<IResult> ResumeRunAsync(
        HttpContext ctx,
        string id,
        RunControlHttpRequest? request,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        CancellationToken ct) =>
        ControlRunAsync(ctx, id, "run.resume", request, runStore, openControlStore, notifier, ct);

    private static Task<IResult> CancelRunAsync(
        HttpContext ctx,
        string id,
        RunControlHttpRequest? request,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        CancellationToken ct) =>
        ControlRunAsync(ctx, id, "run.cancel", request, runStore, openControlStore, notifier, ct);

    private static async Task<IResult> ControlRunAsync(
        HttpContext ctx,
        string id,
        string action,
        RunControlHttpRequest? request,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:write permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run is forbidden.");
        }

        CommandRevision? expectedRev = request?.ExpectedRevision is long revVal && revVal > 0
            ? new CommandRevision(revVal)
            : null;
        string? idemKey = ExtractIdempotencyKey(ctx, request?.IdempotencyKey);
        string opId = string.IsNullOrWhiteSpace(request?.OperationId) ? $"op-{Guid.NewGuid():N}" : request!.OperationId!.Trim();
        string bodyHash = ComputeSha256Hex($"{action}|{id}|{request?.Mode}|{request?.ExpectedRevision}");

        ControlOperationRecord? recorded = null;
        try
        {
            recorded = await openControlStore.UpsertControlOperationAsync(
                new ControlOperationRecord(
                    opId,
                    run.TenantId,
                    action,
                    runId.ToString(),
                    idemKey,
                    bodyHash,
                    ControlOperationStatus.Pending,
                    action,
                    expectedRev?.Value,
                    "{}",
                    DateTimeOffset.UtcNow,
                    null),
                ct).ConfigureAwait(false);

            if (!string.Equals(recorded.OperationId, opId, StringComparison.Ordinal))
            {
                if (recorded.Status == ControlOperationStatus.Completed)
                {
                    RunRecord latest = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false) ?? run;
                    return Results.Ok(new
                    {
                        operationId = recorded.OperationId,
                        runId = latest.RunId.ToString(),
                        state = latest.State.ToString(),
                        commandRevision = latest.CommandRevision.Value,
                        generation = latest.Generation.Value,
                        isBarrierCompleted = latest.State is RunState.Paused or RunState.Cancelled or RunState.Running,
                    });
                }

                if (recorded.Status == ControlOperationStatus.Pending)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status409Conflict,
                        "Operation In Progress",
                        $"Control operation '{recorded.OperationId}' with the same Idempotency-Key is currently pending.");
                }

                recorded = await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = ControlOperationStatus.Pending,
                        TargetState = action,
                        AppliedRevision = expectedRev?.Value,
                        DetailJson = "{}",
                        CompletedAtUtc = null,
                    },
                    ct).ConfigureAwait(false);
            }

            if (action == "run.pause")
            {
                PauseMode mode = string.Equals(request?.Mode, "HardPause", StringComparison.OrdinalIgnoreCase)
                    ? PauseMode.HardPause
                    : PauseMode.Drain;

                PauseBarrierResult paused = await runStore.RequestPauseAsync(runId, mode, expectedRev, idemKey, ct).ConfigureAwait(false);
                if (!paused.IsBarrierCompleted)
                {
                    paused = await runStore.CompletePauseIfDrainedAsync(runId, ct).ConfigureAwait(false);
                }

                await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = paused.IsBarrierCompleted ? ControlOperationStatus.Completed : ControlOperationStatus.Pending,
                        TargetState = paused.State.ToString(),
                        AppliedRevision = paused.CommandRevision.Value,
                        CompletedAtUtc = paused.IsBarrierCompleted ? DateTimeOffset.UtcNow : null,
                    },
                    ct).ConfigureAwait(false);

                notifier.NotifyRunUpdated(runId);
                return Results.Ok(new
                {
                    operationId = recorded.OperationId,
                    runId = runId.ToString(),
                    state = paused.State.ToString(),
                    mode = paused.Mode.ToString(),
                    commandRevision = paused.CommandRevision.Value,
                    isBarrierCompleted = paused.IsBarrierCompleted,
                    activeLeasesRemaining = paused.ActiveLeasesRemaining,
                });
            }

            RunRecord updated = action == "run.resume"
                ? await runStore.ResumeRunAsync(runId, expectedRev, idemKey, ct).ConfigureAwait(false)
                : await runStore.CancelRunAsync(runId, expectedRev, idemKey, ct).ConfigureAwait(false);

            await openControlStore.UpsertControlOperationAsync(
                recorded with
                {
                    Status = ControlOperationStatus.Completed,
                    TargetState = updated.State.ToString(),
                    AppliedRevision = updated.CommandRevision.Value,
                    CompletedAtUtc = DateTimeOffset.UtcNow,
                },
                ct).ConfigureAwait(false);

            if (action == "run.cancel" &&
                updated.State == RunState.Cancelled &&
                ctx.RequestServices.GetService<IExecutionObserver>() is IExecutionObserver observer)
            {
                ExecutionOutcome runCancelled = new(
                    ExecutionStage.Run,
                    ExecutionOutcomeKind.Cancelled,
                    Math.Max(0.0, (updated.UpdatedAtUtc - updated.CreatedAtUtc).TotalMilliseconds),
                    tenantId: updated.TenantId,
                    solutionId: updated.SolutionId,
                    spiderId: updated.SpiderId,
                    spiderVersion: updated.SpiderVersion,
                    runId: updated.RunId,
                    traceId: Activity.Current?.TraceId.ToString(),
                    spanId: Activity.Current?.SpanId.ToString(),
                    errorCategory: "RunCancelled");
                observer.OnCompleted(in runCancelled);
            }

            notifier.NotifyRunUpdated(runId);
            return Results.Ok(new
            {
                operationId = recorded.OperationId,
                runId = updated.RunId.ToString(),
                state = updated.State.ToString(),
                commandRevision = updated.CommandRevision.Value,
                generation = updated.Generation.Value,
                isBarrierCompleted = true,
            });
        }
        catch (IdempotencyConflictException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Idempotency Conflict", ex.Message);
        }
        catch (InvalidStateTransitionException ex)
        {
            if (recorded is not null)
            {
                await openControlStore.UpsertControlOperationAsync(
                    recorded with
                    {
                        Status = ControlOperationStatus.Failed,
                        DetailJson = JsonSerializer.Serialize(new { error = ex.Message }, JsonOptions),
                        CompletedAtUtc = DateTimeOffset.UtcNow,
                    },
                    ct).ConfigureAwait(false);
            }

            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Invalid State Transition", ex.Message);
        }
    }

    private static async Task<IResult> GetRunAsync(
        HttpContext ctx,
        string id,
        IRunStore runStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run is forbidden.");
        }

        return Results.Ok(ToRunDto(run));
    }

    private static async Task<IResult> GetRunProgressAsync(
        HttpContext ctx,
        string id,
        IRunStore runStore,
        IFrontierStore frontierStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run progress is forbidden.");
        }

        RunProgressSnapshot? p = await frontierStore.GetRunProgressAsync(runId, ct).ConfigureAwait(false);
        if (p is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        // CRITICAL (09-OPERATION-API.md / F01): Never fabricate completion percentage when unsealed!
        double? completionPct = null;
        if (p.IsInputSealed && p.Admitted > 0 && p.Unexpanded == 0 && p.TransferPending == 0)
        {
            long finished = p.Succeeded + p.Dead + p.Cancelled;
            completionPct = Math.Round((double)finished / p.Admitted * 100.0, 2);
        }

        return Results.Ok(new RunProgressDto(
            p.RunId.ToString(),
            p.State.ToString(),
            p.Discovered,
            p.Admitted,
            p.Duplicate,
            p.Ready,
            p.Leased,
            p.Running,
            p.RetryWait,
            p.Succeeded,
            p.Dead,
            p.Cancelled,
            p.Unexpanded,
            p.TransferPending,
            p.IsInputSealed,
            completionPct,
            p.OldestWaitingAge?.TotalMilliseconds,
            p.ThroughputPerSecond));
    }

    private static async Task<IResult> GetRunTasksAsync(
        HttpContext ctx,
        string id,
        string? cursor,
        int? limit,
        string? state,
        string? businessKey,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run tasks is forbidden.");
        }

        TaskState? stateFilter = null;
        if (!string.IsNullOrWhiteSpace(state) && Enum.TryParse<TaskState>(state, ignoreCase: true, out TaskState parsedState))
        {
            stateFilter = parsedState;
        }

        long? cursorTaskId = long.TryParse(cursor, NumberStyles.Integer, CultureInfo.InvariantCulture, out long cVal) ? cVal : null;
        PagedQueryResult<TaskQueryRecord> page = await openControlStore
            .QueryRunTasksPagedAsync(runId, stateFilter, businessKey, cursorTaskId, limit ?? 50, ct)
            .ConfigureAwait(false);

        return Results.Ok(new
        {
            items = page.Items.Select(static t => new
            {
                taskId = t.TaskId.ToString(),
                runId = t.RunId.ToString(),
                state = t.State.ToString(),
                attemptEpoch = t.AttemptEpoch.Value,
                kind = t.Spec.Kind.ToString(),
                targetName = t.Spec.TargetName,
                businessKey = t.Spec.BusinessKey,
                sourceId = t.Spec.SourceId,
                createdAtUtc = t.CreatedAtUtc,
                updatedAtUtc = t.UpdatedAtUtc,
            }).ToArray(),
            nextCursor = page.NextCursor,
            hasMore = page.HasMore,
        });
    }

    private static async Task<IResult> GetRunResultsAsync(
        HttpContext ctx,
        string id,
        string? cursor,
        int? limit,
        string? businessKey,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Run results is forbidden.");
        }

        long? cursorResultId = long.TryParse(cursor, NumberStyles.Integer, CultureInfo.InvariantCulture, out long cVal) ? cVal : null;
        PagedQueryResult<CommittedResultRecord> page = await openControlStore
            .QueryRunResultsPagedAsync(runId, businessKey, cursorResultId, limit ?? 50, ct)
            .ConfigureAwait(false);

        return Results.Ok(new
        {
            items = page.Items.Select(static r =>
            {
                using JsonDocument doc = JsonDocument.Parse(r.PayloadUtf8Json);
                return new
                {
                    resultId = r.ResultId.ToString(CultureInfo.InvariantCulture),
                    runId = r.RunId.ToString(),
                    taskId = r.TaskId.ToString(),
                    businessKey = r.BusinessKey,
                    schemaId = r.SchemaId,
                    payload = doc.RootElement.Clone(),
                    createdAtUtc = r.CreatedAtUtc,
                };
            }).ToArray(),
            nextCursor = page.NextCursor,
            hasMore = page.HasMore,
        });
    }

    private static async Task StreamRunEventsSseAsync(
        HttpContext ctx,
        string id,
        string? lastEventId,
        bool? once,
        IRunStore runStore,
        IFrontierStore frontierStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
            await ctx.Response.WriteAsJsonAsync(new ProblemDetails
            {
                Status = StatusCodes.Status403Forbidden,
                Title = "Forbidden",
                Detail = "Caller lacks runs:read permission.",
            }, JsonOptions, "application/problem+json", ct).ConfigureAwait(false);
            return;
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            ctx.Response.StatusCode = StatusCodes.Status400BadRequest;
            await ctx.Response.WriteAsJsonAsync(new ProblemDetails
            {
                Status = StatusCodes.Status400BadRequest,
                Title = "Invalid Run ID",
                Detail = "Run ID must be a positive decimal integer.",
            }, JsonOptions, "application/problem+json", ct).ConfigureAwait(false);
            return;
        }

        RunRecord? run = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            ctx.Response.StatusCode = StatusCodes.Status404NotFound;
            await ctx.Response.WriteAsJsonAsync(new ProblemDetails
            {
                Status = StatusCodes.Status404NotFound,
                Title = "Run Not Found",
                Detail = $"Run '{id}' was not found.",
            }, JsonOptions, "application/problem+json", ct).ConfigureAwait(false);
            return;
        }

        if (!caller.CanAccessTenant(run.TenantId))
        {
            ctx.Response.StatusCode = StatusCodes.Status403Forbidden;
            await ctx.Response.WriteAsJsonAsync(new ProblemDetails
            {
                Status = StatusCodes.Status403Forbidden,
                Title = "Forbidden",
                Detail = "Access to another tenant's SSE stream is forbidden.",
            }, JsonOptions, "application/problem+json", ct).ConfigureAwait(false);
            return;
        }

        string? rawCursor = ctx.Request.Headers["Last-Event-ID"].FirstOrDefault();
        if (string.IsNullOrWhiteSpace(rawCursor))
        {
            rawCursor = lastEventId;
        }

        long cursor = long.TryParse(rawCursor, NumberStyles.Integer, CultureInfo.InvariantCulture, out long parsedCursor) && parsedCursor >= 0
            ? parsedCursor
            : 0L;

        ctx.Response.StatusCode = StatusCodes.Status200OK;
        ctx.Response.ContentType = "text/event-stream; charset=utf-8";
        ctx.Response.Headers.CacheControl = "no-cache";
        ctx.Response.Headers.Connection = "keep-alive";

        bool resyncRequired = false;
        long? earliestRetainedSeq = null;
        if (cursor > 0)
        {
            IReadOnlyList<RunEventRecord> earliest = await openControlStore
                .QueryRunEventsAsync(runId, 0L, 1, ct)
                .ConfigureAwait(false);
            if (earliest.Count > 0 && earliest[0].EventSeq > cursor)
            {
                resyncRequired = true;
                earliestRetainedSeq = earliest[0].EventSeq;
            }
        }

        RunProgressSnapshot? progress = await frontierStore.GetRunProgressAsync(runId, ct).ConfigureAwait(false);
        string snapshotJson = JsonSerializer.Serialize(new
        {
            runId = run.RunId.ToString(),
            state = run.State.ToString(),
            isInputSealed = run.IsInputSealed,
            commandRevision = run.CommandRevision.Value,
            discovered = progress?.Discovered ?? run.DiscoveredCount,
            succeeded = progress?.Succeeded ?? 0,
            dead = progress?.Dead ?? 0,
            ready = progress?.Ready ?? 0,
            resumedAfterSeq = cursor,
        }, JsonOptions);

        if (resyncRequired)
        {
            string resyncJson = JsonSerializer.Serialize(new
            {
                runId = run.RunId.ToString(),
                requestedAfterSeq = cursor,
                earliestRetainedSeq,
                reason = "last_event_id_behind_retained_window",
            }, JsonOptions);
            await ctx.Response.WriteAsync($"event: resync_required\ndata: {resyncJson}\n\n", ct).ConfigureAwait(false);
            await ctx.Response.WriteAsync($"event: snapshot\ndata: {snapshotJson}\n\n", ct).ConfigureAwait(false);
        }
        else if (cursor == 0)
        {
            // Omit id: on empty-cursor initial snapshot so browsers/clients never record synthetic cursor 0 as Last-Event-ID.
            await ctx.Response.WriteAsync($"event: snapshot\ndata: {snapshotJson}\n\n", ct).ConfigureAwait(false);
        }
        else
        {
            await ctx.Response.WriteAsync($"id: {cursor}\nevent: snapshot\ndata: {snapshotJson}\n\n", ct).ConfigureAwait(false);
        }

        await ctx.Response.Body.FlushAsync(ct).ConfigureAwait(false);

        DateTimeOffset lastKeepAlive = DateTimeOffset.UtcNow;
        int idleDelayMs = 100;
        while (!ct.IsCancellationRequested)
        {
            IReadOnlyList<RunEventRecord> events = await openControlStore
                .QueryRunEventsAsync(runId, cursor, 100, ct)
                .ConfigureAwait(false);

            if (events.Count > 0)
            {
                foreach (RunEventRecord ev in events)
                {
                    cursor = ev.EventSeq;
                    string payload = Encoding.UTF8.GetString(ev.PayloadUtf8Json.Span);
                    string formattedSse = FormatSseEvent(
                        ev.EventSeq.ToString(CultureInfo.InvariantCulture),
                        ev.EventType,
                        payload);
                    await ctx.Response.WriteAsync(formattedSse, ct).ConfigureAwait(false);
                }

                await ctx.Response.Body.FlushAsync(ct).ConfigureAwait(false);
                lastKeepAlive = DateTimeOffset.UtcNow;
                idleDelayMs = 100;
                continue;
            }

            if (once == true)
            {
                break;
            }

            RunRecord? latestRun = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
            if (latestRun is null || RunStateMachine.IsTerminal(latestRun.State))
            {
                IReadOnlyList<RunEventRecord> trailing = await openControlStore
                    .QueryRunEventsAsync(runId, cursor, 100, ct)
                    .ConfigureAwait(false);

                if (trailing.Count > 0)
                {
                    foreach (RunEventRecord ev in trailing)
                    {
                        cursor = ev.EventSeq;
                        string payload = Encoding.UTF8.GetString(ev.PayloadUtf8Json.Span);
                        string formattedSse = FormatSseEvent(
                            ev.EventSeq.ToString(CultureInfo.InvariantCulture),
                            ev.EventType,
                            payload);
                        await ctx.Response.WriteAsync(formattedSse, ct).ConfigureAwait(false);
                    }

                    await ctx.Response.Body.FlushAsync(ct).ConfigureAwait(false);
                    idleDelayMs = 100;
                    continue;
                }

                break;
            }

            if (DateTimeOffset.UtcNow - lastKeepAlive >= TimeSpan.FromSeconds(5))
            {
                await ctx.Response.WriteAsync(": keepalive\n\n", ct).ConfigureAwait(false);
                await ctx.Response.Body.FlushAsync(ct).ConfigureAwait(false);
                lastKeepAlive = DateTimeOffset.UtcNow;
            }

            bool notified = await notifier
                .WaitForUpdateAsync(runId, TimeSpan.FromMilliseconds(idleDelayMs), ct)
                .ConfigureAwait(false);
            idleDelayMs = notified
                ? 100
                : idleDelayMs switch
                {
                    < 250 => 250,
                    < 500 => 500,
                    _ => 1000,
                };
        }
    }

    private static async Task<IResult> GetTaskAttemptsAsync(
        HttpContext ctx,
        string id,
        IFrontierStore frontierStore,
        IRunStore runStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:read permission.");
        }

        if (!GlobalTaskId.TryParse(id, CultureInfo.InvariantCulture, out GlobalTaskId taskId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Task ID", "Task ID must be a positive decimal integer.");
        }

        TaskQueryRecord? task = await frontierStore.QueryTaskAsync(taskId, ct).ConfigureAwait(false);
        if (task is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Task Not Found", $"Task '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(task.Spec.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Task attempts is forbidden.");
        }

        IReadOnlyList<TaskAttemptRecord> attempts = await runStore.QueryAttemptsAsync(taskId, ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            taskId = taskId.ToString(),
            state = task.State.ToString(),
            items = attempts.Select(static a => new TaskAttemptDto(
                a.TaskId.ToString(),
                a.AttemptEpoch.Value,
                a.RunId.ToString(),
                a.WorkerId.Value,
                a.WorkerIncarnation,
                a.Outcome?.ToString(),
                a.ErrorCategory,
                a.ErrorMessage,
                a.ClaimedAtUtc,
                a.CompletedAtUtc,
                a.QueueWaitMs,
                a.QuotaWaitMs,
                a.HttpMs,
                a.PlaywrightMs,
                a.DownloadMs,
                a.ParseMs,
                a.CommitMs,
                a.HttpStatusCode,
                a.ResponseBytes)).ToArray(),
        });
    }

    private static async Task<IResult> ReplayTaskAsync(
        HttpContext ctx,
        string id,
        ReplayTaskHttpRequest? request,
        IFrontierStore frontierStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:write permission.");
        }

        if (!GlobalTaskId.TryParse(id, CultureInfo.InvariantCulture, out GlobalTaskId taskId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Task ID", "Task ID must be a positive decimal integer.");
        }

        TaskQueryRecord? task = await frontierStore.QueryTaskAsync(taskId, ct).ConfigureAwait(false);
        if (task is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Task Not Found", $"Task '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(task.Spec.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Replaying another tenant's Task is forbidden.");
        }

        try
        {
            TaskReplayResult result = await openControlStore
                .ReplayFailedTaskAsync(taskId, caller.TenantId.Value, request?.Reason, ct)
                .ConfigureAwait(false);

            notifier.NotifyRunUpdated(result.RunId);
            return Results.Ok(new
            {
                taskId = result.TaskId.ToString(),
                runId = result.RunId.ToString(),
                previousState = result.PreviousState.ToString(),
                currentState = result.CurrentState.ToString(),
                currentEpoch = result.CurrentEpoch.Value,
                runReopened = result.RunReopened,
            });
        }
        catch (InvalidStateTransitionException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Invalid Task State", ex.Message);
        }
    }

    private static async Task<IResult> GetResourcePolicyAsync(
        HttpContext ctx,
        string scope,
        string id,
        IQuotaGrantAuthority quotaAuthority,
        IRunStore runStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("policies:read") &&
            !caller.HasScope("policies:write") &&
            !caller.HasScope("resources:read") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks policies:read permission.");
        }

        (ResourceScopeKey? resolvedKey, IResult? errorResult) = await TryResolveResourcePolicyScopeKeyAsync(
            caller,
            scope,
            id,
            isWrite: false,
            runStore,
            ct).ConfigureAwait(false);
        if (errorResult is not null || resolvedKey is not ResourceScopeKey key)
        {
            return errorResult!;
        }

        QuotaScopeOccupancy? occupancy = await quotaAuthority.GetScopeOccupancyAsync(key, ct).ConfigureAwait(false);
        if (occupancy is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Policy Not Found", $"No resource policy found for {key.Kind}/{key.ScopeId}.");
        }

        return Results.Ok(new
        {
            scope = occupancy.Scope.Kind.ToString(),
            scopeId = occupancy.Scope.ScopeId,
            policyRevision = occupancy.PolicyRevision.Value,
            maxConcurrency = occupancy.MaxConcurrency,
            maxRequestsPerSecond = occupancy.MaxRequestsPerSecond,
            maxBufferedBytes = occupancy.MaxBufferedBytes,
            enforcementState = occupancy.EnforcementState.ToString(),
            activeConcurrency = occupancy.ActiveConcurrency,
            frozenConcurrency = occupancy.FrozenConcurrency,
            availableConcurrency = occupancy.AvailableConcurrency,
            availableRateTokens = occupancy.AvailableRateTokens,
        });
    }

    private static async Task<IResult> PatchResourcePolicyAsync(
        HttpContext ctx,
        string scope,
        string id,
        PatchResourcePolicyHttpRequest request,
        IQuotaGrantAuthority quotaAuthority,
        IRunStore runStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("policies:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks policies:write permission.");
        }

        (ResourceScopeKey? resolvedKey, IResult? errorResult) = await TryResolveResourcePolicyScopeKeyAsync(
            caller,
            scope,
            id,
            isWrite: true,
            runStore,
            ct).ConfigureAwait(false);
        if (errorResult is not null || resolvedKey is not ResourceScopeKey key)
        {
            return errorResult!;
        }

        ResourcePolicySnapshot? existing = await quotaAuthority.GetPolicySnapshotAsync(key, ct).ConfigureAwait(false);
        if (existing is not null &&
            request.ExpectedRevision.HasValue &&
            existing.Policy.Revision.Value != request.ExpectedRevision.Value)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Policy Revision Conflict",
                $"Expected revision {request.ExpectedRevision.Value}, but authoritative revision is {existing.Policy.Revision.Value}.");
        }

        PolicyRevision nextRev = existing is null
            ? new PolicyRevision(request.ExpectedRevision ?? 1)
            : existing.Policy.Revision.Next();

        ResourceQuotaPolicy nextPolicy = new(
            key,
            nextRev,
            request.MaxConcurrency,
            request.MaxRequestsPerSecond,
            request.MaxBufferedBytes);

        ResourcePolicySnapshot updated = await quotaAuthority.UpsertPolicyAsync(nextPolicy, ct).ConfigureAwait(false);
        QuotaScopeOccupancy? occupancy = await quotaAuthority.GetScopeOccupancyAsync(key, ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            scope = key.Kind.ToString(),
            scopeId = key.ScopeId,
            policyRevision = updated.Policy.Revision.Value,
            maxConcurrency = updated.Policy.MaxConcurrency,
            maxRequestsPerSecond = updated.Policy.MaxRequestsPerSecond,
            maxBufferedBytes = updated.Policy.MaxBufferedBytes,
            enforcementState = (occupancy?.EnforcementState ?? updated.Policy.State).ToString(),
            activeConcurrency = occupancy?.ActiveConcurrency ?? updated.CurrentInFlight,
            frozenConcurrency = occupancy?.FrozenConcurrency ?? 0,
        });
    }

    private static async ValueTask<(ResourceScopeKey? Key, IResult? Error)> TryResolveResourcePolicyScopeKeyAsync(
        CallerPrincipal caller,
        string scope,
        string id,
        bool isWrite,
        IRunStore runStore,
        CancellationToken ct)
    {
        if (!Enum.TryParse<ResourceScopeKind>(scope, ignoreCase: true, out ResourceScopeKind kind) ||
            !Enum.IsDefined(kind))
        {
            return (null, MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Resource Scope", $"Unknown resource scope '{scope}'."));
        }

        string normalizedId = id.Trim();
        if (string.IsNullOrWhiteSpace(normalizedId))
        {
            return (null, MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Resource Scope ID", "Resource scope id must be non-empty."));
        }

        switch (kind)
        {
            case ResourceScopeKind.Global:
            {
                if (!string.Equals(normalizedId, "global", StringComparison.OrdinalIgnoreCase))
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status400BadRequest,
                        "Invalid Global Resource Scope ID",
                        $"Global resource policy scopeId must be 'global', got '{normalizedId}'."));
                }

                if (isWrite && !caller.IsOperatorAdmin)
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status403Forbidden,
                        "Forbidden",
                        "Modifying 'Global' resource policy requires operator admin privileges."));
                }

                return (new ResourceScopeKey(ResourceScopeKind.Global, "global"), null);
            }

            case ResourceScopeKind.Tenant:
            {
                if (normalizedId.StartsWith("tenant:", StringComparison.OrdinalIgnoreCase))
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status400BadRequest,
                        "Invalid Tenant Resource Scope ID",
                        "Tenant scopeId must be the bare tenant ID without a 'tenant:' prefix."));
                }

                if (!caller.CanAccessTenant(new TenantId(normalizedId)))
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status403Forbidden,
                        "Forbidden",
                        isWrite ? "Cannot modify another tenant's resource policy." : "Cannot inspect another tenant's resource policy."));
                }

                return (new ResourceScopeKey(ResourceScopeKind.Tenant, normalizedId), null);
            }

            case ResourceScopeKind.Source:
            case ResourceScopeKind.Worker:
            case ResourceScopeKind.Domain:
            case ResourceScopeKind.Ip:
            {
                if (normalizedId.StartsWith("tenant:", StringComparison.OrdinalIgnoreCase))
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status400BadRequest,
                        "Invalid Shared Resource Scope ID",
                        $"'{kind}' resource policy scopeId is a shared bare identifier and cannot use a 'tenant:' prefix."));
                }

                if (!caller.IsOperatorAdmin)
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status403Forbidden,
                        "Forbidden",
                        isWrite
                            ? $"Modifying '{kind}' resource policy requires operator admin privileges."
                            : $"Inspecting shared '{kind}' resource policy requires operator admin privileges."));
                }

                return (new ResourceScopeKey(kind, normalizedId), null);
            }

            case ResourceScopeKind.Solution:
            case ResourceScopeKind.Spider:
            {
                if (normalizedId.StartsWith("tenant:", StringComparison.OrdinalIgnoreCase))
                {
                    string remainder = normalizedId["tenant:".Length..];
                    int colonIdx = remainder.IndexOf(':', StringComparison.Ordinal);
                    if (colonIdx <= 0 || colonIdx == remainder.Length - 1)
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status400BadRequest,
                            "Invalid Tenant-Qualified Scope ID",
                            $"Tenant-qualified '{kind}' scopeId must have format 'tenant:<tenantId>:<id>'."));
                    }

                    string scopedTenant = remainder[..colonIdx].Trim();
                    string subId = remainder[(colonIdx + 1)..].Trim();
                    if (string.IsNullOrWhiteSpace(scopedTenant) || string.IsNullOrWhiteSpace(subId))
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status400BadRequest,
                            "Invalid Tenant-Qualified Scope ID",
                            $"Tenant-qualified '{kind}' scopeId must have non-empty tenant and target identifiers."));
                    }

                    if (!caller.CanAccessTenant(new TenantId(scopedTenant)))
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status403Forbidden,
                            "Forbidden",
                            isWrite ? "Cannot modify another tenant's resource policy." : "Cannot inspect another tenant's resource policy."));
                    }

                    return (new ResourceScopeKey(kind, $"tenant:{scopedTenant}:{subId}"), null);
                }

                if (isWrite && !caller.IsOperatorAdmin)
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status403Forbidden,
                        "Forbidden",
                        $"Modifying shared '{kind}' resource policy requires operator admin privileges."));
                }

                return (new ResourceScopeKey(kind, normalizedId), null);
            }

            case ResourceScopeKind.Run:
            {
                if (normalizedId.StartsWith("tenant:", StringComparison.OrdinalIgnoreCase))
                {
                    string remainder = normalizedId["tenant:".Length..];
                    int colonIdx = remainder.IndexOf(':', StringComparison.Ordinal);
                    if (colonIdx <= 0 || colonIdx == remainder.Length - 1)
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status400BadRequest,
                            "Invalid Tenant-Qualified Run Scope ID",
                            "Tenant-qualified 'Run' scopeId must have format 'tenant:<tenantId>:<runId>'."));
                    }

                    string scopedTenant = remainder[..colonIdx].Trim();
                    string runIdText = remainder[(colonIdx + 1)..].Trim();
                    if (string.IsNullOrWhiteSpace(scopedTenant) ||
                        !long.TryParse(runIdText, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long scopedRunId) ||
                        scopedRunId <= 0)
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status400BadRequest,
                            "Invalid Tenant-Qualified Run Scope ID",
                            "Tenant-qualified 'Run' scopeId must contain a valid positive numeric runId."));
                    }

                    if (!caller.CanAccessTenant(new TenantId(scopedTenant)))
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status403Forbidden,
                            "Forbidden",
                            isWrite ? "Cannot modify another tenant's resource policy." : "Cannot inspect another tenant's resource policy."));
                    }

                    return (new ResourceScopeKey(ResourceScopeKind.Run, $"tenant:{scopedTenant}:{scopedRunId.ToString(System.Globalization.CultureInfo.InvariantCulture)}"), null);
                }

                if (!long.TryParse(normalizedId, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out long runIdValue) ||
                    runIdValue <= 0)
                {
                    return (null, MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status400BadRequest,
                        "Invalid Run Scope ID",
                        "Run resource policy scopeId must be a valid positive numeric runId or 'tenant:<tenantId>:<runId>'."));
                }

                if (!caller.IsOperatorAdmin)
                {
                    RunRecord? run = await runStore.GetRunAsync(new RunId(runIdValue), ct).ConfigureAwait(false);
                    if (run is null)
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status404NotFound,
                            "Run Not Found",
                            $"Run '{runIdValue}' was not found."));
                    }

                    if (!caller.CanAccessTenant(run.TenantId))
                    {
                        return (null, MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status403Forbidden,
                            "Forbidden",
                            isWrite ? "Cannot modify another tenant's Run resource policy." : "Cannot inspect another tenant's Run resource policy."));
                    }
                }

                return (new ResourceScopeKey(ResourceScopeKind.Run, runIdValue.ToString(System.Globalization.CultureInfo.InvariantCulture)), null);
            }

            default:
                return (null, MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Resource Scope", $"Unknown resource scope '{scope}'."));
        }
    }

    private static async Task<IResult> CreatePlanAsync(
        HttpContext ctx,
        CreateTriggerPlanHttpRequest request,
        ITriggerEngine triggerEngine,
        ITriggerStore triggerStore,
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:write or runs:write permission.");
        }

        TenantId tenantId = string.IsNullOrWhiteSpace(request.TenantId) ? caller.TenantId : new TenantId(request.TenantId.Trim());
        if (!caller.CanAccessTenant(tenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot create a Plan for another tenant.");
        }

        if (string.IsNullOrWhiteSpace(request.PlanId) || string.IsNullOrWhiteSpace(request.SpiderId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Request", "planId and spiderId are required.");
        }

        SpiderId spiderId = new(request.SpiderId.Trim());
        string? requestedVersion = string.IsNullOrWhiteSpace(request.SpiderVersion) ? null : request.SpiderVersion.Trim();
        string[] requiredOps = string.IsNullOrWhiteSpace(request.TargetOperation)
            ? Array.Empty<string>()
            : [request.TargetOperation.Trim()];

        (AdmittedExternalSpiderTarget? admitted, IResult? admissionError) = await TryAdmitExternalSpiderAsync(
            pluginStore,
            registry,
            spiderId,
            requestedVersion,
            pinnedVersion: null,
            requireActive: true,
            requireMetadata: requiredOps.Length > 0,
            requiredOpenApiOperations: requiredOps,
            ct).ConfigureAwait(false);
        if (admissionError is not null || admitted is null)
        {
            return admissionError!;
        }

        IResult? planCapError = ValidateRequiredCapabilities(admitted.Version, spiderId, serverOptions, ctx);
        if (planCapError is not null)
        {
            return planCapError;
        }

        MisfirePolicy misfire = Enum.TryParse<MisfirePolicy>(request.MisfirePolicy, ignoreCase: true, out MisfirePolicy m)
            ? m
            : MisfirePolicy.FireOnceCoalesced;
        OverlapPolicy overlap = Enum.TryParse<OverlapPolicy>(request.OverlapPolicy, ignoreCase: true, out OverlapPolicy o)
            ? o
            : OverlapPolicy.Allow;

        byte[]? inputBytes = request.Input is { ValueKind: not JsonValueKind.Undefined and not JsonValueKind.Null } jsonInput
            ? JsonSerializer.SerializeToUtf8Bytes(jsonInput, JsonOptions)
            : null;

        int rootMaxAttempts = RetryPolicy.Default.MaxAttempts;
        if (!string.IsNullOrWhiteSpace(request.TargetOperation) && admitted.SpiderMeta is not null)
        {
            LoadedOperationMetadata? opMeta = admitted.SpiderMeta.Operations.FirstOrDefault(o =>
                string.Equals(o.OperationId, request.TargetOperation.Trim(), StringComparison.Ordinal));
            if (opMeta is not null && !opMeta.IsRetryable)
            {
                rootMaxAttempts = 1;
            }
        }

        SpiderVersionId? pinnedPlanVersion = requestedVersion is not null ? admitted.Version.VersionId : null;
        TriggerPlanSpec spec = new(
            request.PlanId.Trim(),
            tenantId,
            spiderId,
            request.CronExpression,
            request.IntervalMs.HasValue ? TimeSpan.FromMilliseconds(request.IntervalMs.Value) : null,
            request.TimeZoneId,
            request.Enabled,
            new SolutionId(string.IsNullOrWhiteSpace(request.SolutionId) ? "default" : request.SolutionId.Trim()),
            pinnedPlanVersion,
            request.OneShotAtUtc,
            misfire,
            overlap,
            request.MaxCatchUpCount,
            IdempotencyPrefix: request.IdempotencyPrefix,
            TargetOperation: request.TargetOperation,
            InputUtf8Json: inputBytes,
            SourceId: string.IsNullOrWhiteSpace(request.SourceId) ? "scheduled" : request.SourceId.Trim(),
            AuthorizationScope: string.IsNullOrWhiteSpace(request.AuthorizationScope) ? $"tenant:{tenantId.Value}" : request.AuthorizationScope.Trim(),
            SealInput: request.SealInput,
            RootMaxAttempts: rootMaxAttempts);

        try
        {
            await triggerEngine.RegisterPlanAsync(spec, ct).ConfigureAwait(false);
        }
        catch (UnauthorizedAccessException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Plan Conflict", ex.Message);
        }

        TriggerPlanStateRecord? saved = await triggerStore.GetPlanAsync(spec.PlanId, ct).ConfigureAwait(false);
        if (saved is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Plan Conflict",
                $"Plan '{spec.PlanId}' could not be verified after creation.");
        }

        if (saved.Plan.TenantId != tenantId)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Plan Conflict",
                $"Plan '{spec.PlanId}' is owned by another tenant.");
        }

        return Results.Created($"/v1/plans/{spec.PlanId}", saved);
    }

    private static async Task<IResult> GetPlanAsync(
        HttpContext ctx,
        string id,
        ITriggerStore triggerStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:read") &&
            !caller.HasScope("plans:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:read permission.");
        }

        TriggerPlanStateRecord? plan = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        if (plan is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plan Not Found", $"Plan '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(plan.Plan.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's Plan is forbidden.");
        }

        return Results.Ok(plan);
    }

    private static async Task<IResult> PatchPlanAsync(
        HttpContext ctx,
        string id,
        PatchTriggerPlanHttpRequest request,
        ITriggerStore triggerStore,
        ITriggerEngine triggerEngine,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:write or runs:write permission.");
        }

        TriggerPlanStateRecord? existing = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plan Not Found", $"Plan '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(existing.Plan.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Modifying another tenant's Plan is forbidden.");
        }

        TriggerPlanSpec updated = existing.Plan with
        {
            Enabled = request.Enabled ?? existing.Plan.Enabled,
            CronExpression = request.CronExpression ?? existing.Plan.CronExpression,
            Interval = request.IntervalMs.HasValue ? TimeSpan.FromMilliseconds(request.IntervalMs.Value) : existing.Plan.Interval,
            TimeZoneId = request.TimeZoneId ?? existing.Plan.TimeZoneId,
            MisfirePolicy = Enum.TryParse<MisfirePolicy>(request.MisfirePolicy, ignoreCase: true, out MisfirePolicy m) ? m : existing.Plan.MisfirePolicy,
            OverlapPolicy = Enum.TryParse<OverlapPolicy>(request.OverlapPolicy, ignoreCase: true, out OverlapPolicy o) ? o : existing.Plan.OverlapPolicy,
            ScheduleRevision = existing.Plan.ScheduleRevision + 1,
        };

        await triggerEngine.RegisterPlanAsync(updated, ct).ConfigureAwait(false);
        TriggerPlanStateRecord? saved = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        return Results.Ok(saved);
    }

    private static async Task<IResult> DeletePlanAsync(
        HttpContext ctx,
        string id,
        ITriggerStore triggerStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:write or runs:write permission.");
        }

        TriggerPlanStateRecord? existing = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plan Not Found", $"Plan '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(existing.Plan.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Deleting another tenant's Plan is forbidden.");
        }

        bool deleted = await triggerStore.DeletePlanAsync(existing.Plan.PlanId, existing.Plan.TenantId, ct).ConfigureAwait(false);
        return deleted
            ? Results.NoContent()
            : MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plan Not Found", $"Plan '{id}' was not found.");
    }

    private static async Task<IResult> TriggerPlanAsync(
        HttpContext ctx,
        string id,
        ITriggerStore triggerStore,
        RunCompletionNotifier notifier,
        IRunStore runStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("plans:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks plans:write or runs:write permission.");
        }

        TriggerPlanHttpRequest? body = null;
        if (ctx.Request.ContentLength is > 0 || !string.IsNullOrWhiteSpace(ctx.Request.ContentType))
        {
            try
            {
                body = await JsonSerializer.DeserializeAsync<TriggerPlanHttpRequest>(ctx.Request.Body, JsonOptions, ct).ConfigureAwait(false);
            }
            catch (JsonException)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Request", "Malformed trigger plan request body.");
            }
        }

        TriggerPlanStateRecord? existing = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Plan Not Found", $"Plan '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(existing.Plan.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Triggering another tenant's Plan is forbidden.");
        }

        TriggerPlanSpec plan = existing.Plan;
        SpiderVersionId version = plan.SpiderVersion ?? new SpiderVersionId("Maguire.Triggered", "1.0.0", "sha256:trigger");
        SolutionId solution = plan.SolutionId ?? new SolutionId("default");
        string reason = string.IsNullOrWhiteSpace(body?.Reason) ? "ManualTrigger" : body.Reason.Trim();

        DateTimeOffset now = DateTimeOffset.UtcNow;
        TriggeredOccurrenceRecord? committed = null;
        for (int attempt = 0; attempt < 5; attempt++)
        {
            DateTimeOffset fireSlot = now.AddMilliseconds(attempt);
            string idemKey = $"{(string.IsNullOrWhiteSpace(plan.IdempotencyPrefix) ? $"plan:{plan.PlanId}" : plan.IdempotencyPrefix)}:manual:{fireSlot.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture)}";
            CreateRunRequest runReq = new(
                plan.TenantId,
                solution,
                plan.SpiderId,
                version,
                IsInputSealed: plan.SealInput && !string.IsNullOrWhiteSpace(plan.TargetOperation),
                InitialState: RunState.Running,
                IdempotencyKey: idemKey,
                SourceKind: "ManualPlan",
                PlanId: plan.PlanId);

            committed = await triggerStore.TryFireOccurrenceAsync(new TriggerFireRequest(
                plan.PlanId,
                plan.ScheduleRevision,
                fireSlot,
                NextFireAtUtc: existing.NextFireAtUtc,
                FiredAtUtc: now,
                RunRequest: runReq,
                OverlapPolicy: plan.OverlapPolicy,
                MarkPlanCompleted: false,
                SkipStatus: null,
                Reason: reason,
                AdvancePlanCursor: false,
                AllowDisabledPlan: true), ct).ConfigureAwait(false);

            if (committed is not null)
            {
                break;
            }
        }

        if (committed is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Plan Trigger Conflict",
                $"Plan '{id}' could not be triggered because its schedule revision changed concurrently.");
        }

        if (committed.CreatedRunId is RunId createdRunId)
        {
            if (ctx.RequestServices.GetService<IExecutionObserver>() is IExecutionObserver observer)
            {
                RunRecord? startedRun = await runStore.GetRunAsync(createdRunId, ct).ConfigureAwait(false);
                if (startedRun is not null)
                {
                    ExecutionInfo runStarted = new(
                        ExecutionStage.Run,
                        startedRun.CreatedAtUtc,
                        startedRun.TenantId,
                        startedRun.SolutionId,
                        startedRun.SpiderId,
                        startedRun.SpiderVersion,
                        startedRun.RunId);
                    observer.OnStarted(in runStarted);
                }
            }

            notifier.NotifyRunUpdated(createdRunId);
        }

        TriggerPlanStateRecord? refreshed = await triggerStore.GetPlanAsync(id, ct).ConfigureAwait(false);
        object payload = new
        {
            planId = committed.PlanId,
            fireId = committed.FireId ?? TriggerPlanFireId.Format(committed.PlanId, committed.ScheduledFireUtc),
            scheduledAtUtc = committed.ScheduledFireUtc,
            actualTriggeredAtUtc = committed.ActualFiredAtUtc,
            status = committed.Status,
            reason = committed.Reason,
            runId = committed.CreatedRunId?.ToString(),
            replacedRunId = committed.ReplacedRunId?.ToString(),
            nextFireAtUtc = refreshed?.NextFireAtUtc,
            lastFireAtUtc = refreshed?.LastFireAtUtc,
        };

        return committed.CreatedRunId.HasValue
            ? Results.Created($"/v1/runs/{committed.CreatedRunId.Value}", payload)
            : Results.Ok(payload);
    }

    private static async Task<IResult> ListWorkersAsync(
        HttpContext ctx,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.IsOperatorAdmin && !caller.HasScope("cluster:read") && !caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Listing cluster workers requires operator admin or cluster:read permission.");
        }

        IReadOnlyList<WorkerNodeRecord> workers = await openControlStore.ListWorkersAsync(ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            items = workers.Select(static w => new
            {
                workerId = w.WorkerId.Value,
                incarnation = w.Incarnation,
                zone = w.Zone,
                state = w.State.ToString(),
                lastSeenUtc = w.LastSeenUtc,
                telemetrySequence = w.TelemetrySequence,
            }).ToArray(),
        });
    }

    private static async Task<IResult> DrainWorkerAsync(
        HttpContext ctx,
        string id,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks cluster:write permission.");
        }

        WorkerNodeRecord? drained = await openControlStore.DrainWorkerAsync(new WorkerId(id), ct).ConfigureAwait(false);
        if (drained is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Worker Not Found", $"Worker '{id}' was not found.");
        }

        ctx.RequestServices.GetService<RunCompletionNotifier>()?.NotifyWorkAvailable();

        return Results.Ok(new
        {
            workerId = drained.WorkerId.Value,
            incarnation = drained.Incarnation,
            state = drained.State.ToString(),
            lastSeenUtc = drained.LastSeenUtc,
        });
    }

    private static async Task<IResult> ListPartitionsAsync(
        HttpContext ctx,
        IClusterCoordinator coordinator,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.IsOperatorAdmin && !caller.HasScope("cluster:read") && !caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Listing cluster partitions requires operator admin or cluster:read permission.");
        }

        IReadOnlyList<PartitionOwnership> partitions = await coordinator.GetPartitionsAsync(ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            items = partitions.Select(static p => new
            {
                partitionId = p.PartitionId.Value,
                ownerWorkerId = p.OwnerWorkerId.Value,
                ownerEpoch = p.OwnerEpoch.Value,
                leaseExpiresAtUtc = p.LeaseExpiresAtUtc,
                phase = p.Phase.ToString(),
            }).ToArray(),
        });
    }

    private static async Task<IResult> UpdateRunRoutingAsync(
        HttpContext ctx,
        string id,
        UpdateRunRoutingHttpRequest request,
        IRunStore runStore,
        IOpenControlStore openControlStore,
        RunCompletionNotifier notifier,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks runs:write permission.");
        }

        if (!RunId.TryParse(id, CultureInfo.InvariantCulture, out RunId runId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Run ID", "Run ID must be a positive decimal integer.");
        }

        RunRoutingPolicy rawPolicy = new(request.Strategy, request.TargetZones, request.TargetWorkerIds);
        if (!RunRoutingPolicy.TryValidate(rawPolicy, out RunRoutingPolicy validatedPolicy, out string? routingError))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Routing Policy", routingError!);
        }

        RunRecord? existing = await runStore.GetRunAsync(runId, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(existing.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot update routing policy for another tenant's Run.");
        }

        UpdateRunRoutingResult? updated = await openControlStore.UpdateRunRoutingAsync(
            runId,
            validatedPolicy.SerializeOrNull(),
            Math.Max(1, serverOptions.PartitionCount),
            ct).ConfigureAwait(false);
        if (updated is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Run Not Found", $"Run '{id}' was not found.");
        }

        notifier.NotifyRunUpdated(runId);

        RunRoutingPolicyDto policyDto = ToRoutingPolicyDto(validatedPolicy);
        return Results.Ok(new
        {
            runId = updated.Run.RunId.ToString(),
            routingPolicy = policyDto,
            reassignedTaskCount = updated.ReassignedTaskCount,
            eligiblePartitions = updated.EligiblePartitions,
            run = ToRunDto(updated.Run),
        });
    }

    private static async Task<IResult> RebalanceClusterAsync(
        HttpContext ctx,
        IClusterCoordinator coordinator,
        RunCompletionNotifier notifier,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Rebalancing cluster partitions requires cluster:write permission.");
        }

        IClusterPartitionRebalancer? rebalancer = ctx.RequestServices.GetService<IClusterPartitionRebalancer>()
            ?? coordinator as IClusterPartitionRebalancer;
        if (rebalancer is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status501NotImplemented,
                "Not Supported",
                "The configured cluster coordinator does not support partition rebalancing.");
        }

        ClusterRebalanceResult result = await rebalancer.RebalancePartitionsAsync(
            Math.Max(1, serverOptions.PartitionCount),
            serverOptions.LeaseDuration,
            serverOptions.WorkerStaleThreshold,
            ct).ConfigureAwait(false);

        notifier.NotifyWorkAvailable();

        return Results.Ok(new
        {
            rebalancedCount = result.RebalancedCount,
            activeWorkerCount = result.ActiveWorkerCount,
            partitionCount = result.PartitionCount,
            partitions = result.Partitions.Select(static p => new
            {
                partitionId = p.PartitionId.Value,
                ownerWorkerId = p.OwnerWorkerId.Value,
                ownerEpoch = p.OwnerEpoch.Value,
                leaseExpiresAtUtc = p.LeaseExpiresAtUtc,
                phase = p.Phase.ToString(),
            }).ToArray(),
        });
    }

    private static async Task<IResult> GetControlOperationAsync(
        HttpContext ctx,
        string id,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write") &&
            !caller.HasScope("spiders:read") &&
            !caller.HasScope("spiders:write") &&
            !caller.HasScope("cluster:read") &&
            !caller.HasScope("cluster:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks permission to inspect control operations.");
        }

        ControlOperationRecord? op = await openControlStore.GetControlOperationAsync(id, ct).ConfigureAwait(false);
        if (op is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Operation Not Found", $"Control operation '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(op.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's operation is forbidden.");
        }

        return Results.Ok(new
        {
            operationId = op.OperationId,
            tenantId = op.TenantId.Value,
            operationKind = op.OperationKind,
            targetId = op.TargetId,
            status = op.Status.ToString(),
            targetState = op.TargetState,
            appliedRevision = op.AppliedRevision,
            createdAtUtc = op.CreatedAtUtc,
            completedAtUtc = op.CompletedAtUtc,
        });
    }

    private static async Task<IResult> CreateSubscriptionAsync(
        HttpContext ctx,
        CreateSubscriptionHttpRequest request,
        ISubscriptionStore subscriptionStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Caller lacks subscriptions:write or runs:write permission.");
        }

        if (string.IsNullOrWhiteSpace(request.SubscriptionId) ||
            string.IsNullOrWhiteSpace(request.Kind) ||
            string.IsNullOrWhiteSpace(request.Destination))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Subscription Request",
                "subscriptionId, kind, and destination are required.");
        }

        TenantId tenantId = string.IsNullOrWhiteSpace(request.TenantId) ? caller.TenantId : new TenantId(request.TenantId.Trim());
        if (!caller.CanAccessTenant(tenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot create a Subscription for another tenant.");
        }

        if (!Enum.TryParse<SubscriptionKind>(request.Kind, ignoreCase: true, out SubscriptionKind kind))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Subscription Kind", $"Unsupported subscription kind '{request.Kind}'.");
        }

        if (kind == SubscriptionKind.Webhook)
        {
            if (!Uri.TryCreate(request.Destination, UriKind.Absolute, out Uri? destUri))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Webhook URI", "Webhook destination must be an absolute URI.");
            }

            WebhookSecurityPolicy policy = serverOptions.AllowInsecureLoopbackWebhooks
                ? new WebhookSecurityPolicy
                {
                    BlockLoopback = false,
                    BlockPrivateNetworks = true,
                    BlockLinkLocalAndMetadata = true,
                    ResolveDns = true,
                }
                : new WebhookSecurityPolicy();

            try
            {
                await new WebhookEndpointValidator(policy).ValidateOrThrowAsync(destUri, ct).ConfigureAwait(false);
            }
            catch (UnauthorizedAccessException ex)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "SSRF Policy Violation", ex.Message);
            }
        }

        DeliverySubscription sub = new(
            request.SubscriptionId.Trim(),
            tenantId,
            kind,
            request.Destination.Trim(),
            request.SecretRef,
            request.EventTypeFilter,
            request.IsActive,
            DateTimeOffset.UtcNow);

        try
        {
            await subscriptionStore.UpsertSubscriptionAsync(sub, ct).ConfigureAwait(false);
        }
        catch (UnauthorizedAccessException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Subscription Conflict", ex.Message);
        }

        return Results.Created($"/v1/subscriptions/{sub.SubscriptionId}", new
        {
            subscriptionId = sub.SubscriptionId,
            tenantId = sub.TenantId.Value,
            kind = sub.Kind.ToString(),
            destination = sub.Destination,
            secretRef = sub.SecretRef,
            eventTypeFilter = sub.EventTypeFilter,
            isActive = sub.IsActive,
            createdAtUtc = sub.CreatedAtUtc,
        });
    }

    private static async Task<IResult> GetSubscriptionDeliveriesAsync(
        HttpContext ctx,
        string id,
        int? limit,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:read") &&
            !caller.HasScope("subscriptions:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks subscriptions:read permission.");
        }

        TenantId? ownerTenant = await openControlStore.GetSubscriptionOwnerTenantAsync(id, ct).ConfigureAwait(false);
        if (ownerTenant.HasValue && !caller.CanAccessTenant(ownerTenant.Value))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's subscription deliveries is forbidden.");
        }

        DeliverySubscription? sub = await openControlStore.GetSubscriptionAsync(id, ct).ConfigureAwait(false);
        if (sub is null || !ownerTenant.HasValue)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Subscription Not Found", $"Subscription '{id}' was not found.");
        }

        if (ownerTenant.Value != sub.TenantId || !caller.CanAccessTenant(sub.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's subscription deliveries is forbidden.");
        }

        IReadOnlyList<DeliveryAttemptRecord> deliveries = await openControlStore
            .ListSubscriptionDeliveriesAsync(id, limit ?? 100, ct)
            .ConfigureAwait(false);

        return Results.Ok(new
        {
            subscriptionId = sub.SubscriptionId,
            items = deliveries.Select(static d => new
            {
                deliveryId = d.DeliveryId.ToString(CultureInfo.InvariantCulture),
                eventId = d.EventId.ToString(),
                subscriptionId = d.SubscriptionId,
                attemptNumber = d.AttemptNumber,
                status = d.Status.ToString(),
                attemptedAtUtc = d.AttemptedAtUtc,
                nextRetryAtUtc = d.NextRetryAtUtc,
                errorMessage = d.ErrorMessage,
            }).ToArray(),
        });
    }

    private static async Task<IResult> ListSubscriptionsAsync(
        HttpContext ctx,
        string? tenantId,
        bool? isActive,
        string? kind,
        int? limit,
        ISubscriptionStore subscriptionStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:read") &&
            !caller.HasScope("subscriptions:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks subscriptions:read permission.");
        }

        TenantId? tenantFilter = null;
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            TenantId parsedTenant = new(tenantId.Trim());
            if (!caller.CanAccessTenant(parsedTenant))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot query subscriptions belonging to another tenant.");
            }

            tenantFilter = parsedTenant;
        }

        SubscriptionKind? kindFilter = null;
        if (!string.IsNullOrWhiteSpace(kind))
        {
            if (!Enum.TryParse<SubscriptionKind>(kind, ignoreCase: true, out SubscriptionKind parsedKind) || !Enum.IsDefined(parsedKind))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Subscription Kind", $"Unsupported subscription kind '{kind}'.");
            }

            kindFilter = parsedKind;
        }

        IReadOnlyList<string>? allowedTenants = caller.IsOperatorAdmin ? null : [caller.TenantId.Value];
        IReadOnlyList<DeliverySubscription> subs = await subscriptionStore
            .ListSubscriptionsAsync(allowedTenants, tenantFilter, isActive, kindFilter, Math.Clamp(limit ?? 100, 1, 200), ct)
            .ConfigureAwait(false);

        return Results.Ok(new
        {
            items = subs.Select(static s => new
            {
                subscriptionId = s.SubscriptionId,
                tenantId = s.TenantId.Value,
                kind = s.Kind.ToString(),
                destination = s.Destination,
                secretRef = s.SecretRef,
                eventTypeFilter = s.EventTypeFilter,
                isActive = s.IsActive,
                createdAtUtc = s.CreatedAtUtc,
            }).ToArray(),
        });
    }

    private static async Task<IResult> PatchSubscriptionAsync(
        HttpContext ctx,
        string id,
        PatchSubscriptionHttpRequest request,
        IOpenControlStore openControlStore,
        ISubscriptionStore subscriptionStore,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks subscriptions:write or runs:write permission.");
        }

        DeliverySubscription? existing = await openControlStore.GetSubscriptionAsync(id, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Subscription Not Found", $"Subscription '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(existing.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Modifying another tenant's subscription is forbidden.");
        }

        string nextDestination = string.IsNullOrWhiteSpace(request.Destination) ? existing.Destination : request.Destination.Trim();
        if (existing.Kind == SubscriptionKind.Webhook && !string.Equals(nextDestination, existing.Destination, StringComparison.Ordinal))
        {
            if (!Uri.TryCreate(nextDestination, UriKind.Absolute, out Uri? destUri))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Webhook URI", "Webhook destination must be an absolute URI.");
            }

            WebhookSecurityPolicy policy = serverOptions.AllowInsecureLoopbackWebhooks
                ? new WebhookSecurityPolicy
                {
                    BlockLoopback = false,
                    BlockPrivateNetworks = true,
                    BlockLinkLocalAndMetadata = true,
                    ResolveDns = true,
                }
                : new WebhookSecurityPolicy();

            try
            {
                await new WebhookEndpointValidator(policy).ValidateOrThrowAsync(destUri, ct).ConfigureAwait(false);
            }
            catch (UnauthorizedAccessException ex)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "SSRF Policy Violation", ex.Message);
            }
        }

        DeliverySubscription updated = existing with
        {
            Destination = nextDestination,
            SecretRef = request.SecretRef ?? existing.SecretRef,
            EventTypeFilter = request.EventTypeFilter ?? existing.EventTypeFilter,
            IsActive = request.IsActive ?? existing.IsActive,
        };

        await subscriptionStore.UpsertSubscriptionAsync(updated, ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            subscriptionId = updated.SubscriptionId,
            tenantId = updated.TenantId.Value,
            kind = updated.Kind.ToString(),
            destination = updated.Destination,
            secretRef = updated.SecretRef,
            eventTypeFilter = updated.EventTypeFilter,
            isActive = updated.IsActive,
            createdAtUtc = updated.CreatedAtUtc,
        });
    }

    private static async Task<IResult> DeleteSubscriptionAsync(
        HttpContext ctx,
        string id,
        IOpenControlStore openControlStore,
        ISubscriptionStore subscriptionStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks subscriptions:write or runs:write permission.");
        }

        DeliverySubscription? existing = await openControlStore.GetSubscriptionAsync(id, ct).ConfigureAwait(false);
        if (existing is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Subscription Not Found", $"Subscription '{id}' was not found.");
        }

        if (!caller.CanAccessTenant(existing.TenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Deleting another tenant's subscription is forbidden.");
        }

        bool deleted = await subscriptionStore.DeleteSubscriptionAsync(existing.SubscriptionId, existing.TenantId, ct).ConfigureAwait(false);
        return deleted
            ? Results.NoContent()
            : MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Subscription Not Found", $"Subscription '{id}' was not found.");
    }

    private static async Task<IResult> QueryOutboxAsync(
        HttpContext ctx,
        string? tenantId,
        string? state,
        string? subscriptionId,
        int? limit,
        IOutboxStore outboxStore,
        IOpenControlStore openControlStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:read") &&
            !caller.HasScope("subscriptions:write") &&
            !caller.HasScope("runs:read") &&
            !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks subscriptions:read or runs:read permission.");
        }

        TenantId? tenantFilter = null;
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            TenantId parsedTenant = new(tenantId.Trim());
            if (!caller.CanAccessTenant(parsedTenant))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot query outbox events belonging to another tenant.");
            }

            tenantFilter = parsedTenant;
        }

        OutboxDeliveryState? stateFilter = null;
        if (!string.IsNullOrWhiteSpace(state))
        {
            if (!Enum.TryParse<OutboxDeliveryState>(state, ignoreCase: true, out OutboxDeliveryState parsedState) || !Enum.IsDefined(parsedState))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Outbox State", $"Unknown outbox delivery state '{state}'.");
            }

            stateFilter = parsedState;
        }

        if (!string.IsNullOrWhiteSpace(subscriptionId))
        {
            DeliverySubscription? sub = await openControlStore.GetSubscriptionAsync(subscriptionId.Trim(), ct).ConfigureAwait(false);
            if (sub is not null && !caller.CanAccessTenant(sub.TenantId))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot query outbox events for another tenant's subscription.");
            }
        }

        OutboxEventsQuery query = new(
            AllowedTenantIds: caller.IsOperatorAdmin ? null : [caller.TenantId.Value],
            TenantId: tenantFilter,
            State: stateFilter,
            SubscriptionId: string.IsNullOrWhiteSpace(subscriptionId) ? null : subscriptionId.Trim(),
            Limit: Math.Clamp(limit ?? 100, 1, 200));

        IReadOnlyList<OutboxEventRecord> events = await outboxStore.QueryEventsAsync(query, ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            items = events.Select(static e =>
            {
                JsonElement? parsedPayload = null;
                if (!e.PayloadUtf8Json.IsEmpty)
                {
                    try
                    {
                        using JsonDocument doc = JsonDocument.Parse(e.PayloadUtf8Json);
                        parsedPayload = doc.RootElement.Clone();
                    }
                    catch (JsonException)
                    {
                    }
                }

                return new
                {
                    eventId = e.EventId.ToString(),
                    runId = e.RunId.ToString(),
                    taskId = e.TaskId.ToString(),
                    tenantId = e.TenantId?.Value,
                    eventType = e.EventType,
                    deliveryState = e.DeliveryState.ToString(),
                    attempts = e.Attempts,
                    availableAtUtc = e.AvailableAtUtc,
                    createdAtUtc = e.CreatedAtUtc,
                    lastError = e.LastError,
                    claimEpoch = e.ClaimEpoch,
                    payload = parsedPayload,
                };
            }).ToArray(),
        });
    }

    private static async Task<IResult> ReplayOutboxEventAsync(
        HttpContext ctx,
        string eventId,
        IOutboxStore outboxStore,
        IRunStore runStore,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("subscriptions:write") && !caller.HasScope("runs:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks subscriptions:write or runs:write permission.");
        }

        if (!Maguire.Abstractions.Identifiers.EventId.TryParse(eventId, CultureInfo.InvariantCulture, out Maguire.Abstractions.Identifiers.EventId parsedEventId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Event ID", "eventId must be a positive decimal integer.");
        }

        OutboxEventRecord? ev = await outboxStore.GetEventAsync(parsedEventId, ct).ConfigureAwait(false);
        if (ev is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Outbox Event Not Found", $"Outbox event '{eventId}' was not found.");
        }

        TenantId? ownerTenant = ev.TenantId;
        if (!ownerTenant.HasValue)
        {
            RunRecord? run = await runStore.GetRunAsync(ev.RunId, ct).ConfigureAwait(false);
            ownerTenant = run?.TenantId;
        }

        if (ownerTenant.HasValue)
        {
            if (!caller.CanAccessTenant(ownerTenant.Value))
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Replaying another tenant's outbox event is forbidden.");
            }
        }
        else if (!caller.IsOperatorAdmin)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Replaying an unattributed outbox event requires operator admin permission.");
        }

        bool replayed = await outboxStore
            .ReplayDeadLetterAsync(parsedEventId, caller.TenantId.Value, DateTimeOffset.UtcNow, ct)
            .ConfigureAwait(false);
        if (!replayed)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Outbox Event Not Replayable",
                $"Outbox event '{eventId}' is in state '{ev.DeliveryState}' and can only be replayed from DeadLetter.");
        }

        ctx.RequestServices.GetService<RunCompletionNotifier>()?.NotifyWorkAvailable();

        return Results.Ok(new
        {
            eventId = parsedEventId.ToString(),
            replayed = true,
            deliveryState = OutboxDeliveryState.Pending.ToString(),
        });
    }

    private static async Task<IResult> UpsertTenantSecretAsync(
        HttpContext ctx,
        string secretRef,
        UpsertTenantSecretHttpRequest request,
        ITenantSecretVault secretVault,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("runs:write") && !caller.HasScope("secrets:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Caller lacks runs:write or secrets:write permission.");
        }

        TenantId tenantId = string.IsNullOrWhiteSpace(request.TenantId)
            ? caller.TenantId
            : new TenantId(request.TenantId.Trim());
        if (!caller.CanAccessTenant(tenantId))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Cannot write secrets for another tenant.");
        }

        if (string.IsNullOrEmpty(request.Value))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Request",
                "Secret value must be non-empty.");
        }

        string normalizedRef;
        try
        {
            normalizedRef = AesGcmTenantSecretVault.ValidateAndNormalizeSecretRef(secretRef);
        }
        catch (ArgumentException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Secret Reference",
                ex.Message);
        }

        await secretVault.UpsertSecretAsync(tenantId, normalizedRef, request.Value, ct).ConfigureAwait(false);
        return Results.Ok(new
        {
            tenantId = tenantId.Value,
            secretRef = normalizedRef,
            stored = true,
        });
    }

    private sealed record AdmittedExternalSpiderTarget(
        PluginVersionRecord Version,
        LoadedSpiderMetadata? SpiderMeta);

    private static async ValueTask<(AdmittedExternalSpiderTarget? Target, IResult? Error)> TryAdmitExternalSpiderAsync(
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        SpiderId spiderId,
        string? requestedVersion,
        SpiderVersionId? pinnedVersion,
        bool requireActive,
        bool requireMetadata,
        IReadOnlyList<string>? requiredOpenApiOperations,
        CancellationToken ct)
    {
        PluginVersionRecord? versionRecord = null;
        if (pinnedVersion is not null)
        {
            versionRecord = await pluginStore.GetVersionAsync(pinnedVersion, ct).ConfigureAwait(false);
        }
        else if (!string.IsNullOrWhiteSpace(requestedVersion))
        {
            IReadOnlyList<PluginVersionRecord> all = await pluginStore
                .ListVersionsAsync(packageId: null, includeDevSessions: false, ct)
                .ConfigureAwait(false);
            versionRecord = all.FirstOrDefault(r =>
                r.SpiderIds.Any(s => string.Equals(s.Value, spiderId.Value, StringComparison.Ordinal)) &&
                string.Equals(r.VersionId.Version, requestedVersion.Trim(), StringComparison.Ordinal));
        }
        else
        {
            versionRecord = await pluginStore.ResolveDefaultVersionAsync(spiderId, ct).ConfigureAwait(false);
            if (versionRecord is null)
            {
                IReadOnlyList<PluginVersionRecord> all = await pluginStore
                    .ListVersionsAsync(packageId: null, includeDevSessions: false, ct)
                    .ConfigureAwait(false);
                PluginVersionRecord? nonActive = all.FirstOrDefault(r =>
                    r.SpiderIds.Any(s => string.Equals(s.Value, spiderId.Value, StringComparison.Ordinal)));
                if (nonActive is not null)
                {
                    return (
                        null,
                        MaguireAuthHttpContextExtensions.Problem(
                            StatusCodes.Status409Conflict,
                            "Plugin Version Not Active",
                            $"Spider '{spiderId.Value}' version '{nonActive.VersionId.Version}' is in state '{nonActive.State}' and cannot accept new work."));
                }
            }
        }

        if (versionRecord is null)
        {
            return (
                null,
                MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status404NotFound,
                    "Spider Not Found",
                    $"No registered version found for spider '{spiderId.Value}'."));
        }

        if (requireActive && versionRecord.State != PluginLifecycleState.Active)
        {
            return (
                null,
                MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status409Conflict,
                    "Plugin Version Not Active",
                    $"Spider '{spiderId.Value}' version '{versionRecord.VersionId.Version}' is in state '{versionRecord.State}' and cannot accept new work."));
        }

        bool needsMetadata = requireMetadata || (requiredOpenApiOperations is { Count: > 0 });
        LoadedSpiderMetadata? spiderMeta = null;
        if (needsMetadata)
        {
            spiderMeta = await TryResolveSpiderMetadataAsync(pluginStore, registry, versionRecord, spiderId, ct)
                .ConfigureAwait(false);
            if (spiderMeta is null)
            {
                return (
                    null,
                    MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status404NotFound,
                        "Spider Not Found",
                        $"Spider '{spiderId.Value}' was not found in package '{versionRecord.VersionId}'."));
            }

            if (requiredOpenApiOperations is { Count: > 0 })
            {
                foreach (string opId in requiredOpenApiOperations)
                {
                    LoadedOperationMetadata? opMeta = spiderMeta.Operations.FirstOrDefault(o =>
                        string.Equals(o.OperationId, opId, StringComparison.Ordinal));
                    if (opMeta is null)
                    {
                        return (
                            null,
                            MaguireAuthHttpContextExtensions.Problem(
                                StatusCodes.Status404NotFound,
                                "Operation Not Found",
                                $"Operation '{opId}' is not exposed by spider '{spiderId.Value}' ({versionRecord.VersionId.Version})."));
                    }

                    if (!opMeta.IsOpenApi)
                    {
                        return (
                            null,
                            MaguireAuthHttpContextExtensions.Problem(
                                StatusCodes.Status403Forbidden,
                                "Operation Not Exposed",
                                $"Operation '{opId}' is internal (IsOpenApi=false) and cannot be invoked externally."));
                    }
                }
            }
        }

        return (new AdmittedExternalSpiderTarget(versionRecord, spiderMeta), null);
    }

    private static string[] ExtractOperationTargets(IReadOnlyList<SubmitTaskItemRequest>? requests)
    {
        if (requests is null || requests.Count == 0)
        {
            return Array.Empty<string>();
        }

        List<string> targets = [];
        foreach (SubmitTaskItemRequest req in requests)
        {
            TaskKind kind = Enum.TryParse<TaskKind>(req.Kind, ignoreCase: true, out TaskKind parsedKind)
                ? parsedKind
                : (!string.IsNullOrWhiteSpace(req.Uri) ? TaskKind.Handler : TaskKind.Operation);
            if (kind == TaskKind.Operation)
            {
                targets.Add(string.IsNullOrWhiteSpace(req.TargetName) ? "default" : req.TargetName.Trim());
            }
        }

        return targets.ToArray();
    }

    private static async ValueTask<LoadedSpiderMetadata?> TryResolveSpiderMetadataAsync(
        IPluginRegistryStore pluginStore,
        AuthoritativePluginRegistry registry,
        PluginVersionRecord? versionRecord,
        SpiderId spiderId,
        CancellationToken ct,
        SpiderVersionId? explicitVersion = null)
    {
        SpiderVersionId? targetVersion = versionRecord?.VersionId ?? explicitVersion;
        if (targetVersion is null)
        {
            return null;
        }

        if (!registry.Loader.IsLoaded(targetVersion))
        {
            PluginVersionRecord? record = versionRecord;
            if (record is null)
            {
                IReadOnlyList<PluginVersionRecord> all = await pluginStore.ListVersionsAsync(targetVersion.PackageId, includeDevSessions: false, ct).ConfigureAwait(false);
                record = all.FirstOrDefault(r => r.VersionId == targetVersion);
            }

            if (record is not null && Directory.Exists(record.ArtifactPath))
            {
                SpiderPackageInstaller installer = new(registryStore: pluginStore);
                InstalledSpiderPackage staged = installer.VerifyStagedDirectory(record.ArtifactPath);
                await registry.Loader.LoadPackageAsync(staged, ct).ConfigureAwait(false);
            }
        }

        IReadOnlyList<LoadedSpiderMetadata>? metas = registry.Loader.TryGetLoadedSpiderMetadata(targetVersion);
        return metas?.FirstOrDefault(m => string.Equals(m.SpiderId, spiderId.Value, StringComparison.Ordinal));
    }

    internal static string FormatSseEvent(string eventId, string eventType, string data)
    {
        string normalized = data.Replace("\r\n", "\n", StringComparison.Ordinal).Replace('\r', '\n');
        string[] lines = normalized.Split('\n');
        StringBuilder sb = new(normalized.Length + 64);
        sb.Append("id: ").Append(eventId).Append('\n');
        sb.Append("event: ").Append(eventType).Append('\n');
        foreach (string line in lines)
        {
            sb.Append("data: ").Append(line).Append('\n');
        }

        sb.Append('\n');
        return sb.ToString();
    }

    private static bool TryBuildTaskSubmissionItems(
        RunId runId,
        TenantId tenantId,
        SolutionId solutionId,
        SpiderId spiderId,
        SpiderVersionId spiderVersion,
        IReadOnlyList<SubmitTaskItemRequest> requests,
        LoadedSpiderMetadata? spiderMeta,
        out TaskSubmissionItem[] items,
        out string? validationError)
    {
        items = new TaskSubmissionItem[requests.Count];
        validationError = null;
        for (int i = 0; i < requests.Count; i++)
        {
            SubmitTaskItemRequest req = requests[i];
            string sourceId = string.IsNullOrWhiteSpace(req.SourceId) ? "default-source" : req.SourceId.Trim();
            string authScope = string.IsNullOrWhiteSpace(req.AuthorizationScope) ? $"tenant:{tenantId.Value}" : req.AuthorizationScope.Trim();
            byte[] inputBytes = req.Input.HasValue && req.Input.Value.ValueKind != JsonValueKind.Undefined
                ? JsonSerializer.SerializeToUtf8Bytes(req.Input.Value, JsonOptions)
                : [];

            DedupScopeKind scopeKind = Enum.TryParse<DedupScopeKind>(req.DedupScopeKind, ignoreCase: true, out DedupScopeKind parsedScope)
                ? parsedScope
                : DedupScopeKind.Run;

            TaskKind kind = Enum.TryParse<TaskKind>(req.Kind, ignoreCase: true, out TaskKind parsedKind)
                ? parsedKind
                : (!string.IsNullOrWhiteSpace(req.Uri) ? TaskKind.Handler : TaskKind.Operation);

            string targetName = string.IsNullOrWhiteSpace(req.TargetName) ? "default" : req.TargetName.Trim();
            int maxAttempts = Math.Max(1, req.MaxAttempts);
            if (kind == TaskKind.Operation && spiderMeta is not null)
            {
                LoadedOperationMetadata? opMeta = spiderMeta.Operations.FirstOrDefault(o =>
                    string.Equals(o.OperationId, targetName, StringComparison.Ordinal));
                if (opMeta is { IsRetryable: false })
                {
                    maxAttempts = 1;
                }
            }

            RequestSpec? declarative = null;
            if (!string.IsNullOrWhiteSpace(req.Uri))
            {
                if (!Uri.TryCreate(req.Uri.Trim(), UriKind.Absolute, out Uri? uri))
                {
                    validationError = $"Task at index {i} has an invalid absolute URI '{req.Uri}'.";
                    items = [];
                    return false;
                }

                if (kind == TaskKind.Handler)
                {
                    declarative = new RequestSpec(
                        string.IsNullOrWhiteSpace(req.Method) ? "GET" : req.Method.Trim().ToUpperInvariant(),
                        uri,
                        RequestTarget.ForSource(sourceId, uri.AbsoluteUri, req.SessionAffinityKey, authScope),
                        handlerId: targetName,
                        dedupPolicy: new DedupPolicy(scopeKind, req.DedupEnabled));
                }
            }

            TaskSpec spec = new(
                kind,
                spiderId,
                spiderVersion,
                targetName,
                req.SchemaId ?? "v1",
                inputBytes,
                largeInputRef: null,
                declarativeRequest: declarative,
                businessKey: req.BusinessKey,
                tenantId: tenantId,
                solutionId: solutionId,
                sourceId: sourceId,
                authorizationScope: authScope,
                sessionAffinityKey: req.SessionAffinityKey,
                priority: req.Priority,
                dedupPolicy: new DedupPolicy(scopeKind, req.DedupEnabled),
                retryPolicy: new RetryPolicy(maxAttempts, TimeSpan.FromMilliseconds(200), TimeSpan.FromSeconds(10)));

            items[i] = new TaskSubmissionItem(spec, DedupKeyFactory.CreateForTask(runId, spec));
        }

        return true;
    }

    internal static IResult? ValidateInstallSourcePath(
        string rawSourcePath,
        MaguireServerOptions serverOptions,
        out string validatedFullPath)
    {
        validatedFullPath = string.Empty;
        if (string.IsNullOrWhiteSpace(rawSourcePath) || rawSourcePath.IndexOf('\0') >= 0)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Source Path",
                "sourcePath must be a non-empty valid filesystem path.");
        }

        string fullSource;
        try
        {
            fullSource = Path.GetFullPath(rawSourcePath.Trim());
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status400BadRequest,
                "Invalid Source Path",
                "sourcePath is not a valid filesystem path.");
        }

        if (File.Exists(fullSource) || Directory.Exists(fullSource))
        {
            FileAttributes attrs = File.GetAttributes(fullSource);
            if ((attrs & FileAttributes.ReparsePoint) != 0)
            {
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status400BadRequest,
                    "Symlink Source Path Rejected",
                    "Installing spider packages from symlink or reparse-point source paths is forbidden.");
            }
        }

        fullSource = NormalizePathForComparison(fullSource);

        if (serverOptions.AllowedArtifactRoots.Count > 0)
        {
            StringComparison cmp = OperatingSystem.IsWindows()
                ? StringComparison.OrdinalIgnoreCase
                : StringComparison.Ordinal;

            string? matchedRoot = null;
            List<string> allowedRoots = new(serverOptions.AllowedArtifactRoots.Count + 1);
            foreach (string root in serverOptions.AllowedArtifactRoots)
            {
                if (!string.IsNullOrWhiteSpace(root))
                {
                    allowedRoots.Add(NormalizePathForComparison(root));
                }
            }

            if (!string.IsNullOrWhiteSpace(serverOptions.PackagesRoot))
            {
                allowedRoots.Add(NormalizePathForComparison(serverOptions.PackagesRoot));
            }

            foreach (string root in allowedRoots)
            {
                string prefix = root.EndsWith(Path.DirectorySeparatorChar) ? root : root + Path.DirectorySeparatorChar;
                if (string.Equals(fullSource, root, cmp) || fullSource.StartsWith(prefix, cmp))
                {
                    matchedRoot = root;
                    break;
                }
            }

            if (matchedRoot is null)
            {
                return MaguireAuthHttpContextExtensions.Problem(
                    StatusCodes.Status403Forbidden,
                    "Source Path Outside Allowed Artifact Roots",
                    "sourcePath is outside the host's configured AllowedArtifactRoots.");
            }

            // Ensure no intermediate directory segment between matchedRoot and fullSource is a symlink/reparse point.
            string? cursor = Directory.Exists(fullSource) ? fullSource : Path.GetDirectoryName(fullSource);
            while (!string.IsNullOrEmpty(cursor))
            {
                cursor = NormalizePathForComparison(cursor);
                if (Directory.Exists(cursor) && (File.GetAttributes(cursor) & FileAttributes.ReparsePoint) != 0)
                {
                    return MaguireAuthHttpContextExtensions.Problem(
                        StatusCodes.Status400BadRequest,
                        "Symlink Traversal Rejected",
                        "sourcePath traverses a symlink or reparse-point directory inside AllowedArtifactRoots.");
                }

                if (string.Equals(cursor, matchedRoot, cmp))
                {
                    break;
                }

                string? parent = Path.GetDirectoryName(cursor);
                if (string.IsNullOrEmpty(parent))
                {
                    break;
                }

                string normalizedParent = NormalizePathForComparison(parent);
                if (string.Equals(normalizedParent, cursor, cmp))
                {
                    break;
                }

                cursor = normalizedParent;
            }
        }

        validatedFullPath = fullSource;
        return null;
    }

    private static string NormalizePathForComparison(string path)
    {
        string full = Path.GetFullPath(path.Trim());
        string? root = Path.GetPathRoot(full);
        if (string.IsNullOrEmpty(root) || string.Equals(full, root, StringComparison.Ordinal))
        {
            return full;
        }

        string trimmed = full.TrimEnd(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        if (string.IsNullOrEmpty(trimmed) ||
            (trimmed.Length == 2 && trimmed[1] == ':' && root.Length == 3))
        {
            return root;
        }

        return trimmed;
    }

    private static IResult? ValidateRequiredCapabilities(
        PluginVersionRecord versionRecord,
        SpiderId spiderId,
        MaguireServerOptions serverOptions,
        HttpContext ctx)
    {
        if (string.IsNullOrWhiteSpace(versionRecord.ManifestJson))
        {
            return null;
        }

        SpiderPackageManifest manifest;
        try
        {
            manifest = SpiderPackageManifest.ParseAndValidate(Encoding.UTF8.GetBytes(versionRecord.ManifestJson));
        }
        catch (SpiderPackageValidationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Corrupt Package Manifest",
                $"Spider '{spiderId.Value}' ({versionRecord.VersionId.Version}) has a corrupt stored manifest: {ex.Message}");
        }

        bool executesLocally = serverOptions.Role is MaguireHostRole.All or MaguireHostRole.Worker;
        if (!executesLocally || manifest.RequiredCapabilities is not { Count: > 0 })
        {
            return null;
        }

        IHostCapabilityProvider? capProvider = ctx.RequestServices.GetService<IHostCapabilityProvider>();
        if (capProvider is null)
        {
            return null;
        }

        HashSet<string> hostCaps = capProvider.GetRuntimeCapabilities().ToHashSet(StringComparer.Ordinal);
        string? missing = manifest.RequiredCapabilities.FirstOrDefault(cap => !hostCaps.Contains(cap.Trim()));
        return missing is null
            ? null
            : MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status409Conflict,
                "Required Capability Unavailable",
                $"Spider '{spiderId.Value}' ({versionRecord.VersionId.Version}) requires capability '{missing}', which is not enabled on this Host.");
    }

    internal static SpiderVersionDto ToSpiderDto(
        PluginVersionRecord record,
        ILogger? logger = null,
        CollectibleAlcPluginLoader? alcLoader = null)
    {
        int manifestVersion = 1;
        IReadOnlyList<string>? requiredCapabilities = null;
        IReadOnlyList<SpiderJsBundleSummaryDto>? jsBundles = null;
        Dictionary<string, string>? spiderDisplayNames = null;

        try
        {
            SpiderPackageManifest? manifest = null;
            if (!string.IsNullOrWhiteSpace(record.ManifestJson))
            {
                manifest = SpiderPackageManifest.ParseAndValidate(Encoding.UTF8.GetBytes(record.ManifestJson));
            }
            else if (!string.IsNullOrWhiteSpace(record.ArtifactPath))
            {
                string manifestPath = Directory.Exists(record.ArtifactPath)
                    ? Path.Combine(record.ArtifactPath, "spider.json")
                    : record.ArtifactPath;
                if (File.Exists(manifestPath) && string.Equals(Path.GetFileName(manifestPath), "spider.json", StringComparison.OrdinalIgnoreCase))
                {
                    manifest = SpiderPackageManifest.ParseAndValidate(File.ReadAllBytes(manifestPath));
                }
            }

            if (manifest is not null)
            {
                manifestVersion = manifest.ManifestVersion;
                requiredCapabilities = manifest.RequiredCapabilities;
                if (manifest.Spiders is { Count: > 0 })
                {
                    foreach (SpiderManifestEntry s in manifest.Spiders)
                    {
                        if (!string.IsNullOrWhiteSpace(s.Id) && !string.IsNullOrWhiteSpace(s.DisplayName))
                        {
                            spiderDisplayNames ??= new Dictionary<string, string>(StringComparer.Ordinal);
                            spiderDisplayNames[s.Id.Trim()] = s.DisplayName.Trim();
                        }
                    }
                }

                if (manifest.JsBundles is { Count: > 0 })
                {
                    jsBundles = manifest.JsBundles
                        .Where(static b => b is not null)
                        .Select(static b => new SpiderJsBundleSummaryDto(
                            b.Id,
                            b.Root,
                            b.Entry,
                            b.Export,
                            b.Format,
                            b.EnvProfile,
                            b.TimeoutMs,
                            b.MemoryLimitMb,
                            b.Sha256))
                        .ToArray();
                }
            }
        }
        catch (Exception ex)
        {
            logger?.LogWarning(
                "Failed to parse stored manifest for package '{PackageId}' version '{Version}': {Error}",
                record.VersionId.PackageId,
                record.VersionId.Version,
                LogRedactor.SanitizeException(ex, 256));
            requiredCapabilities = ["manifest:corrupt"];
        }

        if (alcLoader is not null)
        {
            try
            {
                IReadOnlyList<LoadedSpiderMetadata>? loadedSpiders = alcLoader.TryGetLoadedSpiderMetadata(record.VersionId);
                if (loadedSpiders is { Count: > 0 })
                {
                    foreach (LoadedSpiderMetadata meta in loadedSpiders)
                    {
                        if (!string.IsNullOrWhiteSpace(meta.DisplayName) &&
                            (spiderDisplayNames is null || !spiderDisplayNames.ContainsKey(meta.SpiderId)))
                        {
                            spiderDisplayNames ??= new Dictionary<string, string>(StringComparer.Ordinal);
                            spiderDisplayNames[meta.SpiderId] = meta.DisplayName.Trim();
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                logger?.LogDebug(
                    "Unable to read loaded spider metadata for '{PackageId}@{Version}': {Error}",
                    record.VersionId.PackageId,
                    record.VersionId.Version,
                    LogRedactor.SanitizeException(ex, 256));
            }
        }

        return new SpiderVersionDto(
            record.VersionId.PackageId,
            record.VersionId.Version,
            record.VersionId.ContentHash,
            record.SdkVersion,
            record.SpiderIds.Select(static s => s.Value).ToArray(),
            record.State.ToString(),
            record.IsDefaultActive,
            record.Revision,
            record.UpdatedAtUtc,
            manifestVersion,
            requiredCapabilities,
            jsBundles,
            spiderDisplayNames);
    }

    internal static RunRecordDto ToRunDto(RunRecord run) =>
        new(
            run.RunId.ToString(),
            run.TenantId.Value,
            run.SolutionId.Value,
            run.SpiderId.Value,
            run.SpiderVersion.PackageId,
            run.SpiderVersion.Version,
            run.SpiderVersion.ContentHash,
            run.State.ToString(),
            run.PauseMode?.ToString(),
            run.Generation.Value,
            run.CommandRevision.Value,
            run.IsInputSealed,
            run.DiscoveredCount,
            run.DuplicateCount,
            run.CreatedAtUtc,
            run.UpdatedAtUtc,
            run.StartedAtUtc,
            run.TerminalAtUtc,
            run.SourceKind,
            run.PlanId,
            ToRoutingPolicyDto(RunRoutingPolicy.TryParse(run.RoutingPolicyJson)));

    private static RunRoutingPolicyDto ToRoutingPolicyDto(RunRoutingPolicy? policy)
    {
        RunRoutingPolicy effective = policy ?? RunRoutingPolicy.Default;
        return new RunRoutingPolicyDto(
            effective.Strategy,
            effective.TargetZones,
            effective.TargetWorkerIds);
    }

    private static PluginActivationMode ParseActivationMode(string? raw) =>
        Enum.TryParse<PluginActivationMode>(raw, ignoreCase: true, out PluginActivationMode mode)
            ? mode
            : PluginActivationMode.GracefulDrain;

    private static string? ExtractIdempotencyKey(HttpContext ctx, string? bodyKey)
    {
        string? headerKey = ctx.Request.Headers["Idempotency-Key"].FirstOrDefault();
        if (!string.IsNullOrWhiteSpace(headerKey))
        {
            return headerKey.Trim();
        }

        return string.IsNullOrWhiteSpace(bodyKey) ? null : bodyKey.Trim();
    }

    private static string ComputeSha256Hex(string canonical) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));

    private static string ComputeCanonicalSha256Hex(params string[] fields) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(fields, JsonOptions)));
}
