using System.Globalization;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Maguire.Frontier;
using Maguire.Hosting.Plugins.Development;
using Maguire.Hosting.Plugins.Packaging;
using Maguire.Hosting.Server;
using Maguire.Runtime.Execution;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;

namespace Maguire.Hosting.Api;

/// <summary>
/// Request payload for <c>POST /v1/dev/sessions</c>.
/// </summary>
public sealed record CreateDevSessionHttpRequest(
    string? SessionId = null,
    string? PackageId = null,
    int? TtlSeconds = null,
    int? MaxConcurrency = null);

/// <summary>
/// Request payload for <c>POST /v1/dev/sessions/{id}/packages</c> and <c>/deploy</c>.
/// </summary>
public sealed record DeployDevPackageHttpRequest(
    string? SourcePath = null,
    string? PackagePath = null);

/// <summary>
/// Request payload for <c>POST /v1/dev/sessions/{id}/invoke</c>.
/// </summary>
public sealed record InvokeDevSessionHttpRequest(
    string SpiderId,
    string OperationId,
    JsonElement? Input = null,
    string? SourceId = null,
    string? AuthorizationScope = null);

/// <summary>
/// D07 isolated remote development session endpoints (<c>/v1/dev/sessions/*</c>) allowing rapid dev-loop
/// packaging, collectible ALC reload, and isolated single-operation invocation without mutating production routing.
/// </summary>
internal static class MaguireDevSessionEndpoints
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public static void MapDevSessionEndpoints(RouteGroupBuilder v1)
    {
        v1.MapPost("/dev/sessions", CreateDevSessionAsync);
        v1.MapGet("/dev/sessions", ListDevSessionsAsync);
        v1.MapGet("/dev/sessions/{id}", GetDevSessionAsync);
        v1.MapPost("/dev/sessions/{id}/packages", DeployDevPackageAsync);
        v1.MapPost("/dev/sessions/{id}/deploy", DeployDevPackageAsync);
        v1.MapPost("/dev/sessions/{id}/invoke", InvokeDevSessionAsync);
        v1.MapDelete("/dev/sessions/{id}", DeleteDevSessionAsync);
    }

    private static async Task<IResult> CreateDevSessionAsync(
        HttpContext ctx,
        CreateDevSessionHttpRequest? request,
        DevelopmentSessionManager manager,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write") && !caller.HasScope("dev:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Caller lacks spiders:write or dev:write permission.");
        }

        try
        {
            await manager.CleanupExpiredAsync(ct).ConfigureAwait(false);
        }
        catch
        {
        }

        string sessionId = string.IsNullOrWhiteSpace(request?.SessionId)
            ? $"dev-{Guid.NewGuid():N}"[..16]
            : request.SessionId.Trim();
        string packageId = string.IsNullOrWhiteSpace(request?.PackageId)
            ? "dev.spider"
            : request.PackageId.Trim();
        TimeSpan ttl = TimeSpan.FromSeconds(Math.Clamp(request?.TtlSeconds ?? 7200, 60, 86_400));
        int maxConcurrency = Math.Clamp(request?.MaxConcurrency ?? 4, 1, 32);

        try
        {
            DevelopmentSession session = manager.CreateSession(new DevelopmentSessionOptions
            {
                SessionId = sessionId,
                PackageId = packageId,
                Ttl = ttl,
                MaxConcurrency = maxConcurrency,
                OwnerTenantId = caller.TenantId,
            });

            ctx.Response.Headers.Location = $"/v1/dev/sessions/{session.SessionId}";
            return Results.Created($"/v1/dev/sessions/{session.SessionId}", ToSessionDto(session));
        }
        catch (DevSessionQuotaExceededException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status429TooManyRequests, "Dev Session Quota Exceeded", ex.Message);
        }
        catch (InvalidOperationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Dev Session Conflict", ex.Message);
        }
    }

    private static async Task<IResult> ListDevSessionsAsync(
        HttpContext ctx,
        DevelopmentSessionManager manager,
        CancellationToken ct)
    {
        try
        {
            await manager.CleanupExpiredAsync(ct).ConfigureAwait(false);
        }
        catch
        {
        }

        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        IReadOnlyList<DevelopmentSession> sessions = manager.ListSessions();
        object[] visible = sessions
            .Where(s => CanAccessSession(caller, s))
            .Select(ToSessionDto)
            .ToArray();

        return Results.Ok(new { items = visible });
    }

    private static IResult GetDevSessionAsync(
        HttpContext ctx,
        string id,
        DevelopmentSessionManager manager)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        DevelopmentSession? session = manager.GetSession(id.Trim());
        if (session is null || session.ExpiresAtUtc <= DateTimeOffset.UtcNow)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Dev Session Not Found", $"Development session '{id}' was not found.");
        }

        if (!CanAccessSession(caller, session))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Access to another tenant's development session is forbidden.");
        }

        return Results.Ok(ToSessionDto(session));
    }

    private static async Task<IResult> DeployDevPackageAsync(
        HttpContext ctx,
        string id,
        DevelopmentSessionManager manager,
        MaguireServerOptions serverOptions,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write") && !caller.HasScope("dev:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Caller lacks spiders:write or dev:write permission.");
        }

        DevelopmentSession? session = manager.GetSession(id.Trim());
        if (session is null || session.ExpiresAtUtc <= DateTimeOffset.UtcNow)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Dev Session Not Found", $"Development session '{id}' was not found.");
        }

        if (!CanAccessSession(caller, session))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot deploy into another tenant's development session.");
        }

        string devPackagesRoot = Path.Combine(Path.GetFullPath(serverOptions.PackagesRoot), ".dev-sessions");
        Directory.CreateDirectory(devPackagesRoot);

        string contentType = ctx.Request.ContentType ?? string.Empty;
        try
        {
            InstalledSpiderPackage installed;
            if (contentType.Contains("application/json", StringComparison.OrdinalIgnoreCase))
            {
                DeployDevPackageHttpRequest? dto = await JsonSerializer
                    .DeserializeAsync<DeployDevPackageHttpRequest>(ctx.Request.Body, JsonOptions, ct)
                    .ConfigureAwait(false);
                string? rawPath = !string.IsNullOrWhiteSpace(dto?.SourcePath) ? dto.SourcePath : dto?.PackagePath;
                if (string.IsNullOrWhiteSpace(rawPath))
                {
                    return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Request", "sourcePath or packagePath is required.");
                }

                IResult? pathError = MaguireOpenControlExtensions.ValidateInstallSourcePath(rawPath, serverOptions, out string fullSourcePath);
                if (pathError is not null)
                {
                    return pathError;
                }

                installed = Directory.Exists(fullSourcePath)
                    ? await manager.DeployBuildOutputAsync(session, fullSourcePath, devPackagesRoot, ct).ConfigureAwait(false)
                    : await manager.DeployArchiveAsync(session, fullSourcePath, devPackagesRoot, ct).ConfigureAwait(false);
            }
            else
            {
                long maxUploadBytes = Math.Max(1024L, serverOptions.MaxPackageUploadBytes);
                string tempArchive = Path.Combine(devPackagesRoot, $".upload-{Guid.NewGuid():N}.spider");
                try
                {
                    await using (FileStream dest = new(tempArchive, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, useAsync: true))
                    {
                        byte[] buf = new byte[64 * 1024];
                        long total = 0;
                        while (true)
                        {
                            int read = await ctx.Request.Body.ReadAsync(buf, ct).ConfigureAwait(false);
                            if (read == 0)
                            {
                                break;
                            }

                            total += read;
                            if (total > maxUploadBytes)
                            {
                                return MaguireAuthHttpContextExtensions.Problem(
                                    StatusCodes.Status413PayloadTooLarge,
                                    "Package Too Large",
                                    $"Uploaded dev package exceeds maximum size of {maxUploadBytes} bytes.");
                            }

                            await dest.WriteAsync(buf.AsMemory(0, read), ct).ConfigureAwait(false);
                        }
                    }

                    installed = await manager.DeployArchiveAsync(session, tempArchive, devPackagesRoot, ct).ConfigureAwait(false);
                }
                finally
                {
                    try
                    {
                        if (File.Exists(tempArchive))
                        {
                            File.Delete(tempArchive);
                        }
                    }
                    catch
                    {
                    }
                }
            }

            return Results.Ok(new
            {
                succeeded = true,
                sessionId = session.SessionId,
                sequence = session.CurrentSequence,
                versionId = installed.VersionId.ToString(),
                packageId = installed.VersionId.PackageId,
                version = installed.VersionId.Version,
                contentHash = installed.VersionId.ContentHash,
                spiderIds = installed.Manifest.Spiders.Select(static s => s.Id).ToArray(),
            });
        }
        catch (SpiderPackageValidationException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status422UnprocessableEntity, "Invalid Dev Package", ex.Message);
        }
        catch (ObjectDisposedException ex)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "Dev Session Closed", ex.Message);
        }
    }

    private static async Task<IResult> InvokeDevSessionAsync(
        HttpContext ctx,
        string id,
        InvokeDevSessionHttpRequest request,
        DevelopmentSessionManager manager,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write") && !caller.HasScope("dev:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Caller lacks spiders:write or dev:write permission.");
        }

        DevelopmentSession? session = manager.GetSession(id.Trim());
        if (session is null || session.IsClosed || session.ExpiresAtUtc <= DateTimeOffset.UtcNow)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Dev Session Not Found", $"Development session '{id}' was not found.");
        }

        if (!CanAccessSession(caller, session))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot invoke another tenant's development session.");
        }

        SpiderVersionId? activeVersion = session.CurrentVersion;
        if (activeVersion is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status409Conflict, "No Dev Version Deployed", $"Development session '{session.SessionId}' has no deployed package yet.");
        }

        if (string.IsNullOrWhiteSpace(request.SpiderId) || string.IsNullOrWhiteSpace(request.OperationId))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status400BadRequest, "Invalid Request", "spiderId and operationId are required.");
        }

        ExecutionEngine? executionEngine = ctx.RequestServices.GetService<ExecutionEngine>();
        if (executionEngine is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status503ServiceUnavailable,
                "Execution Engine Unavailable",
                "In-process dev invocation requires an ExecutionEngine on this host role.");
        }

        if (!await session.InvocationConcurrencyGate.WaitAsync(0, ct).ConfigureAwait(false))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status429TooManyRequests,
                "Dev Session Concurrency Limit Exceeded",
                $"Development session '{session.SessionId}' has reached its maxConcurrency ({session.MaxConcurrency}).");
        }

        try
        {
            if (session.IsClosed)
            {
                return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Dev Session Not Found", $"Development session '{id}' was closed.");
            }

            SpiderId spiderId = new(request.SpiderId.Trim());
            string opId = request.OperationId.Trim();
            string sourceId = string.IsNullOrWhiteSpace(request.SourceId) ? "dev-source" : request.SourceId.Trim();
            string authScope = string.IsNullOrWhiteSpace(request.AuthorizationScope) ? session.AuthorizationScope : request.AuthorizationScope.Trim();
            byte[] inputBytes = request.Input is { ValueKind: not JsonValueKind.Undefined and not JsonValueKind.Null } jsonInput
                ? JsonSerializer.SerializeToUtf8Bytes(jsonInput, JsonOptions)
                : "{}"u8.ToArray();

            // Execute strictly in-process without enqueueing into the production frontier partition 0,
            // guaranteeing background production workers on Role=All can never claim or pollute production tables.
            (RunId devRunId, GlobalTaskId devTaskId) = session.NextLocalInvocationIds();
            string businessKey = $"dev:{session.SessionId}:{Guid.NewGuid():N}";
            TaskSpec spec = new(
                TaskKind.Operation,
                spiderId,
                activeVersion,
                opId,
                "dev.input",
                inputBytes,
                null,
                null,
                businessKey,
                session.TenantId,
                session.SolutionId,
                sourceId,
                authScope);
            LeasedTask leased = new(
                devTaskId,
                new AttemptEpoch(1),
                spec,
                DateTimeOffset.UtcNow.AddMinutes(1),
                devRunId,
                RunGeneration.Initial);

            AttemptOutcome outcome = await executionEngine.ExecuteAttemptAsync(devRunId, leased, ct).ConfigureAwait(false);

            JsonElement? parsedOutput = null;
            if (outcome.Effects.Results.Count > 0)
            {
                using JsonDocument doc = JsonDocument.Parse(outcome.Effects.Results[^1].PayloadUtf8Json);
                parsedOutput = doc.RootElement.Clone();
            }

            return Results.Ok(new
            {
                sessionId = session.SessionId,
                versionId = activeVersion.ToString(),
                runId = devRunId.ToString(),
                taskId = leased.TaskId.ToString(),
                outcome = outcome.Kind.ToString(),
                resultsCount = outcome.Effects.Results.Count,
                derivedChildTasksCount = outcome.Effects.ChildTasks.Count,
                output = parsedOutput,
                errorCategory = outcome.ErrorCategory,
                errorMessage = outcome.ErrorMessage,
            });
        }
        finally
        {
            session.InvocationConcurrencyGate.Release();
        }
    }

    private static async Task<IResult> DeleteDevSessionAsync(
        HttpContext ctx,
        string id,
        DevelopmentSessionManager manager,
        CancellationToken ct)
    {
        CallerPrincipal caller = ctx.GetCallerPrincipal()!;
        if (!caller.HasScope("spiders:write") && !caller.HasScope("dev:write"))
        {
            return MaguireAuthHttpContextExtensions.Problem(
                StatusCodes.Status403Forbidden,
                "Forbidden",
                "Caller lacks spiders:write or dev:write permission.");
        }

        DevelopmentSession? session = manager.GetSession(id.Trim());
        if (session is null)
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status404NotFound, "Dev Session Not Found", $"Development session '{id}' was not found.");
        }

        if (!CanAccessSession(caller, session))
        {
            return MaguireAuthHttpContextExtensions.Problem(StatusCodes.Status403Forbidden, "Forbidden", "Cannot close another tenant's development session.");
        }

        await manager.CloseSessionAsync(session.SessionId, ct).ConfigureAwait(false);
        return Results.NoContent();
    }

    private static bool CanAccessSession(CallerPrincipal caller, DevelopmentSession session) =>
        caller.IsOperatorAdmin ||
        (session.OwnerTenantId.HasValue && caller.CanAccessTenant(session.OwnerTenantId.Value));

    private static object ToSessionDto(DevelopmentSession session) => new
    {
        sessionId = session.SessionId,
        packageId = session.PackageId,
        isolatedTenantId = session.TenantId.Value,
        ownerTenantId = session.OwnerTenantId?.Value,
        maxConcurrency = session.MaxConcurrency,
        currentSequence = session.CurrentSequence,
        currentVersion = session.CurrentVersion?.ToString(),
        deployedCount = session.DeployedHistory.Count,
        createdAtUtc = session.CreatedAtUtc,
        expiresAtUtc = session.ExpiresAtUtc,
    };
}
