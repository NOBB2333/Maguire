using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

namespace Maguire.Hosting.Api;

/// <summary>
/// Authenticated API principal resolved from Bearer token or <c>X-Maguire-Api-Key</c> (<c>R12</c>, <c>D09</c>).
/// </summary>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="IsOperatorAdmin">Whether this principal holds cluster operator/admin privileges.</param>
/// <param name="Scopes">Granted authorization scopes.</param>
/// <param name="BoundWorkerId">Optional worker identifier binding restricting gRPC worker RPCs to a single worker identity.</param>
public sealed record CallerPrincipal(
    TenantId TenantId,
    bool IsOperatorAdmin,
    IReadOnlySet<string> Scopes,
    string? BoundWorkerId = null)
{
    /// <summary>
    /// Determines whether this principal can access a resource owned by <paramref name="resourceTenantId"/>.
    /// </summary>
    public bool CanAccessTenant(TenantId resourceTenantId) =>
        IsOperatorAdmin || string.Equals(TenantId.Value, resourceTenantId.Value, StringComparison.Ordinal);

    /// <summary>
    /// Determines whether this principal holds the specified scope or operator admin role.
    /// </summary>
    public bool HasScope(string scope) =>
        IsOperatorAdmin || Scopes.Contains(scope);

    /// <summary>
    /// Determines whether this principal is authorized to execute cluster worker RPCs as <paramref name="workerId"/>.
    /// </summary>
    public bool CanActAsWorker(string workerId)
    {
        if (string.IsNullOrWhiteSpace(workerId))
        {
            return false;
        }

        if (IsOperatorAdmin)
        {
            return true;
        }

        return !string.IsNullOrWhiteSpace(BoundWorkerId) &&
               string.Equals(BoundWorkerId, workerId.Trim(), StringComparison.Ordinal);
    }
}

/// <summary>
/// Configuration entry mapping a single API key/Bearer token to a tenant principal.
/// </summary>
public sealed class ApiKeyPrincipalConfig
{
    /// <summary>
    /// Gets or sets the owning tenant identifier for this token.
    /// </summary>
    public required string TenantId { get; init; }

    /// <summary>
    /// Gets or sets whether this token holds cluster operator/admin privileges.
    /// </summary>
    public bool IsOperatorAdmin { get; init; }

    /// <summary>
    /// Gets or sets granted scope names for this token.
    /// </summary>
    public string[] Scopes { get; init; } = [];

    /// <summary>
    /// Gets or sets an optional bound worker identifier restricting cluster worker RPCs to this specific worker.
    /// </summary>
    public string? BoundWorkerId { get; init; }
}

/// <summary>
/// Authentication and tenant isolation options for the <c>/v1</c> Open Control API (<c>R12</c>).
/// Contains zero hardcoded credentials; keys are supplied via configuration or environment variables.
/// </summary>
public sealed class MaguireApiSecurityOptions
{
    /// <summary>
    /// Gets configured API keys mapped by secret token value.
    /// </summary>
    public Dictionary<string, ApiKeyPrincipalConfig> ApiKeys { get; } = new(StringComparer.Ordinal);

    /// <summary>
    /// Registers an API key principal configuration.
    /// </summary>
    public MaguireApiSecurityOptions AddApiKey(
        string token,
        string tenantId,
        bool isOperatorAdmin = false,
        params string[] scopes)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(token);
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ApiKeys[token.Trim()] = new ApiKeyPrincipalConfig
        {
            TenantId = tenantId.Trim(),
            IsOperatorAdmin = isOperatorAdmin,
            Scopes = scopes ?? [],
        };
        return this;
    }

    /// <summary>
    /// Parses compact <c>MAGUIRE_API_KEYS</c> entries of the form <c>token=tenant[:admin][:scope1,scope2];...</c>.
    /// </summary>
    public void LoadFromEncodedString(string? encoded)
    {
        if (string.IsNullOrWhiteSpace(encoded))
        {
            return;
        }

        string[] entries = encoded.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        foreach (string entry in entries)
        {
            int eq = entry.IndexOf('=', StringComparison.Ordinal);
            if (eq <= 0 || eq == entry.Length - 1)
            {
                continue;
            }

            string token = entry[..eq].Trim();
            string rhs = entry[(eq + 1)..].Trim();
            string[] parts = rhs.Split(':', 3, StringSplitOptions.None);
            string tenantId = parts[0].Trim();
            if (string.IsNullOrWhiteSpace(tenantId))
            {
                continue;
            }

            bool isAdmin = parts.Length >= 2 &&
                           (string.Equals(parts[1].Trim(), "admin", StringComparison.OrdinalIgnoreCase) ||
                            string.Equals(parts[1].Trim(), "true", StringComparison.OrdinalIgnoreCase));
            string[] scopes = parts.Length >= 3
                ? parts[2].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                : [];

            AddApiKey(token, tenantId, isAdmin, scopes);
        }
    }

    internal bool TryAuthenticate(string? presentedToken, out CallerPrincipal? principal)
    {
        principal = null;
        if (string.IsNullOrWhiteSpace(presentedToken))
        {
            return false;
        }

        byte[] presentedBytes = Encoding.UTF8.GetBytes(presentedToken.Trim());
        ApiKeyPrincipalConfig? matched = null;

        foreach ((string configuredToken, ApiKeyPrincipalConfig config) in ApiKeys)
        {
            byte[] configuredBytes = Encoding.UTF8.GetBytes(configuredToken);
            if (presentedBytes.Length == configuredBytes.Length &&
                CryptographicOperations.FixedTimeEquals(presentedBytes, configuredBytes))
            {
                matched = config;
            }
        }

        if (matched is null)
        {
            return false;
        }

        HashSet<string> scopeSet = new(matched.Scopes, StringComparer.OrdinalIgnoreCase);
        string? boundWorkerId = string.IsNullOrWhiteSpace(matched.BoundWorkerId) ? null : matched.BoundWorkerId.Trim();
        if (boundWorkerId is null)
        {
            foreach (string scope in matched.Scopes)
            {
                if (scope.StartsWith("worker:", StringComparison.OrdinalIgnoreCase) && scope.Length > 7)
                {
                    boundWorkerId = scope[7..].Trim();
                    break;
                }
            }
        }

        principal = new CallerPrincipal(new TenantId(matched.TenantId), matched.IsOperatorAdmin, scopeSet, boundWorkerId);
        return true;
    }
}

internal static class MaguireAuthHttpContextExtensions
{
    private const string PrincipalItemKey = "Maguire.CallerPrincipal";

    public static void SetCallerPrincipal(this HttpContext context, CallerPrincipal principal) =>
        context.Items[PrincipalItemKey] = principal;

    public static CallerPrincipal? GetCallerPrincipal(this HttpContext context) =>
        context.Items.TryGetValue(PrincipalItemKey, out object? val) ? val as CallerPrincipal : null;

    public static string? ExtractCredentialToken(HttpRequest request)
    {
        string? authHeader = request.Headers.Authorization.FirstOrDefault();
        if (!string.IsNullOrWhiteSpace(authHeader) &&
            authHeader.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
        {
            return authHeader[7..].Trim();
        }

        string? apiKey = request.Headers["X-Maguire-Api-Key"].FirstOrDefault();
        if (!string.IsNullOrWhiteSpace(apiKey))
        {
            return apiKey.Trim();
        }

        return null;
    }

    public static IResult Problem(
        int statusCode,
        string title,
        string detail,
        string? type = null,
        string? instance = null) =>
        Results.Problem(new ProblemDetails
        {
            Status = statusCode,
            Title = title,
            Detail = detail,
            Type = type ?? $"https://maguire.dev/problems/{statusCode}",
            Instance = instance,
        });
}
