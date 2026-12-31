using System.Text.Json;
using System.Text.Json.Serialization;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Canonical distributed Run worker-routing strategy identifiers.
/// </summary>
public static class RunRoutingStrategy
{
    /// <summary>
    /// Default cluster-wide balanced execution across all healthy active workers.
    /// </summary>
    public const string AutoBalanced = "AutoBalanced";

    /// <summary>
    /// Restricts execution to active workers residing in one of the configured zones.
    /// </summary>
    public const string Zone = "Zone";

    /// <summary>
    /// Restricts execution to an explicit allow-list of worker identifiers.
    /// </summary>
    public const string PinnedWorkers = "PinnedWorkers";
}

/// <summary>
/// Run-level distributed worker routing policy determining which workers may execute tasks for a Run.
/// </summary>
/// <param name="Strategy">Strategy identifier (<see cref="RunRoutingStrategy.AutoBalanced"/>, <see cref="RunRoutingStrategy.Zone"/>, or <see cref="RunRoutingStrategy.PinnedWorkers"/>).</param>
/// <param name="TargetZones">Optional target zone names when <see cref="Strategy"/> is <see cref="RunRoutingStrategy.Zone"/>.</param>
/// <param name="TargetWorkerIds">Optional target worker IDs when <see cref="Strategy"/> is <see cref="RunRoutingStrategy.PinnedWorkers"/>.</param>
public sealed record RunRoutingPolicy(
    string Strategy = RunRoutingStrategy.AutoBalanced,
    IReadOnlyList<string>? TargetZones = null,
    IReadOnlyList<string>? TargetWorkerIds = null)
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>
    /// Gets the default cluster-wide auto-balanced routing policy.
    /// </summary>
    public static RunRoutingPolicy Default { get; } = new(RunRoutingStrategy.AutoBalanced);

    /// <summary>
    /// Gets a value indicating whether this policy permits all healthy workers.
    /// </summary>
    [JsonIgnore]
    public bool IsAutoBalanced =>
        string.IsNullOrWhiteSpace(Strategy) ||
        string.Equals(Strategy.Trim(), RunRoutingStrategy.AutoBalanced, StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// Validates and normalizes a routing policy.
    /// </summary>
    public static RunRoutingPolicy Normalize(RunRoutingPolicy? policy)
    {
        if (!TryValidate(policy, out RunRoutingPolicy normalized, out string? error))
        {
            throw new ArgumentException(error, nameof(policy));
        }

        return normalized;
    }

    /// <summary>
    /// Non-throwing validation and canonical normalization helper for API endpoints and stores.
    /// </summary>
    public static bool TryValidate(
        RunRoutingPolicy? policy,
        out RunRoutingPolicy normalized,
        out string? error)
    {
        if (policy is null || string.IsNullOrWhiteSpace(policy.Strategy))
        {
            normalized = Default;
            error = null;
            return true;
        }

        string trimmedStrategy = policy.Strategy.Trim();
        if (string.Equals(trimmedStrategy, RunRoutingStrategy.AutoBalanced, StringComparison.OrdinalIgnoreCase))
        {
            normalized = Default;
            error = null;
            return true;
        }

        if (string.Equals(trimmedStrategy, RunRoutingStrategy.Zone, StringComparison.OrdinalIgnoreCase))
        {
            string[] zones = NormalizeValues(policy.TargetZones, StringComparer.OrdinalIgnoreCase);
            if (zones.Length == 0)
            {
                normalized = Default;
                error = "Zone routing strategy requires at least one non-empty target zone.";
                return false;
            }

            normalized = new RunRoutingPolicy(RunRoutingStrategy.Zone, TargetZones: zones, TargetWorkerIds: null);
            error = null;
            return true;
        }

        if (string.Equals(trimmedStrategy, RunRoutingStrategy.PinnedWorkers, StringComparison.OrdinalIgnoreCase))
        {
            string[] workers = NormalizeValues(policy.TargetWorkerIds, StringComparer.Ordinal);
            if (workers.Length == 0)
            {
                normalized = Default;
                error = "PinnedWorkers routing strategy requires at least one non-empty target worker ID.";
                return false;
            }

            normalized = new RunRoutingPolicy(RunRoutingStrategy.PinnedWorkers, TargetZones: null, TargetWorkerIds: workers);
            error = null;
            return true;
        }

        normalized = Default;
        error = $"Unsupported routing strategy '{trimmedStrategy}'. Expected AutoBalanced, Zone, or PinnedWorkers.";
        return false;
    }

    /// <summary>
    /// Evaluates whether the specified worker identity and optional zone satisfy this policy.
    /// </summary>
    public bool IsWorkerEligible(string workerId, string? workerZone)
    {
        string rawStrategy = string.IsNullOrWhiteSpace(Strategy) ? RunRoutingStrategy.AutoBalanced : Strategy.Trim();

        if (string.Equals(rawStrategy, RunRoutingStrategy.AutoBalanced, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (string.Equals(rawStrategy, RunRoutingStrategy.Zone, StringComparison.OrdinalIgnoreCase))
        {
            if (string.IsNullOrWhiteSpace(workerZone) || TargetZones is null || TargetZones.Count == 0)
            {
                return false;
            }

            string normalizedZone = workerZone.Trim();
            foreach (string target in TargetZones)
            {
                if (!string.IsNullOrWhiteSpace(target) &&
                    string.Equals(target.Trim(), normalizedZone, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }

            return false;
        }

        if (string.Equals(rawStrategy, RunRoutingStrategy.PinnedWorkers, StringComparison.OrdinalIgnoreCase))
        {
            if (string.IsNullOrWhiteSpace(workerId) || TargetWorkerIds is null || TargetWorkerIds.Count == 0)
            {
                return false;
            }

            string normalizedWorkerId = workerId.Trim();
            foreach (string target in TargetWorkerIds)
            {
                if (!string.IsNullOrWhiteSpace(target) &&
                    string.Equals(target.Trim(), normalizedWorkerId, StringComparison.Ordinal))
                {
                    return true;
                }
            }

            return false;
        }

        return false;
    }

    /// <summary>
    /// Fast eligibility check directly against a persisted JSON policy column.
    /// </summary>
    public static bool IsWorkerEligible(string? routingPolicyJson, string workerId, string? workerZone)
    {
        if (string.IsNullOrWhiteSpace(routingPolicyJson))
        {
            return true;
        }

        RunRoutingPolicy? parsed = TryParse(routingPolicyJson);
        return parsed is null || parsed.IsWorkerEligible(workerId, workerZone);
    }

    /// <summary>
    /// Serializes this policy to canonical JSON.
    /// </summary>
    public string Serialize() => JsonSerializer.Serialize(Normalize(this), JsonOptions);

    /// <summary>
    /// Serializes this policy to canonical JSON, or returns <see langword="null"/> when auto-balanced.
    /// </summary>
    public string? SerializeOrNull()
    {
        RunRoutingPolicy normalized = Normalize(this);
        return normalized.IsAutoBalanced ? null : JsonSerializer.Serialize(normalized, JsonOptions);
    }

    /// <summary>
    /// Safely parses a persisted JSON policy string into a normalized <see cref="RunRoutingPolicy"/>.
    /// </summary>
    public static RunRoutingPolicy? TryParse(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        try
        {
            RunRoutingPolicy? raw = JsonSerializer.Deserialize<RunRoutingPolicy>(json, JsonOptions);
            if (raw is null)
            {
                return null;
            }

            return TryValidate(raw, out RunRoutingPolicy normalized, out _)
                ? normalized
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string[] NormalizeValues(IReadOnlyList<string>? values, StringComparer comparer)
    {
        if (values is null || values.Count == 0)
        {
            return [];
        }

        HashSet<string> set = new(comparer);
        foreach (string? value in values)
        {
            if (!string.IsNullOrWhiteSpace(value))
            {
                set.Add(value.Trim());
            }
        }

        if (set.Count == 0)
        {
            return [];
        }

        string[] result = set.ToArray();
        Array.Sort(result, comparer);
        return result;
    }
}
