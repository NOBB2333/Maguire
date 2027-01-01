using System.Text.Json;
using System.Text.Json.Nodes;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Runtime.Observability;

namespace Maguire.Hosting.Api;

/// <summary>
/// Clones durable root <see cref="TaskSpec"/> definitions for <c>POST /v1/runs/{id}/rerun</c>
/// with optional fail-closed secret scrubbing while preserving vault reference pointers.
/// </summary>
internal static class RunRerunSanitizer
{
    private static readonly HashSet<string> SafeVaultRefKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "secretRef",
        "secret_ref",
        "secret-ref",
        "tokenRef",
        "token_ref",
        "token-ref",
        "apiKeyRef",
        "api_key_ref",
        "api-key-ref",
        "credentialRef",
        "credential_ref",
        "credential-ref",
        "passwordRef",
        "password_ref",
        "password-ref",
    };

    /// <summary>
    /// Determines whether a field, query parameter, or form key should be stripped during secret-scrubbed rerun.
    /// Vault reference pointers (such as <c>secretRef</c>) are intentionally preserved.
    /// </summary>
    public static bool IsSensitiveRerunKey(string? key)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return false;
        }

        string trimmed = key.Trim();
        if (SafeVaultRefKeys.Contains(trimmed))
        {
            return false;
        }

        return LogRedactor.IsSensitiveKey(trimmed);
    }

    /// <summary>
    /// Clones a root <see cref="TaskSpec"/> for execution inside a new Run, optionally scrubbing sensitive values.
    /// </summary>
    public static bool TryCloneTaskSpec(
        TaskSpec source,
        SpiderVersionId targetVersion,
        bool scrubSecrets,
        out TaskSpec? cloned,
        out int scrubbedFieldCount,
        out string? error)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(targetVersion);

        cloned = null;
        scrubbedFieldCount = 0;
        error = null;

        ReadOnlyMemory<byte> inputBytes = source.InputUtf8Json;
        StoredObjectRef? largeInputRef = source.LargeInputRef;
        RequestSpec? declarativeRequest = source.DeclarativeRequest;

        if (scrubSecrets)
        {
            if (largeInputRef is not null)
            {
                error = "Cannot secret-scrub an opaque largeInputRef task payload; rerun with scrubSecrets=false or submit sanitized tasks.";
                return false;
            }

            if (!TryScrubJsonUtf8(inputBytes, out inputBytes, out int inputRemoved, out error))
            {
                return false;
            }

            scrubbedFieldCount += inputRemoved;

            if (declarativeRequest is not null)
            {
                if (!TryScrubRequestSpec(declarativeRequest, out declarativeRequest, out int reqRemoved, out error))
                {
                    return false;
                }

                scrubbedFieldCount += reqRemoved;
            }
        }

        // Narrow cross-run/spider dedup policies to Run scope so rerunning intentionally re-executes tasks.
        DedupPolicy effectiveDedup = source.DedupPolicy.Enabled && source.DedupPolicy.ScopeKind != DedupScopeKind.Run
            ? new DedupPolicy(DedupScopeKind.Run, Enabled: true)
            : source.DedupPolicy;

        cloned = new TaskSpec(
            source.Kind,
            source.SpiderId,
            targetVersion,
            source.TargetName,
            source.SchemaId,
            inputBytes,
            largeInputRef,
            declarativeRequest,
            source.BusinessKey,
            source.TenantId,
            source.SolutionId,
            source.SourceId,
            source.AuthorizationScope,
            source.SessionAffinityKey,
            source.Priority,
            dueAtUtc: null,
            deadlineUtc: null,
            dedupPolicy: effectiveDedup,
            retryPolicy: source.RetryPolicy,
            parentTaskId: null);

        return true;
    }

    /// <summary>
    /// Recursively removes sensitive keys from a UTF-8 JSON payload. Fails closed on malformed JSON.
    /// </summary>
    public static bool TryScrubJsonUtf8(
        ReadOnlyMemory<byte> rawUtf8Json,
        out ReadOnlyMemory<byte> scrubbedUtf8Json,
        out int removedCount,
        out string? error)
    {
        removedCount = 0;
        error = null;

        if (rawUtf8Json.IsEmpty)
        {
            scrubbedUtf8Json = ReadOnlyMemory<byte>.Empty;
            return true;
        }

        JsonNode? root;
        try
        {
            root = JsonNode.Parse(rawUtf8Json.Span);
        }
        catch (JsonException)
        {
            scrubbedUtf8Json = ReadOnlyMemory<byte>.Empty;
            error = "Task payload is not valid UTF-8 JSON and cannot be safely secret-scrubbed.";
            return false;
        }

        if (root is null)
        {
            scrubbedUtf8Json = rawUtf8Json;
            return true;
        }

        removedCount = ScrubJsonNodeRecursive(root);
        scrubbedUtf8Json = JsonSerializer.SerializeToUtf8Bytes(root);
        return true;
    }

    private static int ScrubJsonNodeRecursive(JsonNode node)
    {
        int removed = 0;
        if (node is JsonObject obj)
        {
            List<string> keysToRemove = [];
            foreach (KeyValuePair<string, JsonNode?> kv in obj)
            {
                if (IsSensitiveRerunKey(kv.Key))
                {
                    keysToRemove.Add(kv.Key);
                }
            }

            foreach (string key in keysToRemove)
            {
                obj.Remove(key);
                removed++;
            }

            foreach (KeyValuePair<string, JsonNode?> kv in obj)
            {
                if (kv.Value is not null)
                {
                    removed += ScrubJsonNodeRecursive(kv.Value);
                }
            }
        }
        else if (node is JsonArray arr)
        {
            foreach (JsonNode? item in arr)
            {
                if (item is not null)
                {
                    removed += ScrubJsonNodeRecursive(item);
                }
            }
        }

        return removed;
    }

    private static bool TryScrubRequestSpec(
        RequestSpec source,
        out RequestSpec? scrubbed,
        out int removedCount,
        out string? error)
    {
        scrubbed = null;
        removedCount = 0;
        error = null;

        Dictionary<string, IReadOnlyList<string>> keptHeaders = new(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, IReadOnlyList<string>> header in source.Headers)
        {
            if (IsSensitiveRerunKey(header.Key))
            {
                removedCount++;
                continue;
            }

            keptHeaders[header.Key] = header.Value;
        }

        Uri cleanUri = ScrubUri(source.RequestUri, out int uriRemoved);
        removedCount += uriRemoved;

        RequestBodySpec cleanBody = RequestBodySpec.Empty;
        switch (source.Body.Kind)
        {
            case RequestBodyKind.Empty:
                cleanBody = RequestBodySpec.Empty;
                break;
            case RequestBodyKind.Utf8Json:
                if (!TryScrubJsonUtf8(source.Body.PayloadBytes, out ReadOnlyMemory<byte> bodyJson, out int bodyRemoved, out error))
                {
                    return false;
                }

                removedCount += bodyRemoved;
                cleanBody = RequestBodySpec.FromUtf8Json(bodyJson);
                break;
            case RequestBodyKind.FormUrlEncoded:
                List<KeyValuePair<string, string>> keptFields = [];
                if (source.Body.FormFields is not null)
                {
                    foreach (KeyValuePair<string, string> field in source.Body.FormFields)
                    {
                        if (IsSensitiveRerunKey(field.Key))
                        {
                            removedCount++;
                            continue;
                        }

                        keptFields.Add(field);
                    }
                }

                cleanBody = RequestBodySpec.FromForm(keptFields);
                break;
            case RequestBodyKind.Bytes:
            case RequestBodyKind.StoredRef:
                error = $"Cannot secret-scrub opaque declarative request body of kind '{source.Body.Kind}'; rerun with scrubSecrets=false or submit sanitized tasks.";
                return false;
            default:
                error = $"Unsupported declarative request body kind '{source.Body.Kind}' during secret-scrubbed rerun.";
                return false;
        }

        scrubbed = new RequestSpec(
            source.Method,
            cleanUri,
            source.Target,
            keptHeaders,
            cleanBody,
            source.ResponseMode,
            source.Idempotency,
            source.Timeout,
            source.RetryPolicy,
            source.DedupPolicy.Enabled && source.DedupPolicy.ScopeKind != DedupScopeKind.Run
                ? new DedupPolicy(DedupScopeKind.Run, Enabled: true)
                : source.DedupPolicy,
            source.HandlerId,
            source.SessionAffinityKey,
            source.Priority,
            dueAtUtc: null,
            deadlineUtc: null);

        return true;
    }

    private static Uri ScrubUri(Uri uri, out int removedCount)
    {
        removedCount = 0;
        if (!uri.IsAbsoluteUri)
        {
            string raw = uri.OriginalString;
            int qIdx = raw.IndexOf('?');
            if (qIdx < 0)
            {
                return uri;
            }

            string path = raw[..qIdx];
            string tail = raw[(qIdx + 1)..];
            int hIdx = tail.IndexOf('#');
            string queryPart = hIdx >= 0 ? tail[..hIdx] : tail;
            string fragmentPart = hIdx >= 0 ? tail[hIdx..] : string.Empty;
            string cleanedQuery = FilterQueryParameters(queryPart, out int qRemoved);
            removedCount += qRemoved;
            if (qRemoved == 0)
            {
                return uri;
            }

            string rebuilt = string.IsNullOrEmpty(cleanedQuery)
                ? path + fragmentPart
                : path + "?" + cleanedQuery + fragmentPart;
            return new Uri(rebuilt, UriKind.Relative);
        }

        bool modified = false;
        string rawUserInfo = uri.UserInfo;
        string cleanQuery = FilterQueryParameters(uri.Query.TrimStart('?'), out int absRemoved);
        if (absRemoved > 0)
        {
            removedCount += absRemoved;
            modified = true;
        }

        UriBuilder builder = new(uri);
        if (!string.IsNullOrEmpty(rawUserInfo))
        {
            builder.UserName = string.Empty;
            builder.Password = string.Empty;
            removedCount++;
            modified = true;
        }

        if (!modified)
        {
            return uri;
        }

        builder.Query = cleanQuery;
        return builder.Uri;
    }

    private static string FilterQueryParameters(string rawQuery, out int removedCount)
    {
        removedCount = 0;
        if (string.IsNullOrEmpty(rawQuery))
        {
            return string.Empty;
        }

        string[] pairs = rawQuery.Split('&', StringSplitOptions.RemoveEmptyEntries);
        List<string> kept = new(pairs.Length);
        foreach (string pair in pairs)
        {
            int eq = pair.IndexOf('=');
            string rawKey = eq >= 0 ? pair[..eq] : pair;
            string decodedKey;
            try
            {
                decodedKey = Uri.UnescapeDataString(rawKey.Replace('+', ' '));
            }
            catch (UriFormatException)
            {
                decodedKey = rawKey;
            }

            if (IsSensitiveRerunKey(decodedKey))
            {
                removedCount++;
                continue;
            }

            kept.Add(pair);
        }

        return string.Join('&', kept);
    }
}
