using System.Text;
using System.Text.RegularExpressions;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Sanitizes and truncates log strings, headers, URLs, connection strings, SQL statements,
/// and exception details before emitting diagnostics
/// (<c>11-OBSERVABILITY.md</c> §3–4, <c>TECHNICAL-SPEC.md</c> §13.3).
/// </summary>
public static partial class LogRedactor
{
    /// <summary>
    /// Default maximum length for truncated diagnostic fields and stack traces.
    /// </summary>
    public const int DefaultMaxLength = 1024;

    private const string RedactedPlaceholder = "[REDACTED]";
    private const string SqlRedactedPlaceholder = "[SQL_REDACTED]";

    private static readonly HashSet<string> SensitiveHeaderNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "Authorization",
        "Proxy-Authorization",
        "Cookie",
        "Set-Cookie",
        "X-Api-Key",
        "X-Auth-Token",
        "X-Signature",
        "X-Sign-V1",
        "X-Sign-V2",
        "X-Sign-V3",
        "X-Download-Grant",
    };

    /// <summary>
    /// Determines whether a header or property name represents sensitive credentials.
    /// </summary>
    public static bool IsSensitiveKey(string? key)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return false;
        }

        if (SensitiveHeaderNames.Contains(key.Trim()))
        {
            return true;
        }

        return key.Contains("authorization", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("cookie", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("secret", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("password", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("pwd", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("token", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("api_key", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("apikey", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("accountkey", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("sharedaccesskey", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("sharedaccesssignature", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("connectionstring", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("passphrase", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("privatekey", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("x-sign", StringComparison.OrdinalIgnoreCase) ||
               key.Contains("signature", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Scrubs sensitive credentials, bearer tokens, query parameters, connection strings, URI credentials,
    /// and raw SQL statements from <paramref name="input"/> and truncates the output to <paramref name="maxLength"/> characters.
    /// </summary>
    public static string Sanitize(string? input, int maxLength = DefaultMaxLength)
    {
        if (string.IsNullOrEmpty(input))
        {
            return string.Empty;
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLength);

        string scrubbed = UriCredentialsRegex().Replace(input, "$1" + RedactedPlaceholder + "@");
        scrubbed = BearerTokenRegex().Replace(scrubbed, "$1" + RedactedPlaceholder);
        scrubbed = ConnectionStringAttributeRegex().Replace(scrubbed, "$1$2" + RedactedPlaceholder);
        scrubbed = KeyValueSecretRegex().Replace(scrubbed, "$1" + RedactedPlaceholder);
        scrubbed = HeaderSecretRegex().Replace(scrubbed, "$1: " + RedactedPlaceholder);
        scrubbed = SqlStatementRegex().Replace(scrubbed, SqlRedactedPlaceholder);

        if (scrubbed.Length <= maxLength)
        {
            return scrubbed;
        }

        return maxLength <= 3
            ? scrubbed[..maxLength]
            : string.Concat(scrubbed.AsSpan(0, maxLength - 3), "...");
    }

    /// <summary>
    /// Alias for <see cref="Sanitize"/>.
    /// </summary>
    public static string Redact(string? input, int maxLength = DefaultMaxLength) =>
        Sanitize(input, maxLength);

    /// <summary>
    /// Produces a sanitized, bounded summary of an <see cref="Exception"/> (including inner exceptions)
    /// containing no raw exception object references, connection strings, or SQL statements.
    /// </summary>
    public static string SanitizeException(Exception exception, int maxLength = DefaultMaxLength)
    {
        ArgumentNullException.ThrowIfNull(exception);

        StringBuilder sb = new();
        Exception? cur = exception;
        int depth = 0;
        while (cur is not null && depth < 4)
        {
            if (depth > 0)
            {
                sb.Append(" ---> ");
            }

            sb.Append(cur.GetType().FullName);
            sb.Append(": ");
            sb.Append(cur.Message);
            cur = cur.InnerException;
            depth++;
        }

        return Sanitize(sb.ToString(), maxLength);
    }

    /// <summary>
    /// Alias for <see cref="SanitizeException"/>.
    /// </summary>
    public static string SummarizeException(Exception exception, int maxLength = DefaultMaxLength) =>
        SanitizeException(exception, maxLength);

    [GeneratedRegex(@"(?i)(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", RegexOptions.CultureInvariant)]
    private static partial Regex BearerTokenRegex();

    [GeneratedRegex(@"(?i)([a-z][a-z0-9+.\-]*://)[^:/@\s]+:[^@\s/]+@", RegexOptions.CultureInvariant)]
    private static partial Regex UriCredentialsRegex();

    [GeneratedRegex(@"(?i)(^|[?&\s,;""'])((?:Host|Server|Data\s+Source|Database|Initial\s+Catalog|User\s+Id|Uid|Username|Password|Pwd|AccountKey|SharedAccessKey|SharedAccessSignature|ApiKey|Api[-_]?Key|Secret|Token|Access[-_]?Token|Passphrase)\s*=\s*)(?:""[^""]*""|'[^']*'|[^;\r\n""'&]+)", RegexOptions.CultureInvariant)]
    private static partial Regex ConnectionStringAttributeRegex();

    [GeneratedRegex(@"(?i)((?:^|[?&\s,;])(?:token|access_token|sig|signature|secret|api_key|apikey|password|pwd|auth)=)[^&\s,;]+", RegexOptions.CultureInvariant)]
    private static partial Regex KeyValueSecretRegex();

    [GeneratedRegex(@"(?im)^(Authorization|Proxy-Authorization|Cookie|Set-Cookie|X-Api-Key|X-Auth-Token|X-Sign(?:-[A-Za-z0-9]+)?)\s*:\s*[^\r\n]+", RegexOptions.CultureInvariant)]
    private static partial Regex HeaderSecretRegex();

    [GeneratedRegex(@"(?is)\b(?:SELECT\s+(?:DISTINCT\s+)?(?:[\s\S]*?\bFROM\s+[a-zA-Z_][\w\.""]*(?:(?!\s--->\s)[^;])*|(?:(?:'[^']*'|\""[^\""]*\""|\*|\d+|[a-zA-Z_][\w\.""]*\([^)]*\))(?:\s*(?:AS\s+[a-zA-Z_]\w*|,\s*(?:'[^']*'|\""[^\""]*\""|\*|\d+|[a-zA-Z_][\w\.""]*\([^)]*\))))*))|INSERT\s+INTO\s+[a-zA-Z_][\w\.""]*(?:(?!\s--->\s)[^;])*|UPDATE\s+[a-zA-Z_][\w\.""]*\s+SET\s+(?:(?!\s--->\s)[^;])*|DELETE\s+FROM\s+[a-zA-Z_][\w\.""]*(?:(?!\s--->\s)[^;])*|VALUES\s*\([^)]*\)|RETURNING\s+(?:(?!\s--->\s)[^;])*|(?:CREATE|ALTER|DROP)\s+(?:TABLE|INDEX|SCHEMA|VIEW|DATABASE)\b(?:(?!\s--->\s)[^;])*)", RegexOptions.IgnoreCase | RegexOptions.Singleline | RegexOptions.CultureInvariant)]
    private static partial Regex SqlStatementRegex();
}
