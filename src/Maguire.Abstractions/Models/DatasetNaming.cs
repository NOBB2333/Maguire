using System.Security.Cryptography;
using System.Text;

namespace Maguire.Abstractions.Models;

/// <summary>
/// Deterministic SQL-safe naming, column sanitization, and CSV export escaping helpers shared across
/// PostgreSQL (<c>datasets.tbl_*</c>) and SQLite (<c>dataset_*</c>) physical dataset stores (Schema V13).
/// </summary>
public static class DatasetNaming
{
    /// <summary>
    /// Maximum base slug length before optional collision hash suffixing.
    /// </summary>
    public const int MaxSlugLength = 58;

    /// <summary>
    /// Maximum PostgreSQL identifier length.
    /// </summary>
    public const int MaxIdentifierLength = 63;

    /// <summary>
    /// Fixed provenance columns present on every physical dataset table.
    /// </summary>
    public static IReadOnlySet<string> FixedProvenanceColumns { get; } = new HashSet<string>(StringComparer.OrdinalIgnoreCase)
    {
        "result_id",
        "tenant_id",
        "run_id",
        "task_id",
        "attempt_epoch",
        "exchange_id",
        "business_key",
        "collected_at_utc",
        "raw_payload",
    };

    private static readonly HashSet<string> ReservedSqlKeywords = new(StringComparer.OrdinalIgnoreCase)
    {
        "all", "analyse", "analyze", "and", "any", "array", "as", "asc", "asymmetric",
        "authorization", "between", "binary", "both", "case", "cast", "check", "collate",
        "column", "concurrently", "constraint", "create", "cross", "current_catalog",
        "current_date", "current_role", "current_schema", "current_time", "current_timestamp",
        "current_user", "default", "deferrable", "desc", "distinct", "do", "else", "end",
        "except", "false", "fetch", "for", "foreign", "from", "grant", "group", "having",
        "ilike", "in", "index", "initially", "inner", "insert", "intersect", "into", "is",
        "isnull", "join", "key", "leading", "left", "like", "limit", "localtime", "localtimestamp",
        "natural", "not", "notnull", "null", "offset", "on", "only", "or", "order", "outer",
        "overlaps", "placing", "primary", "references", "returning", "right", "select",
        "session_user", "set", "similar", "some", "symmetric", "table", "tablesample", "then",
        "to", "trailing", "true", "union", "unique", "update", "user", "using", "values",
        "variadic", "verbose", "when", "where", "window", "with", "delete", "drop", "alter",
        "exists", "rows", "range", "partition",
    };

    /// <summary>
    /// Converts a versioned <c>schema_id</c> (e.g. <c>Maguire.Spiders.Gaokao.GaokaoSchoolDetailDto</c>)
    /// into a safe lowercase snake_case slug (e.g. <c>gaokao_school_detail</c>), stripping a trailing <c>Dto</c>,
    /// strictly sanitized to <c>[a-z0-9_]</c>, max 58 chars.
    /// </summary>
    public static string ToSafeTableSlug(string schemaId)
    {
        if (string.IsNullOrWhiteSpace(schemaId))
        {
            return "unknown";
        }

        string shortName = ExtractShortTypeName(schemaId);
        if (shortName.Length > 3 && shortName.EndsWith("Dto", StringComparison.OrdinalIgnoreCase))
        {
            shortName = shortName[..^3];
        }

        string snake = ToSnakeCase(shortName);
        if (snake.Length == 0)
        {
            return "s_" + ComputeShortHash(schemaId, 8);
        }

        if (snake.Length > MaxSlugLength)
        {
            snake = snake[..MaxSlugLength].TrimEnd('_');
        }

        return snake.Length == 0 ? "s_" + ComputeShortHash(schemaId, 8) : snake;
    }

    /// <summary>
    /// Returns a collision-free slug by appending a short SHA-256 hash suffix of <paramref name="schemaId"/>
    /// when a slug collides with a different registered <c>schema_id</c>.
    /// </summary>
    public static string ToCollisionResolvedSlug(string baseSlug, string schemaId)
    {
        string hash = ComputeShortHash(schemaId, 6);
        int maxBaseLen = Math.Max(1, MaxSlugLength - 1 - hash.Length);
        string trimmed = baseSlug.Length > maxBaseLen ? baseSlug[..maxBaseLen].TrimEnd('_') : baseSlug;
        return $"{trimmed}_{hash}";
    }

    /// <summary>
    /// Formats the qualified PostgreSQL physical table name (<c>datasets.tbl_&lt;slug&gt;</c>).
    /// </summary>
    public static string ToPostgresTableName(string slug) => $"datasets.tbl_{slug}";

    /// <summary>
    /// Formats the unqualified PostgreSQL physical table name (<c>tbl_&lt;slug&gt;</c>).
    /// </summary>
    public static string ToPostgresUnqualifiedTableName(string slug) => $"tbl_{slug}";

    /// <summary>
    /// Formats the SQLite physical table name (<c>dataset_&lt;slug&gt;</c>).
    /// </summary>
    public static string ToSqliteTableName(string slug) => $"dataset_{slug}";

    /// <summary>
    /// Derives a readable display name from <paramref name="schemaId"/>.
    /// </summary>
    public static string ToDisplayName(string schemaId)
    {
        if (string.IsNullOrWhiteSpace(schemaId))
        {
            return "Unknown Dataset";
        }

        string shortName = ExtractShortTypeName(schemaId);
        if (shortName.Length > 3 && shortName.EndsWith("Dto", StringComparison.OrdinalIgnoreCase))
        {
            shortName = shortName[..^3];
        }

        string snake = ToSnakeCase(shortName);
        if (snake.Length == 0)
        {
            return shortName;
        }

        string[] parts = snake.Split('_', StringSplitOptions.RemoveEmptyEntries);
        for (int i = 0; i < parts.Length; i++)
        {
            if (parts[i].Length > 0)
            {
                parts[i] = char.ToUpperInvariant(parts[i][0]) + parts[i][1..];
            }
        }

        return string.Join(' ', parts);
    }

    /// <summary>
    /// Converts a top-level JSON property name into a strictly sanitized SQL column name matching
    /// <c>[a-z][a-z0-9_]*</c>, prefixed with <c>f_</c> if it begins with a digit, collides with a fixed
    /// provenance column, or collides with a reserved SQL keyword.
    /// </summary>
    public static string ToSafeColumnName(string jsonPropertyName)
    {
        string snake = ToSnakeCase(jsonPropertyName ?? string.Empty);
        if (snake.Length == 0)
        {
            snake = "field_" + ComputeShortHash(jsonPropertyName ?? string.Empty, 6);
        }

        if (char.IsDigit(snake[0]) ||
            FixedProvenanceColumns.Contains(snake) ||
            ReservedSqlKeywords.Contains(snake))
        {
            snake = "f_" + snake;
        }

        if (snake.Length > MaxIdentifierLength)
        {
            string hash = ComputeShortHash(jsonPropertyName ?? snake, 6);
            snake = snake[..(MaxIdentifierLength - 1 - hash.Length)].TrimEnd('_') + "_" + hash;
        }

        return snake;
    }

    /// <summary>
    /// Validates that a dynamic SQL identifier (table or column) strictly contains only <c>[a-z0-9_]</c>
    /// and starts with <c>[a-z]</c> so identifier interpolation is 100% SQL-injection-proof.
    /// </summary>
    public static bool IsSafeIdentifier(string? identifier)
    {
        if (string.IsNullOrEmpty(identifier) || identifier.Length > MaxIdentifierLength)
        {
            return false;
        }

        if (identifier[0] is < 'a' or > 'z')
        {
            return false;
        }

        for (int i = 1; i < identifier.Length; i++)
        {
            char c = identifier[i];
            if (c is not ((>= 'a' and <= 'z') or (>= '0' and <= '9') or '_'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Escapes a CSV cell according to RFC 4180 and neutralizes spreadsheet formula injection
    /// by prefixing values starting with <c>=</c>, <c>+</c>, <c>-</c>, <c>@</c>, tab, or CR with <c>'</c>.
    /// </summary>
    public static string CsvEscape(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        string safe = value;
        char first = safe[0];
        if (first is '=' or '+' or '-' or '@' or '\t' or '\r')
        {
            safe = "'" + safe;
        }

        if (safe.IndexOfAny([',', '"', '\n', '\r']) >= 0)
        {
            return "\"" + safe.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
        }

        return safe;
    }

    /// <summary>
    /// Converts PascalCase / camelCase / mixed punctuation strings to lowercase <c>snake_case</c> containing only <c>[a-z0-9_]</c>.
    /// </summary>
    public static string ToSnakeCase(string input)
    {
        if (string.IsNullOrWhiteSpace(input))
        {
            return string.Empty;
        }

        StringBuilder sb = new(input.Length + 8);
        bool prevUnderscore = true;

        for (int i = 0; i < input.Length; i++)
        {
            char c = input[i];
            if (c is >= 'A' and <= 'Z')
            {
                bool prevIsLowerOrDigit = i > 0 && (input[i - 1] is (>= 'a' and <= 'z') or (>= '0' and <= '9'));
                bool nextIsLower = i + 1 < input.Length && input[i + 1] is >= 'a' and <= 'z';
                bool prevIsUpper = i > 0 && input[i - 1] is >= 'A' and <= 'Z';

                if (!prevUnderscore && (prevIsLowerOrDigit || (prevIsUpper && nextIsLower)))
                {
                    sb.Append('_');
                }

                sb.Append(char.ToLowerInvariant(c));
                prevUnderscore = false;
            }
            else if (c is (>= 'a' and <= 'z') or (>= '0' and <= '9'))
            {
                sb.Append(c);
                prevUnderscore = false;
            }
            else
            {
                if (!prevUnderscore)
                {
                    sb.Append('_');
                    prevUnderscore = true;
                }
            }
        }

        while (sb.Length > 0 && sb[^1] == '_')
        {
            sb.Length--;
        }

        return sb.ToString();
    }

    /// <summary>
    /// Computes a short lowercase hexadecimal SHA-256 prefix for deterministic disambiguation.
    /// </summary>
    public static string ComputeShortHash(string value, int length = 6)
    {
        Span<byte> digest = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(value), digest);
        string hex = Convert.ToHexStringLower(digest);
        return length >= hex.Length ? hex : hex[..length];
    }

    private static string ExtractShortTypeName(string schemaId)
    {
        string trimmed = schemaId.Trim();
        // Handle version suffixes like "My.Ns.FooDto@v1" or "My.Ns.FooDto:v1"
        int atIdx = trimmed.IndexOfAny(['@', ':']);
        if (atIdx > 0)
        {
            trimmed = trimmed[..atIdx];
        }

        int lastSep = trimmed.LastIndexOfAny(['.', '+', '/']);
        return lastSep >= 0 && lastSep + 1 < trimmed.Length
            ? trimmed[(lastSep + 1)..]
            : trimmed;
    }
}
