using System.Text;
using System.Text.RegularExpressions;

namespace Maguire.Runtime.Observability;

/// <summary>
/// Linear-time (O(n), ReDoS-safe) sanitizer for log strings, headers, URLs, connection strings,
/// quoted/JSON secrets, SQL statements, and exception summaries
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
        "X-Maguire-Api-Key",
        "X-Auth-Token",
        "X-Signature",
        "X-Sign-V1",
        "X-Sign-V2",
        "X-Sign-V3",
        "X-Download-Grant",
        "User-Sign",
    };

    // Connection-string and key-value attribute names scrubbed in O(n) single pass.
    // Ordered longest-first for multi-word keys so prefix checks stay deterministic.
    private static readonly string[] ConnectionStringKeys =
    [
        "SharedAccessSignature",
        "SharedAccessKey",
        "Initial Catalog",
        "ConnectionString",
        "Data Source",
        "Access-Token",
        "Access_Token",
        "Refresh-Token",
        "Refresh_Token",
        "ClientSecret",
        "AccountKey",
        "Passphrase",
        "PrivateKey",
        "SecretKey",
        "AccessKey",
        "Api-Key",
        "Api_Key",
        "ApiKey",
        "User Id",
        "Username",
        "Password",
        "Database",
        "Signature",
        "Secret",
        "Server",
        "Token",
        "Host",
        "Auth",
        "Pwd",
        "Uid",
        "Sig",
    ];

    /// <summary>
    /// Determines whether a header or property name represents sensitive credentials.
    /// </summary>
    public static bool IsSensitiveKey(string? key)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            return false;
        }

        string trimmed = key.Trim();
        if (SensitiveHeaderNames.Contains(trimmed))
        {
            return true;
        }

        return trimmed.Contains("authorization", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("cookie", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("secret", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("password", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("passwd", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("pwd", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("token", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("api_key", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("api-key", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("apikey", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("accountkey", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("sharedaccesskey", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("sharedaccesssignature", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("connectionstring", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("passphrase", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("privatekey", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("credential", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("x-sign", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("user-sign", StringComparison.OrdinalIgnoreCase) ||
               trimmed.Contains("signature", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Scrubs sensitive credentials, bearer/basic/digest tokens, single-token &amp; user:pass URI credentials,
    /// query parameters, connection strings, mid-line sensitive headers, JSON/quoted secrets, CR/LF log-injection
    /// control characters, and raw SQL statements in strictly linear O(n) time, truncating to <paramref name="maxLength"/>.
    /// </summary>
    public static string Sanitize(string? input, int maxLength = DefaultMaxLength)
    {
        if (string.IsNullOrEmpty(input))
        {
            return string.Empty;
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLength);

        // 1. Strip CR/LF and control characters first to prevent log injection and normalize multiline SQL/headers.
        string scrubbed = CollapseControlChars(input);

        // 2. Scrub URI userinfo credentials — BOTH user:pass@host and single-token token@host!
        if (scrubbed.Contains("://", StringComparison.Ordinal) && scrubbed.Contains('@'))
        {
            scrubbed = UriCredentialsRegex().Replace(scrubbed, static m => m.Groups[1].Value + RedactedPlaceholder + "@");
        }

        // 3. Scrub Authorization scheme tokens (Bearer / Basic / Digest).
        if (scrubbed.Contains("bearer", StringComparison.OrdinalIgnoreCase) ||
            scrubbed.Contains("basic", StringComparison.OrdinalIgnoreCase) ||
            scrubbed.Contains("digest", StringComparison.OrdinalIgnoreCase))
        {
            scrubbed = AuthSchemeTokenRegex().Replace(scrubbed, static m => m.Groups[1].Value + " " + RedactedPlaceholder);
        }

        // 4. Scrub mid-line and start-of-line sensitive HTTP headers (full multi-cookie pairs + Authorization/X-Api-Key/X-Maguire-Api-Key/X-Sign*/X-*Signature).
        if (scrubbed.Contains(':'))
        {
            if (scrubbed.Contains("cookie", StringComparison.OrdinalIgnoreCase))
            {
                scrubbed = CookieHeaderSecretRegex().Replace(scrubbed, static m => m.Groups[1].Value + ": " + RedactedPlaceholder);
            }

            scrubbed = InlineHeaderSecretRegex().Replace(scrubbed, static m => m.Groups[1].Value + ": " + RedactedPlaceholder);
        }

        // 5. Scrub JSON / quoted key-value secrets in O(n) time without backtracking.
        scrubbed = ScrubQuotedSecretsLinear(scrubbed);

        // 6. Scrub connection-string attributes & key=value query/inline secrets in O(n) single pass.
        scrubbed = ScrubKeyValueAttributesLinear(scrubbed);

        // 7. Scrub raw SQL statements in O(n) single pass (zero ReDoS backtracking!).
        scrubbed = ScrubSqlStatementsLinear(scrubbed);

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

    // Strictly linear NonBacktracking regexes with bounded timeout:

    [GeneratedRegex(
        @"(?i)\b(Bearer|Basic|Digest)\s+[A-Za-z0-9\-._~+/]+=*",
        RegexOptions.CultureInvariant | RegexOptions.NonBacktracking,
        matchTimeoutMilliseconds: 250)]
    private static partial Regex AuthSchemeTokenRegex();

    // Matches BOTH scheme://user:pass@host and single-token scheme://token@host without backtracking.
    [GeneratedRegex(
        @"(?i)([a-z][a-z0-9+.\-]*://)[^/@\s""'<>]+@",
        RegexOptions.CultureInvariant | RegexOptions.NonBacktracking,
        matchTimeoutMilliseconds: 250)]
    private static partial Regex UriCredentialsRegex();

    // Matches full semicolon-delimited Cookie / Set-Cookie pair lists (e.g. Cookie: pref=light; maguire_sid=SECRET)
    // in strictly linear O(n) NonBacktracking time so no trailing cookie values leak.
    [GeneratedRegex(
        @"(?i)\b(Set-Cookie|Cookie)\s*:\s*[^\s,;""'}\]]+(?:\s*;\s*[^\s,;""'}\]]+)*;?",
        RegexOptions.CultureInvariant | RegexOptions.NonBacktracking,
        matchTimeoutMilliseconds: 250)]
    private static partial Regex CookieHeaderSecretRegex();

    // Matches start-of-line OR mid-line sensitive HTTP headers (Authorization, X-Api-Key, X-Maguire-Api-Key, X-Sign*, X-*Signature, etc.)
    // with optional scheme prefix and non-whitespace token value.
    [GeneratedRegex(
        @"(?i)\b(Authorization|Proxy-Authorization|X-Maguire-Api-Key|X-Api-Key|X-Auth-Token|X-Download-Grant|X-[A-Za-z0-9-]*Signature|X-Sign(?:-[A-Za-z0-9]+)*)\s*:\s*(?:(?:Bearer|Basic|Digest)\s+)?[^\s,;""'}\]]+",
        RegexOptions.CultureInvariant | RegexOptions.NonBacktracking,
        matchTimeoutMilliseconds: 250)]
    private static partial Regex InlineHeaderSecretRegex();

    private static string CollapseControlChars(string input)
    {
        bool needsCleaning = false;
        for (int i = 0; i < input.Length; i++)
        {
            if (char.IsControl(input[i]))
            {
                needsCleaning = true;
                break;
            }
        }

        if (!needsCleaning)
        {
            return input;
        }

        StringBuilder sb = new(input.Length);
        for (int i = 0; i < input.Length; i++)
        {
            char ch = input[i];
            if (ch is '\r' or '\n' or '\t')
            {
                sb.Append(' ');
            }
            else if (!char.IsControl(ch))
            {
                sb.Append(ch);
            }
        }

        return sb.ToString();
    }

    /// <summary>
    /// Strictly O(n) single-pass scanner scrubbing JSON/quoted secret assignments such as
    /// <c>"token": "secret"</c>, <c>'password': 'hunter2'</c>, or <c>"X-Maguire-Api-Key":"abc"</c>.
    /// </summary>
    private static string ScrubQuotedSecretsLinear(string text)
    {
        if (text.IndexOfAny(['"', '\'']) < 0 || text.IndexOfAny([':', '=']) < 0)
        {
            return text;
        }

        StringBuilder? sb = null;
        int len = text.Length;
        int i = 0;

        while (i < len)
        {
            char quote = text[i];
            if (quote is not ('"' or '\''))
            {
                sb?.Append(quote);
                i++;
                continue;
            }

            // Read quoted key name up to matching closing quote, strictly bounded to 64 chars so
            // adversarial inputs like "\"" + Repeat("\\\"", 25_000) stay strictly O(n).
            int keyStart = i + 1;
            int keyEnd = keyStart;
            while (keyEnd < len && text[keyEnd] != quote && (keyEnd - keyStart) <= 64)
            {
                if (text[keyEnd] == '\\' && keyEnd + 1 < len)
                {
                    keyEnd += 2;
                }
                else
                {
                    keyEnd++;
                }
            }

            if (keyEnd >= len || text[keyEnd] != quote || keyEnd == keyStart || (keyEnd - keyStart) > 64)
            {
                sb?.Append(quote);
                i++;
                continue;
            }

            int pos = keyEnd + 1;
            while (pos < len && text[pos] == ' ')
            {
                pos++;
            }

            if (pos >= len || text[pos] is not (':' or '='))
            {
                sb?.Append(text, i, (keyEnd - i) + 1);
                i = keyEnd + 1;
                continue;
            }

            string keyName = text[keyStart..keyEnd];
            if (!IsSensitiveKey(keyName))
            {
                sb?.Append(text, i, (keyEnd - i) + 1);
                i = keyEnd + 1;
                continue;
            }

            char sep = text[pos];
            pos++;
            while (pos < len && text[pos] == ' ')
            {
                pos++;
            }

            if (pos >= len)
            {
                sb?.Append(text, i, len - i);
                break;
            }

            if (text[pos] is '"' or '\'')
            {
                char valQuote = text[pos];
                int valEnd = pos + 1;
                while (valEnd < len && text[valEnd] != valQuote)
                {
                    if (text[valEnd] == '\\' && valEnd + 1 < len)
                    {
                        valEnd += 2;
                    }
                    else
                    {
                        valEnd++;
                    }
                }

                // Redact sensitive quoted values even when unclosed/truncated (valEnd == len).
                sb ??= new StringBuilder(len).Append(text, 0, i);
                sb.Append(quote).Append(keyName).Append(quote).Append(sep).Append(valQuote)
                  .Append(RedactedPlaceholder);
                if (valEnd < len)
                {
                    sb.Append(valQuote);
                    i = valEnd + 1;
                }
                else
                {
                    i = len;
                }

                continue;
            }

            sb?.Append(text, i, (keyEnd - i) + 1);
            i = keyEnd + 1;
        }

        return sb is null ? text : sb.ToString();
    }

    /// <summary>
    /// Strictly O(n) single-pass scanner scrubbing connection-string attributes (<c>Host=</c>, <c>Server=</c>,
    /// <c>Database=</c>, <c>User Id=</c>, <c>Username=</c>, <c>Password=</c>, <c>Pwd=</c>, <c>AccountKey=</c>,
    /// <c>SharedAccessSignature=</c>, etc.) and query/inline <c>key=value</c> secrets.
    /// </summary>
    private static string ScrubKeyValueAttributesLinear(string text)
    {
        if (text.IndexOf('=') < 0)
        {
            return text;
        }

        StringBuilder? sb = null;
        int len = text.Length;
        int i = 0;

        while (i < len)
        {
            bool atBoundary = i == 0 || text[i - 1] is '?' or '&' or ' ' or ';' or ',' or '"' or '\'' or '(' or '[' or '{';
            if (atBoundary && TryMatchConnectionKey(text, i, out string matchedKey))
            {
                int pos = i + matchedKey.Length;
                while (pos < len && text[pos] == ' ')
                {
                    pos++;
                }

                if (pos < len && text[pos] == '=')
                {
                    int eqEnd = pos + 1;
                    while (eqEnd < len && text[eqEnd] == ' ')
                    {
                        eqEnd++;
                    }

                    if (eqEnd < len)
                    {
                        bool isSas = string.Equals(matchedKey, "SharedAccessSignature", StringComparison.OrdinalIgnoreCase);
                        int valEnd = ScanAttributeValueEnd(text, eqEnd, allowAmpersand: isSas);
                        if (valEnd > eqEnd)
                        {
                            sb ??= new StringBuilder(len).Append(text, 0, i);
                            sb.Append(text, i, eqEnd - i);
                            sb.Append(RedactedPlaceholder);
                            i = valEnd;
                            continue;
                        }
                    }
                }
            }

            sb?.Append(text[i]);
            i++;
        }

        return sb is null ? text : sb.ToString();
    }

    private static bool TryMatchConnectionKey(string text, int index, out string matchedKey)
    {
        for (int k = 0; k < ConnectionStringKeys.Length; k++)
        {
            string candidate = ConnectionStringKeys[k];
            if (index + candidate.Length < text.Length &&
                text.AsSpan(index, candidate.Length).Equals(candidate.AsSpan(), StringComparison.OrdinalIgnoreCase))
            {
                char after = text[index + candidate.Length];
                if (after is '=' or ' ')
                {
                    matchedKey = candidate;
                    return true;
                }
            }
        }

        matchedKey = string.Empty;
        return false;
    }

    private static int ScanAttributeValueEnd(string text, int start, bool allowAmpersand)
    {
        int len = text.Length;
        if (start >= len)
        {
            return start;
        }

        char first = text[start];
        if (first is '"' or '\'')
        {
            int pos = start + 1;
            while (pos < len && text[pos] != first)
            {
                pos++;
            }

            return pos < len ? pos + 1 : len;
        }

        int end = start;
        while (end < len)
        {
            char c = text[end];
            if (c is ';' or ' ' or ',' or '"' or '\'' or ')' or ']' or '}' || (!allowAmpersand && c == '&'))
            {
                break;
            }

            end++;
        }

        return end;
    }

    /// <summary>
    /// Strictly O(n) single-pass SQL statement redactor replacing <c>SELECT ... FROM ...</c>, standalone
    /// <c>SELECT 'literal'</c>, <c>INSERT INTO ...</c>, <c>UPDATE ... SET ...</c>, <c>DELETE FROM ...</c>,
    /// <c>VALUES (...)</c>, <c>RETURNING ...</c>, and DDL (<c>CREATE/ALTER/DROP TABLE|INDEX|SCHEMA|VIEW|DATABASE</c>)
    /// with <c>[SQL_REDACTED]</c> without any backtracking regexes.
    /// </summary>
    private static string ScrubSqlStatementsLinear(string text)
    {
        StringBuilder? sb = null;
        int len = text.Length;
        int i = 0;
        int noFromUntil = -1;

        while (i < len)
        {
            if (IsWordBoundaryBefore(text, i) && TryMatchSqlStatementEnd(text, i, ref noFromUntil, out int sqlEnd))
            {
                sb ??= new StringBuilder(len).Append(text, 0, i);
                sb.Append(SqlRedactedPlaceholder);
                i = sqlEnd;
                continue;
            }

            sb?.Append(text[i]);
            i++;
        }

        return sb is null ? text : sb.ToString();
    }

    private static bool TryMatchSqlStatementEnd(string text, int start, ref int noFromUntil, out int sqlEnd)
    {
        sqlEnd = start;
        switch (text[start])
        {
            case 'S':
            case 's':
            case 'I':
            case 'i':
            case 'D':
            case 'd':
            case 'U':
            case 'u':
            case 'V':
            case 'v':
            case 'R':
            case 'r':
            case 'C':
            case 'c':
            case 'A':
            case 'a':
                break;
            default:
                return false;
        }

        ReadOnlySpan<char> span = text.AsSpan(start);

        if (StartsWithKeyword(span, "SELECT"))
        {
            int afterSelect = SkipSpaces(text, start + 6);
            if (afterSelect <= start + 6 || afterSelect >= text.Length)
            {
                return false;
            }

            int clauseLimit;
            if (afterSelect < noFromUntil)
            {
                // Already verified there is no FROM <ident> up to noFromUntil -> strictly O(1) skip!
                clauseLimit = noFromUntil;
            }
            else
            {
                clauseLimit = FindSqlClauseBoundary(text, afterSelect);

                // Check whether FROM <ident> appears within this single clause (O(clauseLength), never revisited!).
                if (ContainsKeywordWithFollowingIdent(text, afterSelect, clauseLimit, "FROM"))
                {
                    sqlEnd = clauseLimit;
                    return true;
                }

                noFromUntil = clauseLimit;
            }

            // Standalone SELECT literal / star / number / function (e.g. SELECT 'MARKER003', SELECT 1, SELECT *)
            int exprPos = afterSelect;
            if (StartsWithKeyword(text.AsSpan(exprPos), "DISTINCT"))
            {
                exprPos = SkipSpaces(text, exprPos + 8);
            }

            if (exprPos < clauseLimit &&
                (text[exprPos] is '\'' or '"' or '*' || char.IsDigit(text[exprPos])))
            {
                sqlEnd = clauseLimit;
                return true;
            }

            return false;
        }

        if (StartsWithKeyword(span, "INSERT"))
        {
            int pos = SkipSpaces(text, start + 6);
            if (pos > start + 6 && StartsWithKeyword(text.AsSpan(pos), "INTO"))
            {
                sqlEnd = FindSqlClauseBoundary(text, pos + 4);
                return true;
            }

            return false;
        }

        if (StartsWithKeyword(span, "DELETE"))
        {
            int pos = SkipSpaces(text, start + 6);
            if (pos > start + 6 && StartsWithKeyword(text.AsSpan(pos), "FROM"))
            {
                sqlEnd = FindSqlClauseBoundary(text, pos + 4);
                return true;
            }

            return false;
        }

        if (StartsWithKeyword(span, "UPDATE"))
        {
            int pos = SkipSpaces(text, start + 6);
            int identEnd = ScanSqlIdentifierEnd(text, pos);
            if (identEnd > pos)
            {
                int afterIdent = SkipSpaces(text, identEnd);
                if (afterIdent > identEnd && StartsWithKeyword(text.AsSpan(afterIdent), "SET"))
                {
                    sqlEnd = FindSqlClauseBoundary(text, afterIdent + 3);
                    return true;
                }
            }

            return false;
        }

        if (StartsWithKeyword(span, "VALUES"))
        {
            int pos = SkipSpaces(text, start + 6);
            if (pos < text.Length && text[pos] == '(')
            {
                int closeIdx = ScanBalancedParensOrClauseBoundary(text, pos);
                sqlEnd = closeIdx;
                return true;
            }

            return false;
        }

        if (StartsWithKeyword(span, "RETURNING"))
        {
            int pos = SkipSpaces(text, start + 9);
            if (pos > start + 9 && pos < text.Length)
            {
                sqlEnd = FindSqlClauseBoundary(text, pos);
                return true;
            }

            return false;
        }

        if (StartsWithKeyword(span, "CREATE") || StartsWithKeyword(span, "ALTER") || StartsWithKeyword(span, "DROP"))
        {
            int kwLen = StartsWithKeyword(span, "CREATE") ? 6 : StartsWithKeyword(span, "ALTER") ? 5 : 4;
            int pos = SkipSpaces(text, start + kwLen);
            if (pos > start + kwLen)
            {
                ReadOnlySpan<char> next = text.AsSpan(pos);
                if (StartsWithKeyword(next, "TABLE") ||
                    StartsWithKeyword(next, "INDEX") ||
                    StartsWithKeyword(next, "SCHEMA") ||
                    StartsWithKeyword(next, "VIEW") ||
                    StartsWithKeyword(next, "DATABASE"))
                {
                    sqlEnd = FindSqlClauseBoundary(text, pos);
                    return true;
                }
            }
        }

        return false;
    }

    private static bool ContainsKeywordWithFollowingIdent(string text, int start, int limit, string keyword)
    {
        int i = start;
        while (i < limit)
        {
            char c = text[i];
            if (c is '\'' or '"')
            {
                i = SkipQuoted(text, i, limit);
                continue;
            }

            if (IsWordBoundaryBefore(text, i) &&
                i + keyword.Length <= limit &&
                StartsWithKeyword(text.AsSpan(i, limit - i), keyword))
            {
                int after = SkipSpaces(text, i + keyword.Length);
                if (after > i + keyword.Length && after < limit && ScanSqlIdentifierEnd(text, after) > after)
                {
                    return true;
                }
            }

            i++;
        }

        return false;
    }

    private static int FindSqlClauseBoundary(string text, int start)
    {
        int len = text.Length;
        int i = start;
        while (i < len)
        {
            char c = text[i];
            if (c is '\'' or '"')
            {
                i = SkipQuoted(text, i, len);
                continue;
            }

            if (c == ';')
            {
                return i;
            }

            if (c == ' ' && i + 6 <= len && text.AsSpan(i, 6).Equals(" ---> ", StringComparison.Ordinal))
            {
                return i;
            }

            i++;
        }

        return len;
    }

    private static int ScanBalancedParensOrClauseBoundary(string text, int openParenIndex)
    {
        int len = text.Length;
        int depth = 0;
        int i = openParenIndex;
        while (i < len)
        {
            char c = text[i];
            if (c is '\'' or '"')
            {
                i = SkipQuoted(text, i, len);
                continue;
            }

            if (c == '(')
            {
                depth++;
            }
            else if (c == ')')
            {
                depth--;
                if (depth <= 0)
                {
                    return i + 1;
                }
            }
            else if (c == ';')
            {
                return i;
            }
            else if (c == ' ' && i + 6 <= len && text.AsSpan(i, 6).Equals(" ---> ", StringComparison.Ordinal))
            {
                return i;
            }

            i++;
        }

        return len;
    }

    private static int SkipQuoted(string text, int quoteStart, int limit)
    {
        char q = text[quoteStart];
        int i = quoteStart + 1;
        while (i < limit)
        {
            if (text[i] == q)
            {
                if (i + 1 < limit && text[i + 1] == q)
                {
                    i += 2;
                    continue;
                }

                return i + 1;
            }

            i++;
        }

        return limit;
    }

    private static int ScanSqlIdentifierEnd(string text, int start)
    {
        int len = text.Length;
        if (start >= len)
        {
            return start;
        }

        char first = text[start];
        if (!(char.IsLetter(first) || first is '_' or '"'))
        {
            return start;
        }

        int i = start + 1;
        while (i < len && (char.IsLetterOrDigit(text[i]) || text[i] is '_' or '.' or '"'))
        {
            i++;
        }

        return i;
    }

    private static int SkipSpaces(string text, int index)
    {
        int i = index;
        while (i < text.Length && text[i] == ' ')
        {
            i++;
        }

        return i;
    }

    private static bool IsWordBoundaryBefore(string text, int index) =>
        index == 0 || !(char.IsLetterOrDigit(text[index - 1]) || text[index - 1] == '_');

    private static bool StartsWithKeyword(ReadOnlySpan<char> span, string keyword)
    {
        if (span.Length < keyword.Length)
        {
            return false;
        }

        if (!span[..keyword.Length].Equals(keyword.AsSpan(), StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        return span.Length == keyword.Length || !(char.IsLetterOrDigit(span[keyword.Length]) || span[keyword.Length] == '_');
    }
}
