using System.Globalization;
using System.Text;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// SQLite WAL implementation of <see cref="IHttpExchangeStore"/> backed by the unified
/// <c>runtime_http_exchange</c> table (Schema V13).
/// </summary>
public sealed class SqliteHttpExchangeStore : IHttpExchangeStore
{
    private const int PreviewMaxChars = 240;
    private readonly string _connectionString;

    /// <summary>
    /// Initializes a new <see cref="SqliteHttpExchangeStore"/>.
    /// </summary>
    public SqliteHttpExchangeStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
    }

    /// <inheritdoc />
    public async ValueTask WriteBatchAsync(
        IReadOnlyList<HttpExchangeRecord> exchanges,
        CancellationToken ct = default)
    {
        if (exchanges is null || exchanges.Count == 0)
        {
            return;
        }

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        foreach (HttpExchangeRecord ex in exchanges)
        {
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT INTO runtime_http_exchange (
                    exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                    worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                    scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                    request_headers_json, request_content_type, request_bytes, request_body, request_body_truncated,
                    status_code, response_headers_json, response_content_type, response_bytes, response_body, response_body_truncated,
                    started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                    error_category, error_message, expires_at_utc
                ) VALUES (
                    @exchange_id, @tenant_id, @run_id, @task_id, @attempt_epoch, @hop_index,
                    @worker_id, @worker_incarnation, @worker_host, @worker_ip, @partition_id,
                    @scheme, @method, @url, @origin_host, @final_url, @remote_ip, @protocol_version,
                    @request_headers_json, @request_content_type, @request_bytes, @request_body, @request_body_truncated,
                    @status_code, @response_headers_json, @response_content_type, @response_bytes, @response_body, @response_body_truncated,
                    @started_at_utc, @completed_at_utc, @admission_wait_ms, @connect_headers_ms, @body_read_ms, @duration_ms,
                    @error_category, @error_message, @expires_at_utc
                )
                ON CONFLICT (exchange_id) DO NOTHING;
                """;

            cmd.Parameters.AddWithValue("@exchange_id", ex.ExchangeId);
            cmd.Parameters.AddWithValue("@tenant_id", ex.TenantId);
            cmd.Parameters.AddWithValue("@run_id", ex.RunId);
            cmd.Parameters.AddWithValue("@task_id", ex.TaskId);
            cmd.Parameters.AddWithValue("@attempt_epoch", ex.AttemptEpoch);
            cmd.Parameters.AddWithValue("@hop_index", (int)ex.HopIndex);
            cmd.Parameters.AddWithValue("@worker_id", ex.WorkerId);
            cmd.Parameters.AddWithValue("@worker_incarnation", ex.WorkerIncarnation);
            cmd.Parameters.AddWithValue("@worker_host", ex.WorkerHost);
            cmd.Parameters.AddWithValue("@worker_ip", (object?)ex.WorkerIp ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@partition_id", ex.PartitionId);
            cmd.Parameters.AddWithValue("@scheme", ex.Scheme);
            cmd.Parameters.AddWithValue("@method", ex.Method);
            cmd.Parameters.AddWithValue("@url", ex.Url);
            cmd.Parameters.AddWithValue("@origin_host", ex.OriginHost);
            cmd.Parameters.AddWithValue("@final_url", (object?)ex.FinalUrl ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@remote_ip", (object?)ex.RemoteIp ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@protocol_version", (object?)ex.ProtocolVersion ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@request_headers_json", ex.RequestHeadersJson);
            cmd.Parameters.AddWithValue("@request_content_type", (object?)ex.RequestContentType ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@request_bytes", ex.RequestBytes);
            cmd.Parameters.AddWithValue("@request_body", (object?)ex.RequestBody ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@request_body_truncated", ex.RequestBodyTruncated ? 1 : 0);
            cmd.Parameters.AddWithValue("@status_code", ex.StatusCode.HasValue ? ex.StatusCode.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@response_headers_json", (object?)ex.ResponseHeadersJson ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@response_content_type", (object?)ex.ResponseContentType ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@response_bytes", ex.ResponseBytes);
            cmd.Parameters.AddWithValue("@response_body", (object?)ex.ResponseBody ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@response_body_truncated", ex.ResponseBodyTruncated ? 1 : 0);
            cmd.Parameters.AddWithValue("@started_at_utc", FormatUtc(ex.StartedAtUtc));
            cmd.Parameters.AddWithValue("@completed_at_utc", FormatUtc(ex.CompletedAtUtc));
            cmd.Parameters.AddWithValue("@admission_wait_ms", ex.AdmissionWaitMs.HasValue ? ex.AdmissionWaitMs.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@connect_headers_ms", ex.ConnectHeadersMs.HasValue ? ex.ConnectHeadersMs.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@body_read_ms", ex.BodyReadMs.HasValue ? ex.BodyReadMs.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@duration_ms", ex.DurationMs);
            cmd.Parameters.AddWithValue("@error_category", (object?)ex.ErrorCategory ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@error_message", (object?)ex.ErrorMessage ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@expires_at_utc", FormatUtc(ex.ExpiresAtUtc));
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<HttpExchangePage> QueryRunExchangesAsync(
        HttpExchangeQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        int limit = Math.Clamp(query.Limit, 1, 200);
        int offset = Math.Max(0, query.Offset);

        StringBuilder where = new("WHERE 1=1");
        List<(string Name, object Value)> parameters = [];

        if (query.RunId.HasValue)
        {
            where.Append(" AND run_id = @run_id");
            parameters.Add(("@run_id", query.RunId.Value));
        }

        if (query.TaskId.HasValue)
        {
            where.Append(" AND task_id = @task_id");
            parameters.Add(("@task_id", query.TaskId.Value));
        }

        if (query.AllowedTenantIds is not null)
        {
            if (query.AllowedTenantIds.Count == 0)
            {
                return new HttpExchangePage(query.RunId, 0, Array.Empty<HttpExchangeSummary>());
            }

            List<string> pNames = [];
            for (int i = 0; i < query.AllowedTenantIds.Count; i++)
            {
                string pn = $"@at{i}";
                pNames.Add(pn);
                parameters.Add((pn, query.AllowedTenantIds[i]));
            }

            where.Append($" AND tenant_id IN ({string.Join(", ", pNames)})");
        }

        if (!string.IsNullOrWhiteSpace(query.TenantId))
        {
            where.Append(" AND tenant_id = @tenant_id");
            parameters.Add(("@tenant_id", query.TenantId.Trim()));
        }

        if (query.StatusCode.HasValue)
        {
            where.Append(" AND status_code = @status_code");
            parameters.Add(("@status_code", query.StatusCode.Value));
        }
        else if (!string.IsNullOrWhiteSpace(query.StatusClass))
        {
            switch (query.StatusClass.Trim().ToLowerInvariant())
            {
                case "2xx":
                    where.Append(" AND status_code >= 200 AND status_code < 300");
                    break;
                case "3xx":
                    where.Append(" AND status_code >= 300 AND status_code < 400");
                    break;
                case "4xx":
                    where.Append(" AND status_code >= 400 AND status_code < 500");
                    break;
                case "5xx":
                    where.Append(" AND status_code >= 500 AND status_code < 600");
                    break;
                case "error":
                    where.Append(" AND (error_category IS NOT NULL OR status_code >= 400)");
                    break;
            }
        }

        if (!string.IsNullOrWhiteSpace(query.Method))
        {
            where.Append(" AND UPPER(method) = UPPER(@method)");
            parameters.Add(("@method", query.Method.Trim()));
        }

        if (!string.IsNullOrWhiteSpace(query.WorkerId))
        {
            where.Append(" AND worker_id = @worker_id");
            parameters.Add(("@worker_id", query.WorkerId.Trim()));
        }

        if (!string.IsNullOrWhiteSpace(query.Query))
        {
            where.Append(" AND (LOWER(url) LIKE LOWER(@q) OR LOWER(origin_host) LIKE LOWER(@q))");
            parameters.Add(("@q", $"%{query.Query.Trim()}%"));
        }

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);

        long totalCount;
        await using (SqliteCommand countCmd = conn.CreateCommand())
        {
            countCmd.CommandText = $"SELECT COUNT(*) FROM runtime_http_exchange {where};";
            AddParams(countCmd, parameters);
            totalCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
        }

        List<HttpExchangeSummary> items = [];
        await using (SqliteCommand cmd = conn.CreateCommand())
        {
            cmd.CommandText = $"""
                SELECT exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                       worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                       scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                       request_content_type, request_bytes,
                       CASE WHEN request_body IS NOT NULL AND length(request_body) > 0 THEN 1 ELSE 0 END AS has_req_body,
                       request_body_truncated,
                       substr(request_body, 1, {PreviewMaxChars}) AS req_preview,
                       status_code, response_content_type, response_bytes,
                       CASE WHEN response_body IS NOT NULL AND length(response_body) > 0 THEN 1 ELSE 0 END AS has_resp_body,
                       response_body_truncated,
                       substr(response_body, 1, {PreviewMaxChars}) AS resp_preview,
                       started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                       error_category, error_message, expires_at_utc
                FROM runtime_http_exchange
                {where}
                ORDER BY started_at_utc DESC, exchange_id DESC
                LIMIT @limit OFFSET @offset;
                """;
            AddParams(cmd, parameters);
            cmd.Parameters.AddWithValue("@limit", limit);
            cmd.Parameters.AddWithValue("@offset", offset);

            await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                items.Add(new HttpExchangeSummary(
                    ExchangeId: reader.GetInt64(0),
                    TenantId: reader.GetString(1),
                    RunId: reader.GetInt64(2),
                    TaskId: reader.GetInt64(3),
                    AttemptEpoch: reader.GetInt64(4),
                    HopIndex: (short)reader.GetInt32(5),
                    WorkerId: reader.GetString(6),
                    WorkerIncarnation: reader.GetInt64(7),
                    WorkerHost: reader.GetString(8),
                    WorkerIp: reader.IsDBNull(9) ? null : reader.GetString(9),
                    PartitionId: reader.GetInt32(10),
                    Scheme: reader.GetString(11),
                    Method: reader.GetString(12),
                    Url: reader.GetString(13),
                    OriginHost: reader.GetString(14),
                    FinalUrl: reader.IsDBNull(15) ? null : reader.GetString(15),
                    RemoteIp: reader.IsDBNull(16) ? null : reader.GetString(16),
                    ProtocolVersion: reader.IsDBNull(17) ? null : reader.GetString(17),
                    RequestContentType: reader.IsDBNull(18) ? null : reader.GetString(18),
                    RequestBytes: reader.GetInt64(19),
                    HasRequestBody: reader.GetInt32(20) != 0,
                    RequestBodyTruncated: reader.GetInt32(21) != 0,
                    RequestBodyPreview: reader.IsDBNull(22) ? null : reader.GetString(22),
                    StatusCode: reader.IsDBNull(23) ? null : reader.GetInt32(23),
                    ResponseContentType: reader.IsDBNull(24) ? null : reader.GetString(24),
                    ResponseBytes: reader.GetInt64(25),
                    HasResponseBody: reader.GetInt32(26) != 0,
                    ResponseBodyTruncated: reader.GetInt32(27) != 0,
                    ResponseBodyPreview: reader.IsDBNull(28) ? null : reader.GetString(28),
                    StartedAtUtc: ParseUtc(reader.GetString(29)),
                    CompletedAtUtc: ParseUtc(reader.GetString(30)),
                    AdmissionWaitMs: reader.IsDBNull(31) ? null : reader.GetDouble(31),
                    ConnectHeadersMs: reader.IsDBNull(32) ? null : reader.GetDouble(32),
                    BodyReadMs: reader.IsDBNull(33) ? null : reader.GetDouble(33),
                    DurationMs: reader.GetDouble(34),
                    ErrorCategory: reader.IsDBNull(35) ? null : reader.GetString(35),
                    ErrorMessage: reader.IsDBNull(36) ? null : reader.GetString(36),
                    ExpiresAtUtc: ParseUtc(reader.GetString(37))));
            }
        }

        return new HttpExchangePage(query.RunId, totalCount, items);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<HttpExchangeRecord>> QueryTaskExchangesAsync(
        long taskId,
        IReadOnlyList<string>? allowedTenantIds = null,
        CancellationToken ct = default)
    {
        if (allowedTenantIds is { Count: 0 })
        {
            return Array.Empty<HttpExchangeRecord>();
        }

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();

        StringBuilder sql = new("""
            SELECT exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                   worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                   scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                   request_headers_json, request_content_type, request_bytes, request_body, request_body_truncated,
                   status_code, response_headers_json, response_content_type, response_bytes, response_body, response_body_truncated,
                   started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                   error_category, error_message, expires_at_utc
            FROM runtime_http_exchange
            WHERE task_id = @task_id
            """);
        cmd.Parameters.AddWithValue("@task_id", taskId);
        AppendTenantFilter(sql, cmd, allowedTenantIds);
        sql.Append(" ORDER BY attempt_epoch ASC, hop_index ASC, started_at_utc ASC;");
        cmd.CommandText = sql.ToString();

        List<HttpExchangeRecord> rows = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(ReadFullRecord(reader));
        }

        return rows;
    }

    /// <inheritdoc />
    public async ValueTask<HttpExchangeRecord?> GetExchangeAsync(
        long exchangeId,
        IReadOnlyList<string>? allowedTenantIds = null,
        CancellationToken ct = default)
    {
        if (allowedTenantIds is { Count: 0 })
        {
            return null;
        }

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();

        StringBuilder sql = new("""
            SELECT exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                   worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                   scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                   request_headers_json, request_content_type, request_bytes, request_body, request_body_truncated,
                   status_code, response_headers_json, response_content_type, response_bytes, response_body, response_body_truncated,
                   started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                   error_category, error_message, expires_at_utc
            FROM runtime_http_exchange
            WHERE exchange_id = @exchange_id
            """);
        cmd.Parameters.AddWithValue("@exchange_id", exchangeId);
        AppendTenantFilter(sql, cmd, allowedTenantIds);
        cmd.CommandText = sql.ToString();

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false)
            ? ReadFullRecord(reader)
            : null;
    }

    /// <inheritdoc />
    public async ValueTask<long> PurgeExpiredAsync(
        DateTimeOffset? olderThanUtc = null,
        CancellationToken ct = default)
    {
        string cutoff = FormatUtc(olderThanUtc ?? DateTimeOffset.UtcNow);
        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = "DELETE FROM runtime_http_exchange WHERE expires_at_utc < @cutoff;";
        cmd.Parameters.AddWithValue("@cutoff", cutoff);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static HttpExchangeRecord ReadFullRecord(SqliteDataReader reader) => new(
        ExchangeId: reader.GetInt64(0),
        TenantId: reader.GetString(1),
        RunId: reader.GetInt64(2),
        TaskId: reader.GetInt64(3),
        AttemptEpoch: reader.GetInt64(4),
        HopIndex: (short)reader.GetInt32(5),
        WorkerId: reader.GetString(6),
        WorkerIncarnation: reader.GetInt64(7),
        WorkerHost: reader.GetString(8),
        WorkerIp: reader.IsDBNull(9) ? null : reader.GetString(9),
        PartitionId: reader.GetInt32(10),
        Scheme: reader.GetString(11),
        Method: reader.GetString(12),
        Url: reader.GetString(13),
        OriginHost: reader.GetString(14),
        FinalUrl: reader.IsDBNull(15) ? null : reader.GetString(15),
        RemoteIp: reader.IsDBNull(16) ? null : reader.GetString(16),
        ProtocolVersion: reader.IsDBNull(17) ? null : reader.GetString(17),
        RequestHeadersJson: reader.GetString(18),
        RequestContentType: reader.IsDBNull(19) ? null : reader.GetString(19),
        RequestBytes: reader.GetInt64(20),
        RequestBody: reader.IsDBNull(21) ? null : reader.GetString(21),
        RequestBodyTruncated: reader.GetInt32(22) != 0,
        StatusCode: reader.IsDBNull(23) ? null : reader.GetInt32(23),
        ResponseHeadersJson: reader.IsDBNull(24) ? null : reader.GetString(24),
        ResponseContentType: reader.IsDBNull(25) ? null : reader.GetString(25),
        ResponseBytes: reader.GetInt64(26),
        ResponseBody: reader.IsDBNull(27) ? null : reader.GetString(27),
        ResponseBodyTruncated: reader.GetInt32(28) != 0,
        StartedAtUtc: ParseUtc(reader.GetString(29)),
        CompletedAtUtc: ParseUtc(reader.GetString(30)),
        AdmissionWaitMs: reader.IsDBNull(31) ? null : reader.GetDouble(31),
        ConnectHeadersMs: reader.IsDBNull(32) ? null : reader.GetDouble(32),
        BodyReadMs: reader.IsDBNull(33) ? null : reader.GetDouble(33),
        DurationMs: reader.GetDouble(34),
        ErrorCategory: reader.IsDBNull(35) ? null : reader.GetString(35),
        ErrorMessage: reader.IsDBNull(36) ? null : reader.GetString(36),
        ExpiresAtUtc: ParseUtc(reader.GetString(37)));

    private static void AddParams(SqliteCommand cmd, List<(string Name, object Value)> parameters)
    {
        foreach ((string name, object val) in parameters)
        {
            cmd.Parameters.AddWithValue(name, val);
        }
    }

    private static void AppendTenantFilter(StringBuilder sql, SqliteCommand cmd, IReadOnlyList<string>? allowedTenantIds)
    {
        if (allowedTenantIds is null)
        {
            return;
        }

        List<string> pNames = [];
        for (int i = 0; i < allowedTenantIds.Count; i++)
        {
            string pn = $"@at{i}";
            pNames.Add(pn);
            cmd.Parameters.AddWithValue(pn, allowedTenantIds[i]);
        }

        sql.Append($" AND tenant_id IN ({string.Join(", ", pNames)})");
    }

    private static string FormatUtc(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseUtc(string value) =>
        DateTimeOffset.Parse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
}
