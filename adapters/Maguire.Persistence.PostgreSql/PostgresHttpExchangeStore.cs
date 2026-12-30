using System.Text;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// PostgreSQL implementation of <see cref="IHttpExchangeStore"/> backed by the unified
/// <c>runtime.http_exchange</c> table (Schema V13).
/// </summary>
public sealed class PostgresHttpExchangeStore : IHttpExchangeStore
{
    private const int PreviewMaxChars = 240;
    private readonly NpgsqlDataSource _dataSource;

    /// <summary>
    /// Initializes a new <see cref="PostgresHttpExchangeStore"/>.
    /// </summary>
    public PostgresHttpExchangeStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlBatch batch = new(conn);

        foreach (HttpExchangeRecord ex in exchanges)
        {
            NpgsqlBatchCommand cmd = new("""
                INSERT INTO runtime.http_exchange (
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
                """);

            cmd.Parameters.AddWithValue("@exchange_id", ex.ExchangeId);
            cmd.Parameters.AddWithValue("@tenant_id", ex.TenantId);
            cmd.Parameters.AddWithValue("@run_id", ex.RunId);
            cmd.Parameters.AddWithValue("@task_id", ex.TaskId);
            cmd.Parameters.AddWithValue("@attempt_epoch", ex.AttemptEpoch);
            cmd.Parameters.AddWithValue("@hop_index", ex.HopIndex);
            cmd.Parameters.AddWithValue("@worker_id", ex.WorkerId);
            cmd.Parameters.AddWithValue("@worker_incarnation", ex.WorkerIncarnation);
            cmd.Parameters.AddWithValue("@worker_host", ex.WorkerHost);
            cmd.Parameters.Add(NullableText("@worker_ip", ex.WorkerIp));
            cmd.Parameters.AddWithValue("@partition_id", ex.PartitionId);
            cmd.Parameters.AddWithValue("@scheme", ex.Scheme);
            cmd.Parameters.AddWithValue("@method", ex.Method);
            cmd.Parameters.AddWithValue("@url", ex.Url);
            cmd.Parameters.AddWithValue("@origin_host", ex.OriginHost);
            cmd.Parameters.Add(NullableText("@final_url", ex.FinalUrl));
            cmd.Parameters.Add(NullableText("@remote_ip", ex.RemoteIp));
            cmd.Parameters.Add(NullableText("@protocol_version", ex.ProtocolVersion));
            cmd.Parameters.AddWithValue("@request_headers_json", ex.RequestHeadersJson);
            cmd.Parameters.Add(NullableText("@request_content_type", ex.RequestContentType));
            cmd.Parameters.AddWithValue("@request_bytes", ex.RequestBytes);
            cmd.Parameters.Add(NullableText("@request_body", ex.RequestBody));
            cmd.Parameters.AddWithValue("@request_body_truncated", ex.RequestBodyTruncated);
            cmd.Parameters.Add(NullableInt("@status_code", ex.StatusCode));
            cmd.Parameters.Add(NullableText("@response_headers_json", ex.ResponseHeadersJson));
            cmd.Parameters.Add(NullableText("@response_content_type", ex.ResponseContentType));
            cmd.Parameters.AddWithValue("@response_bytes", ex.ResponseBytes);
            cmd.Parameters.Add(NullableText("@response_body", ex.ResponseBody));
            cmd.Parameters.AddWithValue("@response_body_truncated", ex.ResponseBodyTruncated);
            cmd.Parameters.AddWithValue("@started_at_utc", ex.StartedAtUtc.ToUniversalTime());
            cmd.Parameters.AddWithValue("@completed_at_utc", ex.CompletedAtUtc.ToUniversalTime());
            cmd.Parameters.Add(NullableDouble("@admission_wait_ms", ex.AdmissionWaitMs));
            cmd.Parameters.Add(NullableDouble("@connect_headers_ms", ex.ConnectHeadersMs));
            cmd.Parameters.Add(NullableDouble("@body_read_ms", ex.BodyReadMs));
            cmd.Parameters.AddWithValue("@duration_ms", ex.DurationMs);
            cmd.Parameters.Add(NullableText("@error_category", ex.ErrorCategory));
            cmd.Parameters.Add(NullableText("@error_message", ex.ErrorMessage));
            cmd.Parameters.AddWithValue("@expires_at_utc", ex.ExpiresAtUtc.ToUniversalTime());
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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
        List<NpgsqlParameter> parameters = [];

        if (query.RunId.HasValue)
        {
            where.Append(" AND run_id = @run_id");
            parameters.Add(new NpgsqlParameter("@run_id", query.RunId.Value));
        }

        if (query.TaskId.HasValue)
        {
            where.Append(" AND task_id = @task_id");
            parameters.Add(new NpgsqlParameter("@task_id", query.TaskId.Value));
        }

        if (query.AllowedTenantIds is not null)
        {
            where.Append(" AND tenant_id = ANY(@allowed_tenants)");
            parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = query.AllowedTenantIds.ToArray(),
            });
        }

        if (!string.IsNullOrWhiteSpace(query.TenantId))
        {
            where.Append(" AND tenant_id = @tenant_id");
            parameters.Add(new NpgsqlParameter("@tenant_id", query.TenantId.Trim()));
        }

        if (query.StatusCode.HasValue)
        {
            where.Append(" AND status_code = @status_code");
            parameters.Add(new NpgsqlParameter("@status_code", query.StatusCode.Value));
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
            parameters.Add(new NpgsqlParameter("@method", query.Method.Trim()));
        }

        if (!string.IsNullOrWhiteSpace(query.WorkerId))
        {
            where.Append(" AND worker_id = @worker_id");
            parameters.Add(new NpgsqlParameter("@worker_id", query.WorkerId.Trim()));
        }

        if (!string.IsNullOrWhiteSpace(query.Query))
        {
            where.Append(" AND (url ILIKE @q OR origin_host ILIKE @q)");
            parameters.Add(new NpgsqlParameter("@q", $"%{query.Query.Trim()}%"));
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        long totalCount;
        await using (NpgsqlCommand countCmd = new($"SELECT COUNT(*) FROM runtime.http_exchange {where};", conn))
        {
            foreach (NpgsqlParameter p in parameters)
            {
                countCmd.Parameters.Add(CloneParam(p));
            }

            object? countObj = await countCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            totalCount = Convert.ToInt64(countObj ?? 0L);
        }

        string selectSql = $"""
            SELECT exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                   worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                   scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                   request_content_type, request_bytes,
                   (request_body IS NOT NULL AND length(request_body) > 0) AS has_req_body,
                   request_body_truncated,
                   left(request_body, {PreviewMaxChars}) AS req_preview,
                   status_code, response_content_type, response_bytes,
                   (response_body IS NOT NULL AND length(response_body) > 0) AS has_resp_body,
                   response_body_truncated,
                   left(response_body, {PreviewMaxChars}) AS resp_preview,
                   started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                   error_category, error_message, expires_at_utc
            FROM runtime.http_exchange
            {where}
            ORDER BY started_at_utc DESC, exchange_id DESC
            LIMIT @limit OFFSET @offset;
            """;

        List<HttpExchangeSummary> items = [];
        await using (NpgsqlCommand cmd = new(selectSql, conn))
        {
            foreach (NpgsqlParameter p in parameters)
            {
                cmd.Parameters.Add(CloneParam(p));
            }

            cmd.Parameters.AddWithValue("@limit", limit);
            cmd.Parameters.AddWithValue("@offset", offset);

            await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                items.Add(new HttpExchangeSummary(
                    ExchangeId: reader.GetInt64(0),
                    TenantId: reader.GetString(1),
                    RunId: reader.GetInt64(2),
                    TaskId: reader.GetInt64(3),
                    AttemptEpoch: reader.GetInt64(4),
                    HopIndex: reader.GetInt16(5),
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
                    HasRequestBody: reader.GetBoolean(20),
                    RequestBodyTruncated: reader.GetBoolean(21),
                    RequestBodyPreview: reader.IsDBNull(22) ? null : reader.GetString(22),
                    StatusCode: reader.IsDBNull(23) ? null : reader.GetInt32(23),
                    ResponseContentType: reader.IsDBNull(24) ? null : reader.GetString(24),
                    ResponseBytes: reader.GetInt64(25),
                    HasResponseBody: reader.GetBoolean(26),
                    ResponseBodyTruncated: reader.GetBoolean(27),
                    ResponseBodyPreview: reader.IsDBNull(28) ? null : reader.GetString(28),
                    StartedAtUtc: reader.GetFieldValue<DateTimeOffset>(29),
                    CompletedAtUtc: reader.GetFieldValue<DateTimeOffset>(30),
                    AdmissionWaitMs: reader.IsDBNull(31) ? null : reader.GetDouble(31),
                    ConnectHeadersMs: reader.IsDBNull(32) ? null : reader.GetDouble(32),
                    BodyReadMs: reader.IsDBNull(33) ? null : reader.GetDouble(33),
                    DurationMs: reader.GetDouble(34),
                    ErrorCategory: reader.IsDBNull(35) ? null : reader.GetString(35),
                    ErrorMessage: reader.IsDBNull(36) ? null : reader.GetString(36),
                    ExpiresAtUtc: reader.GetFieldValue<DateTimeOffset>(37)));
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
        StringBuilder sql = new("""
            SELECT exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                   worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                   scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                   request_headers_json, request_content_type, request_bytes, request_body, request_body_truncated,
                   status_code, response_headers_json, response_content_type, response_bytes, response_body, response_body_truncated,
                   started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                   error_category, error_message, expires_at_utc
            FROM runtime.http_exchange
            WHERE task_id = @task_id
            """);

        if (allowedTenantIds is not null)
        {
            sql.Append(" AND tenant_id = ANY(@allowed_tenants)");
        }

        sql.Append(" ORDER BY attempt_epoch ASC, hop_index ASC, started_at_utc ASC;");

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new(sql.ToString(), conn);
        cmd.Parameters.AddWithValue("@task_id", taskId);
        if (allowedTenantIds is not null)
        {
            cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = allowedTenantIds.ToArray(),
            });
        }

        List<HttpExchangeRecord> rows = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        StringBuilder sql = new("""
            SELECT exchange_id, tenant_id, run_id, task_id, attempt_epoch, hop_index,
                   worker_id, worker_incarnation, worker_host, worker_ip, partition_id,
                   scheme, method, url, origin_host, final_url, remote_ip, protocol_version,
                   request_headers_json, request_content_type, request_bytes, request_body, request_body_truncated,
                   status_code, response_headers_json, response_content_type, response_bytes, response_body, response_body_truncated,
                   started_at_utc, completed_at_utc, admission_wait_ms, connect_headers_ms, body_read_ms, duration_ms,
                   error_category, error_message, expires_at_utc
            FROM runtime.http_exchange
            WHERE exchange_id = @exchange_id
            """);

        if (allowedTenantIds is not null)
        {
            sql.Append(" AND tenant_id = ANY(@allowed_tenants)");
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new(sql.ToString(), conn);
        cmd.Parameters.AddWithValue("@exchange_id", exchangeId);
        if (allowedTenantIds is not null)
        {
            cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = allowedTenantIds.ToArray(),
            });
        }

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false)
            ? ReadFullRecord(reader)
            : null;
    }

    /// <inheritdoc />
    public async ValueTask<long> PurgeExpiredAsync(
        DateTimeOffset? olderThanUtc = null,
        CancellationToken ct = default)
    {
        DateTimeOffset cutoff = (olderThanUtc ?? DateTimeOffset.UtcNow).ToUniversalTime();
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("DELETE FROM runtime.http_exchange WHERE expires_at_utc < @cutoff;", conn);
        cmd.Parameters.AddWithValue("@cutoff", cutoff);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static HttpExchangeRecord ReadFullRecord(NpgsqlDataReader reader) => new(
        ExchangeId: reader.GetInt64(0),
        TenantId: reader.GetString(1),
        RunId: reader.GetInt64(2),
        TaskId: reader.GetInt64(3),
        AttemptEpoch: reader.GetInt64(4),
        HopIndex: reader.GetInt16(5),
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
        RequestBodyTruncated: reader.GetBoolean(22),
        StatusCode: reader.IsDBNull(23) ? null : reader.GetInt32(23),
        ResponseHeadersJson: reader.IsDBNull(24) ? null : reader.GetString(24),
        ResponseContentType: reader.IsDBNull(25) ? null : reader.GetString(25),
        ResponseBytes: reader.GetInt64(26),
        ResponseBody: reader.IsDBNull(27) ? null : reader.GetString(27),
        ResponseBodyTruncated: reader.GetBoolean(28),
        StartedAtUtc: reader.GetFieldValue<DateTimeOffset>(29),
        CompletedAtUtc: reader.GetFieldValue<DateTimeOffset>(30),
        AdmissionWaitMs: reader.IsDBNull(31) ? null : reader.GetDouble(31),
        ConnectHeadersMs: reader.IsDBNull(32) ? null : reader.GetDouble(32),
        BodyReadMs: reader.IsDBNull(33) ? null : reader.GetDouble(33),
        DurationMs: reader.GetDouble(34),
        ErrorCategory: reader.IsDBNull(35) ? null : reader.GetString(35),
        ErrorMessage: reader.IsDBNull(36) ? null : reader.GetString(36),
        ExpiresAtUtc: reader.GetFieldValue<DateTimeOffset>(37));

    private static NpgsqlParameter NullableText(string name, string? value) =>
        new(name, NpgsqlDbType.Text) { Value = (object?)value ?? DBNull.Value };

    private static NpgsqlParameter NullableInt(string name, int? value) =>
        new(name, NpgsqlDbType.Integer) { Value = value.HasValue ? value.Value : DBNull.Value };

    private static NpgsqlParameter NullableDouble(string name, double? value) =>
        new(name, NpgsqlDbType.Double) { Value = value.HasValue ? value.Value : DBNull.Value };

    private static NpgsqlParameter CloneParam(NpgsqlParameter source) =>
        new(source.ParameterName, source.NpgsqlDbType) { Value = source.Value };
}
