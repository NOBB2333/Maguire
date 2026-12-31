using System.Collections.Concurrent;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Per-schema physical dataset table manager and query store for PostgreSQL (<c>datasets.tbl_*</c>
/// + <c>runtime.dataset_registry</c>, Schema V13).
/// </summary>
public sealed class PostgresDatasetStore : IDatasetStore
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly NpgsqlDataSource _dataSource;
    private readonly ConcurrentDictionary<(string TenantId, string SchemaId), CachedSchemaInfo> _cache = new();
    private readonly ConcurrentDictionary<string, string> _appliedCommentHashes = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Initializes a new <see cref="PostgresDatasetStore"/>.
    /// </summary>
    public PostgresDatasetStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
    }

    internal readonly record struct ExtractedRow(
        long ResultId,
        string TenantId,
        string? SpiderId,
        string SchemaId,
        long RunId,
        long TaskId,
        long AttemptEpoch,
        long? ExchangeId,
        string? BusinessKey,
        DateTimeOffset CollectedAtUtc,
        string RawPayloadJson,
        IReadOnlyDictionary<string, (string SourceName, string DataType, string? TextValue, string? JsonbValue)> DynamicFields);

    internal sealed class CachedSchemaInfo
    {
        public required string TableName { get; init; } // e.g. datasets.tbl_gaokao_school_detail
        public required string UnqualifiedName { get; init; } // e.g. tbl_gaokao_school_detail
        public required Dictionary<string, DatasetColumnInfo> Columns { get; init; }
        public readonly Lock Gate = new();
    }

    /// <summary>
    /// Extracts top-level JSON fields from <paramref name="payloadUtf8Json"/> into sanitized column descriptors.
    /// </summary>
    internal static (string RawJson, Dictionary<string, (string SourceName, string DataType, string? TextValue, string? JsonbValue)> Fields)
        ExtractDynamicFields(ReadOnlyMemory<byte> payloadUtf8Json)
    {
        Dictionary<string, (string SourceName, string DataType, string? TextValue, string? JsonbValue)> fields =
            new(StringComparer.Ordinal);

        string rawJson = payloadUtf8Json.IsEmpty
            ? "{}"
            : Encoding.UTF8.GetString(payloadUtf8Json.Span);

        try
        {
            using JsonDocument doc = JsonDocument.Parse(rawJson);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return (JsonSerializer.Serialize(new { value = doc.RootElement }), fields);
            }

            foreach (JsonProperty prop in doc.RootElement.EnumerateObject())
            {
                string safeCol = DatasetNaming.ToSafeColumnName(prop.Name);
                if (!DatasetNaming.IsSafeIdentifier(safeCol) || DatasetNaming.FixedProvenanceColumns.Contains(safeCol))
                {
                    continue;
                }

                // Avoid duplicate collision within same object if two properties collapse to same snake_case.
                if (fields.ContainsKey(safeCol))
                {
                    continue;
                }

                switch (prop.Value.ValueKind)
                {
                    case JsonValueKind.Object:
                    case JsonValueKind.Array:
                        fields[safeCol] = (prop.Name, "JSONB", prop.Value.GetRawText(), prop.Value.GetRawText());
                        break;
                    case JsonValueKind.Null:
                    case JsonValueKind.Undefined:
                        fields[safeCol] = (prop.Name, "TEXT", null, null);
                        break;
                    case JsonValueKind.String:
                        fields[safeCol] = (prop.Name, "TEXT", prop.Value.GetString(), null);
                        break;
                    case JsonValueKind.True:
                        fields[safeCol] = (prop.Name, "TEXT", "true", null);
                        break;
                    case JsonValueKind.False:
                        fields[safeCol] = (prop.Name, "TEXT", "false", null);
                        break;
                    case JsonValueKind.Number:
                    default:
                        fields[safeCol] = (prop.Name, "TEXT", prop.Value.GetRawText(), null);
                        break;
                }
            }

            return (rawJson, fields);
        }
        catch (JsonException)
        {
            string wrapped = JsonSerializer.Serialize(new { raw = rawJson });
            return (wrapped, fields);
        }
    }

    internal bool IsCached(string tenantId, string schemaId, IEnumerable<string> columnNames)
    {
        if (!_cache.TryGetValue((tenantId, schemaId), out CachedSchemaInfo? info))
        {
            return false;
        }

        using (info.Gate.EnterScope())
        {
            foreach (string col in columnNames)
            {
                if (!info.Columns.ContainsKey(col))
                {
                    return false;
                }
            }
        }

        return true;
    }

    /// <summary>
    /// Ensures the physical table and all required dynamic columns exist for each <c>(tenant, schema)</c>
    /// in <paramref name="rows"/> using a cached lock-free fast path (zero DDL round-trips when already provisioned).
    /// </summary>
    internal async ValueTask EnsureSchemaAndColumnsAsync(
        IReadOnlyList<ExtractedRow> rows,
        CancellationToken ct)
    {
        if (rows.Count == 0)
        {
            return;
        }

        // Group required columns by (tenantId, schemaId).
        Dictionary<(string TenantId, string SchemaId), (string? SpiderId, Dictionary<string, DatasetColumnInfo> Needed)> grouped = [];
        foreach (ExtractedRow row in rows)
        {
            (string TenantId, string SchemaId) key = (row.TenantId, row.SchemaId);
            if (!grouped.TryGetValue(key, out (string? SpiderId, Dictionary<string, DatasetColumnInfo> Needed) entry))
            {
                entry = (row.SpiderId, new Dictionary<string, DatasetColumnInfo>(StringComparer.Ordinal));
                grouped[key] = entry;
            }

            foreach ((string colName, (string srcName, string dataType, _, _)) in row.DynamicFields)
            {
                if (!entry.Needed.ContainsKey(colName))
                {
                    entry.Needed[colName] = new DatasetColumnInfo(colName, srcName, dataType);
                }
            }
        }

        // Hot-path check: skip opening a DDL connection entirely when every table & column is already cached.
        List<((string TenantId, string SchemaId) Key, string? SpiderId, Dictionary<string, DatasetColumnInfo> Needed)> missing = [];
        foreach (((string TenantId, string SchemaId) key, (string? spiderId, Dictionary<string, DatasetColumnInfo> needed)) in grouped)
        {
            if (_cache.TryGetValue(key, out CachedSchemaInfo? cached))
            {
                bool allPresent = true;
                using (cached.Gate.EnterScope())
                {
                    foreach (string col in needed.Keys)
                    {
                        if (!cached.Columns.ContainsKey(col))
                        {
                            allPresent = false;
                            break;
                        }
                    }
                }

                if (allPresent)
                {
                    continue;
                }
            }

            missing.Add((key, spiderId, needed));
        }

        if (missing.Count == 0)
        {
            return;
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        foreach (((string tenantId, string schemaId), string? spiderId, Dictionary<string, DatasetColumnInfo> needed) in missing)
        {
            await EnsureSingleTableLockedAsync(conn, tx, tenantId, schemaId, spiderId, needed, ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    internal async ValueTask UpsertRowsInTransactionAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<ExtractedRow> rows,
        CancellationToken ct)
    {
        if (rows.Count == 0)
        {
            return;
        }

        await using NpgsqlBatch batch = new(conn, tx);
        Dictionary<(string TenantId, string SchemaId), (long Count, long MaxRunId, DateTimeOffset MaxCollected, string? SpiderId)> regUpdates = [];

        foreach (ExtractedRow row in rows)
        {
            if (!_cache.TryGetValue((row.TenantId, row.SchemaId), out CachedSchemaInfo? info))
            {
                continue;
            }

            List<string> colNames =
            [
                "result_id", "tenant_id", "run_id", "task_id", "attempt_epoch",
                "exchange_id", "business_key", "collected_at_utc", "raw_payload",
            ];
            List<string> paramNames =
            [
                "@result_id", "@tenant_id", "@run_id", "@task_id", "@attempt_epoch",
                "@exchange_id", "@business_key", "@collected_at_utc", "@raw_payload",
            ];

            NpgsqlBatchCommand cmd = new();
            cmd.Parameters.AddWithValue("@result_id", row.ResultId);
            cmd.Parameters.AddWithValue("@tenant_id", row.TenantId);
            cmd.Parameters.AddWithValue("@run_id", row.RunId);
            cmd.Parameters.AddWithValue("@task_id", row.TaskId);
            cmd.Parameters.AddWithValue("@attempt_epoch", row.AttemptEpoch);
            cmd.Parameters.Add(new NpgsqlParameter("@exchange_id", NpgsqlDbType.Bigint) { Value = row.ExchangeId.HasValue ? row.ExchangeId.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)row.BusinessKey ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@collected_at_utc", row.CollectedAtUtc.ToUniversalTime());
            cmd.Parameters.Add(new NpgsqlParameter("@raw_payload", NpgsqlDbType.Jsonb) { Value = row.RawPayloadJson });

            int pIdx = 0;
            using (info.Gate.EnterScope())
            {
                foreach ((string colName, (_, _, string? textVal, string? jsonbVal)) in row.DynamicFields)
                {
                    if (!info.Columns.TryGetValue(colName, out DatasetColumnInfo? colMeta) ||
                        !DatasetNaming.IsSafeIdentifier(colName))
                    {
                        continue;
                    }

                    string pName = $"@c{pIdx++}";
                    colNames.Add(colName);
                    paramNames.Add(pName);

                    if (string.Equals(colMeta.DataType, "JSONB", StringComparison.OrdinalIgnoreCase))
                    {
                        string? jsonLiteral = jsonbVal ?? (textVal is null ? null : JsonSerializer.Serialize(textVal));
                        cmd.Parameters.Add(new NpgsqlParameter(pName, NpgsqlDbType.Jsonb) { Value = (object?)jsonLiteral ?? DBNull.Value });
                    }
                    else
                    {
                        cmd.Parameters.Add(new NpgsqlParameter(pName, NpgsqlDbType.Text) { Value = (object?)textVal ?? DBNull.Value });
                    }
                }
            }

            cmd.CommandText = $"""
                INSERT INTO {info.TableName} ({string.Join(", ", colNames)})
                VALUES ({string.Join(", ", paramNames)})
                ON CONFLICT (result_id) DO NOTHING;
                """;
            batch.BatchCommands.Add(cmd);

            (string TenantId, string SchemaId) regKey = (row.TenantId, row.SchemaId);
            if (!regUpdates.TryGetValue(regKey, out var agg))
            {
                agg = (1, row.RunId, row.CollectedAtUtc, row.SpiderId);
            }
            else
            {
                agg = (
                    agg.Count + 1,
                    Math.Max(agg.MaxRunId, row.RunId),
                    row.CollectedAtUtc > agg.MaxCollected ? row.CollectedAtUtc : agg.MaxCollected,
                    agg.SpiderId ?? row.SpiderId);
            }

            regUpdates[regKey] = agg;
        }

        if (batch.BatchCommands.Count > 0)
        {
            await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // Refresh row_count & metadata accurately in runtime.dataset_registry.
        foreach (((string tenantId, string schemaId), var agg) in regUpdates)
        {
            if (!_cache.TryGetValue((tenantId, schemaId), out CachedSchemaInfo? info))
            {
                continue;
            }

            string columnsJson;
            using (info.Gate.EnterScope())
            {
                columnsJson = JsonSerializer.Serialize(info.Columns.Values.OrderBy(static c => c.Name, StringComparer.Ordinal).ToArray(), JsonOptions);
            }

            await using NpgsqlCommand regCmd = new($"""
                INSERT INTO runtime.dataset_registry (
                    tenant_id, schema_id, table_name, spider_id, display_name,
                    columns_json, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
                ) VALUES (
                    @tenant_id, @schema_id, @table_name, @spider_id, @display_name,
                    @columns_json::jsonb,
                    (SELECT COUNT(*) FROM {info.TableName} WHERE tenant_id = @tenant_id),
                    @latest_run_id, @latest_collected_at_utc, clock_timestamp()
                )
                ON CONFLICT (tenant_id, schema_id) DO UPDATE SET
                    spider_id = COALESCE(EXCLUDED.spider_id, runtime.dataset_registry.spider_id),
                    columns_json = EXCLUDED.columns_json,
                    row_count = EXCLUDED.row_count,
                    latest_run_id = GREATEST(COALESCE(runtime.dataset_registry.latest_run_id, 0), COALESCE(EXCLUDED.latest_run_id, 0)),
                    latest_collected_at_utc = GREATEST(COALESCE(runtime.dataset_registry.latest_collected_at_utc, EXCLUDED.latest_collected_at_utc), EXCLUDED.latest_collected_at_utc),
                    updated_at_utc = clock_timestamp();
                """, conn, tx);
            regCmd.Parameters.AddWithValue("@tenant_id", tenantId);
            regCmd.Parameters.AddWithValue("@schema_id", schemaId);
            regCmd.Parameters.AddWithValue("@table_name", info.TableName);
            regCmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = (object?)agg.SpiderId ?? DBNull.Value });
            regCmd.Parameters.AddWithValue("@display_name", DatasetNaming.ToDisplayName(schemaId));
            regCmd.Parameters.AddWithValue("@columns_json", columnsJson);
            regCmd.Parameters.AddWithValue("@latest_run_id", agg.MaxRunId);
            regCmd.Parameters.AddWithValue("@latest_collected_at_utc", agg.MaxCollected.ToUniversalTime());
            await regCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private async ValueTask EnsureSingleTableLockedAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenantId,
        string schemaId,
        string? spiderId,
        Dictionary<string, DatasetColumnInfo> needed,
        CancellationToken ct)
    {
        // Serialize DDL per schema_id across concurrent workers/processes.
        await using (NpgsqlCommand lockCmd = new("SELECT pg_advisory_xact_lock(hashtext('maguire.dataset.' || @schema_id));", conn, tx))
        {
            lockCmd.Parameters.AddWithValue("@schema_id", schemaId);
            _ = await lockCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        }

        string? existingTable = null;
        await using (NpgsqlCommand lookupCmd = new(
            "SELECT table_name FROM runtime.dataset_registry WHERE tenant_id = @tenant_id AND schema_id = @schema_id;",
            conn,
            tx))
        {
            lookupCmd.Parameters.AddWithValue("@tenant_id", tenantId);
            lookupCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? obj = await lookupCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            existingTable = obj is string s ? s : null;
        }

        if (existingTable is null)
        {
            // Reuse same table across tenants when schema_id already registered by another tenant.
            await using NpgsqlCommand sharedCmd = new(
                "SELECT table_name FROM runtime.dataset_registry WHERE schema_id = @schema_id LIMIT 1;",
                conn,
                tx);
            sharedCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? obj = await sharedCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            existingTable = obj is string s ? s : null;
        }

        string tableName;
        string unqualifiedName;
        if (existingTable is not null)
        {
            tableName = existingTable;
            unqualifiedName = existingTable.StartsWith("datasets.", StringComparison.Ordinal)
                ? existingTable["datasets.".Length..]
                : existingTable;
        }
        else
        {
            string baseSlug = DatasetNaming.ToSafeTableSlug(schemaId);
            string candidate = DatasetNaming.ToPostgresTableName(baseSlug);

            await using NpgsqlCommand collisionCmd = new(
                "SELECT 1 FROM runtime.dataset_registry WHERE table_name = @tbl AND schema_id <> @schema_id LIMIT 1;",
                conn,
                tx);
            collisionCmd.Parameters.AddWithValue("@tbl", candidate);
            collisionCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? collided = await collisionCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);

            string slug = collided is not null
                ? DatasetNaming.ToCollisionResolvedSlug(baseSlug, schemaId)
                : baseSlug;
            tableName = DatasetNaming.ToPostgresTableName(slug);
            unqualifiedName = DatasetNaming.ToPostgresUnqualifiedTableName(slug);
        }

        if (!DatasetNaming.IsSafeIdentifier(unqualifiedName))
        {
            throw new InvalidOperationException($"Computed unsafe dataset table identifier '{unqualifiedName}'.");
        }

        // Ensure schema and fixed provenance columns exist.
        string createSql = $"""
            CREATE SCHEMA IF NOT EXISTS datasets;
            CREATE TABLE IF NOT EXISTS {tableName} (
                result_id BIGINT PRIMARY KEY,
                tenant_id TEXT NOT NULL,
                run_id BIGINT NOT NULL,
                task_id BIGINT NOT NULL,
                attempt_epoch BIGINT NOT NULL DEFAULT 1,
                exchange_id BIGINT NULL,
                business_key TEXT NULL,
                collected_at_utc TIMESTAMPTZ NOT NULL,
                raw_payload JSONB NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ix_{unqualifiedName}_tenant_run
                ON {tableName} (tenant_id, run_id);
            CREATE INDEX IF NOT EXISTS ix_{unqualifiedName}_tenant_bk_collected
                ON {tableName} (tenant_id, business_key, collected_at_utc DESC, result_id DESC);
            """;

        await using (NpgsqlCommand createCmd = new(createSql, conn, tx))
        {
            await createCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // Read actual existing columns from information_schema so cache always matches truth (including column types).
        Dictionary<string, DatasetColumnInfo> actualCols = new(StringComparer.Ordinal);
        await using (NpgsqlCommand colsCmd = new("""
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'datasets' AND table_name = @unqual;
            """, conn, tx))
        {
            colsCmd.Parameters.AddWithValue("@unqual", unqualifiedName);
            await using NpgsqlDataReader reader = await colsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string col = reader.GetString(0);
                if (DatasetNaming.FixedProvenanceColumns.Contains(col))
                {
                    continue;
                }

                string pgType = reader.GetString(1);
                string mappedType = string.Equals(pgType, "jsonb", StringComparison.OrdinalIgnoreCase) ? "JSONB" : "TEXT";
                actualCols[col] = new DatasetColumnInfo(col, col, mappedType);
            }
        }

        // Merge source names from existing registry entry if present.
        await using (NpgsqlCommand regColsCmd = new(
            "SELECT columns_json::text FROM runtime.dataset_registry WHERE tenant_id = @tenant_id AND schema_id = @schema_id;",
            conn,
            tx))
        {
            regColsCmd.Parameters.AddWithValue("@tenant_id", tenantId);
            regColsCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? regJsonObj = await regColsCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (regJsonObj is string regJson && !string.IsNullOrWhiteSpace(regJson))
            {
                try
                {
                    DatasetColumnInfo[]? prev = JsonSerializer.Deserialize<DatasetColumnInfo[]>(regJson, JsonOptions);
                    if (prev is not null)
                    {
                        foreach (DatasetColumnInfo p in prev)
                        {
                            if (actualCols.TryGetValue(p.Name, out DatasetColumnInfo? cur))
                            {
                                actualCols[p.Name] = cur with { SourceName = p.SourceName };
                            }
                        }
                    }
                }
                catch (JsonException)
                {
                }
            }
        }

        // Evolve any newly discovered top-level JSON columns.
        foreach ((string colName, DatasetColumnInfo colInfo) in needed)
        {
            if (actualCols.ContainsKey(colName) || !DatasetNaming.IsSafeIdentifier(colName))
            {
                continue;
            }

            string sqlType = string.Equals(colInfo.DataType, "JSONB", StringComparison.OrdinalIgnoreCase) ? "JSONB" : "TEXT";
            await using NpgsqlCommand alterCmd = new(
                $"ALTER TABLE {tableName} ADD COLUMN IF NOT EXISTS {colName} {sqlType};",
                conn,
                tx);
            await alterCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            actualCols[colName] = new DatasetColumnInfo(colName, colInfo.SourceName, sqlType);
        }

        // Ensure registry entry exists so ListDatasets sees it immediately.
        string mergedColumnsJson = JsonSerializer.Serialize(
            actualCols.Values.OrderBy(static c => c.Name, StringComparer.Ordinal).ToArray(),
            JsonOptions);
        await using (NpgsqlCommand regUpsert = new("""
            INSERT INTO runtime.dataset_registry (
                tenant_id, schema_id, table_name, spider_id, display_name, columns_json, row_count, updated_at_utc
            ) VALUES (
                @tenant_id, @schema_id, @table_name, @spider_id, @display_name, @columns_json::jsonb, 0, clock_timestamp()
            )
            ON CONFLICT (tenant_id, schema_id) DO UPDATE SET
                spider_id = COALESCE(EXCLUDED.spider_id, runtime.dataset_registry.spider_id),
                columns_json = EXCLUDED.columns_json,
                updated_at_utc = clock_timestamp();
            """, conn, tx))
        {
            regUpsert.Parameters.AddWithValue("@tenant_id", tenantId);
            regUpsert.Parameters.AddWithValue("@schema_id", schemaId);
            regUpsert.Parameters.AddWithValue("@table_name", tableName);
            regUpsert.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = (object?)spiderId ?? DBNull.Value });
            regUpsert.Parameters.AddWithValue("@display_name", DatasetNaming.ToDisplayName(schemaId));
            regUpsert.Parameters.AddWithValue("@columns_json", mergedColumnsJson);
            await regUpsert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        CachedSchemaInfo cached = new()
        {
            TableName = tableName,
            UnqualifiedName = unqualifiedName,
            Columns = actualCols,
        };
        _cache[(tenantId, schemaId)] = cached;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DatasetRegistryEntry>> ListDatasetsAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default)
    {
        StringBuilder sql = new("""
            SELECT tenant_id, schema_id, table_name, spider_id, display_name,
                   columns_json::text, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
            FROM runtime.dataset_registry
            WHERE 1=1
            """);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new() { Connection = conn };

        if (allowedTenantIds is not null)
        {
            sql.Append(" AND tenant_id = ANY(@allowed_tenants)");
            cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = allowedTenantIds.ToArray(),
            });
        }

        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            sql.Append(" AND tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Trim());
        }

        sql.Append(" ORDER BY schema_id ASC, tenant_id ASC;");
        cmd.CommandText = sql.ToString();

        List<DatasetRegistryEntry> list = [];
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                list.Add(ReadRegistryEntry(reader));
            }
        }

        if (list.Count == 0)
        {
            return list;
        }

        Dictionary<string, (long Total, long Table, long Index)> sizes = await LoadTableSizesAsync(conn, ct).ConfigureAwait(false);
        Dictionary<string, string> spiderToPackage = await LoadSpiderPackageMapAsync(conn, ct).ConfigureAwait(false);

        for (int i = 0; i < list.Count; i++)
        {
            DatasetRegistryEntry entry = list[i];
            sizes.TryGetValue(entry.TableName, out (long Total, long Table, long Index) size);
            string? packageId = entry.SpiderId is not null && spiderToPackage.TryGetValue(entry.SpiderId, out string? pkg)
                ? pkg
                : null;

            list[i] = entry with
            {
                PackageId = packageId,
                TotalSizeBytes = size.Total,
                TableSizeBytes = size.Table,
                IndexSizeBytes = size.Index,
            };
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<DatasetDatabaseInfo> GetDatabaseInfoAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default)
    {
        string databaseName = string.Empty;
        string? serverVersion = null;
        long databaseSizeBytes = 0;

        await using (NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        await using (NpgsqlCommand cmd = new(
            "SELECT current_database(), current_setting('server_version'), COALESCE(pg_database_size(current_database()), 0);",
            conn))
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                databaseName = reader.GetString(0);
                serverVersion = reader.IsDBNull(1) ? null : reader.GetString(1);
                databaseSizeBytes = reader.GetInt64(2);
            }
        }

        IReadOnlyList<DatasetRegistryEntry> datasets = await ListDatasetsAsync(allowedTenantIds, tenantId, ct).ConfigureAwait(false);
        long datasetsTotalSizeBytes = datasets
            .DistinctBy(static d => d.TableName, StringComparer.OrdinalIgnoreCase)
            .Sum(static d => d.TotalSizeBytes);
        int tableCount = datasets
            .Select(static d => d.TableName)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .Count();
        long totalRowCount = datasets.Sum(static d => d.RowCount);

        return new DatasetDatabaseInfo(
            Engine: "PostgreSQL",
            DatabaseName: databaseName,
            SchemaName: "datasets",
            ServerVersion: serverVersion,
            DatabaseSizeBytes: databaseSizeBytes,
            DatasetsTotalSizeBytes: datasetsTotalSizeBytes,
            TableCount: tableCount,
            TotalRowCount: totalRowCount);
    }

    private static async ValueTask<Dictionary<string, (long Total, long Table, long Index)>> LoadTableSizesAsync(
        NpgsqlConnection conn,
        CancellationToken ct)
    {
        Dictionary<string, (long Total, long Table, long Index)> map = new(StringComparer.OrdinalIgnoreCase);
        try
        {
            await using NpgsqlCommand sizeCmd = new("""
                SELECT 'datasets.' || c.relname AS full_name,
                       COALESCE(pg_total_relation_size(c.oid), 0) AS total_size_bytes,
                       COALESCE(pg_relation_size(c.oid), 0) AS table_size_bytes,
                       COALESCE(pg_indexes_size(c.oid), 0) AS index_size_bytes
                FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'datasets'
                  AND c.relkind IN ('r', 'p');
                """, conn);
            await using NpgsqlDataReader reader = await sizeCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                map[reader.GetString(0)] = (reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3));
            }
        }
        catch (PostgresException)
        {
            // Non-fatal: leave size metrics at 0 if catalog stats are inaccessible.
        }

        return map;
    }

    private static async ValueTask<Dictionary<string, string>> LoadSpiderPackageMapAsync(
        NpgsqlConnection conn,
        CancellationToken ct)
    {
        Dictionary<string, string> map = new(StringComparer.OrdinalIgnoreCase);

        // Priority 1: Active/latest production plugin versions from runtime.plugin_version.
        try
        {
            await using NpgsqlCommand pvCmd = new("""
                SELECT package_id, spider_ids_json
                FROM runtime.plugin_version
                WHERE is_dev_session = FALSE
                ORDER BY is_default_active DESC, updated_at DESC;
                """, conn);
            await using NpgsqlDataReader reader = await pvCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string packageId = reader.GetString(0);
                string spiderIdsJson = reader.IsDBNull(1) ? "[]" : reader.GetString(1);
                RegisterSpiderIds(map, packageId, spiderIdsJson);
            }
        }
        catch (PostgresException)
        {
            // Non-fatal if table does not exist or cannot be read.
        }

        // Priority 2: Fallback from latest run metadata for spiders without a plugin_version record.
        try
        {
            await using NpgsqlCommand runCmd = new("""
                SELECT DISTINCT ON (spider_id) spider_id, package_id
                FROM runtime.run
                WHERE spider_id IS NOT NULL AND package_id IS NOT NULL AND package_id <> ''
                ORDER BY spider_id, created_at DESC;
                """, conn);
            await using NpgsqlDataReader reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string spiderId = reader.GetString(0);
                string packageId = reader.GetString(1);
                map.TryAdd(spiderId, packageId);
            }
        }
        catch (PostgresException)
        {
            // Non-fatal fallback.
        }

        return map;
    }

    private static void RegisterSpiderIds(Dictionary<string, string> map, string packageId, string spiderIdsJson)
    {
        if (string.IsNullOrWhiteSpace(packageId) || string.IsNullOrWhiteSpace(spiderIdsJson))
        {
            return;
        }

        try
        {
            string[]? spiderIds = JsonSerializer.Deserialize<string[]>(spiderIdsJson, JsonOptions);
            if (spiderIds is null)
            {
                return;
            }

            foreach (string spiderId in spiderIds)
            {
                if (!string.IsNullOrWhiteSpace(spiderId))
                {
                    map.TryAdd(spiderId.Trim(), packageId);
                }
            }
        }
        catch (JsonException)
        {
        }
    }

    /// <inheritdoc />
    public async ValueTask<DatasetRegistryEntry?> GetDatasetAsync(
        string tenantId,
        string schemaId,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT tenant_id, schema_id, table_name, spider_id, display_name,
                   columns_json::text, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
            FROM runtime.dataset_registry
            WHERE tenant_id = @tenant_id AND schema_id = @schema_id;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId);
        cmd.Parameters.AddWithValue("@schema_id", schemaId);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false)
            ? ReadRegistryEntry(reader)
            : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DatasetRegistryEntry>> FindDatasetsBySchemaAsync(
        string schemaId,
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default)
    {
        StringBuilder sql = new("""
            SELECT tenant_id, schema_id, table_name, spider_id, display_name,
                   columns_json::text, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
            FROM runtime.dataset_registry
            WHERE schema_id = @schema_id
            """);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new() { Connection = conn };
        cmd.Parameters.AddWithValue("@schema_id", schemaId);

        if (allowedTenantIds is not null)
        {
            sql.Append(" AND tenant_id = ANY(@allowed_tenants)");
            cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = allowedTenantIds.ToArray(),
            });
        }

        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            sql.Append(" AND tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Trim());
        }

        sql.Append(" ORDER BY tenant_id ASC;");
        cmd.CommandText = sql.ToString();

        List<DatasetRegistryEntry> list = [];
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                list.Add(ReadRegistryEntry(reader));
            }
        }

        if (list.Count == 0)
        {
            return list;
        }

        Dictionary<string, (long Total, long Table, long Index)> sizes = await LoadTableSizesAsync(conn, ct).ConfigureAwait(false);
        Dictionary<string, string> spiderToPackage = await LoadSpiderPackageMapAsync(conn, ct).ConfigureAwait(false);

        for (int i = 0; i < list.Count; i++)
        {
            DatasetRegistryEntry entry = list[i];
            sizes.TryGetValue(entry.TableName, out (long Total, long Table, long Index) size);
            string? packageId = entry.SpiderId is not null && spiderToPackage.TryGetValue(entry.SpiderId, out string? pkg)
                ? pkg
                : null;

            list[i] = entry with
            {
                PackageId = packageId,
                TotalSizeBytes = size.Total,
                TableSizeBytes = size.Table,
                IndexSizeBytes = size.Index,
            };
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<DatasetRecordPage?> QueryRecordsAsync(
        DatasetRecordQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        DatasetRegistryEntry? entry = await GetDatasetAsync(query.TenantId, query.SchemaId, ct).ConfigureAwait(false);
        if (entry is null)
        {
            return null;
        }

        string unqual = entry.TableName.StartsWith("datasets.", StringComparison.Ordinal)
            ? entry.TableName["datasets.".Length..]
            : entry.TableName;
        if (!DatasetNaming.IsSafeIdentifier(unqual))
        {
            throw new InvalidOperationException($"Unsafe dataset table name '{entry.TableName}'.");
        }

        int limit = Math.Clamp(query.Limit, 1, 500);
        int offset = Math.Max(0, query.Offset);

        (string cteSql, List<NpgsqlParameter> parameters) = BuildQuerySql(entry.TableName, query);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        long totalCount;
        await using (NpgsqlCommand countCmd = new($"{cteSql} SELECT COUNT(*) FROM filtered;", conn))
        {
            foreach (NpgsqlParameter p in parameters)
            {
                countCmd.Parameters.Add(CloneParam(p));
            }

            totalCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
        }

        string[] dynamicColNames = entry.Columns
            .Select(static c => c.Name)
            .Where(DatasetNaming.IsSafeIdentifier)
            .ToArray();

        string dynSelect = dynamicColNames.Length == 0
            ? string.Empty
            : ", " + string.Join(", ", dynamicColNames.Select(static c => $"{c}::text"));

        string dataSql = $"""
            {cteSql}
            SELECT result_id, run_id, task_id, attempt_epoch, exchange_id, business_key, collected_at_utc, raw_payload::text{dynSelect}
            FROM filtered
            ORDER BY collected_at_utc DESC, result_id DESC
            LIMIT @limit OFFSET @offset;
            """;

        List<DatasetRecordItem> items = [];
        await using (NpgsqlCommand dataCmd = new(dataSql, conn))
        {
            foreach (NpgsqlParameter p in parameters)
            {
                dataCmd.Parameters.Add(CloneParam(p));
            }

            dataCmd.Parameters.AddWithValue("@limit", limit);
            dataCmd.Parameters.AddWithValue("@offset", offset);

            await using NpgsqlDataReader reader = await dataCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                items.Add(ReadRecordItem(reader, dynamicColNames, entry.Columns));
            }
        }

        return new DatasetRecordPage(entry.SchemaId, entry.TableName, entry.SpiderId, entry.Columns, totalCount, items);
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<DatasetRecordItem> StreamRecordsAsync(
        DatasetRecordQuery query,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        DatasetRegistryEntry? entry = await GetDatasetAsync(query.TenantId, query.SchemaId, ct).ConfigureAwait(false);
        if (entry is null)
        {
            yield break;
        }

        string unqual = entry.TableName.StartsWith("datasets.", StringComparison.Ordinal)
            ? entry.TableName["datasets.".Length..]
            : entry.TableName;
        if (!DatasetNaming.IsSafeIdentifier(unqual))
        {
            throw new InvalidOperationException($"Unsafe dataset table name '{entry.TableName}'.");
        }

        (string cteSql, List<NpgsqlParameter> parameters) = BuildQuerySql(entry.TableName, query);

        string[] dynamicColNames = entry.Columns
            .Select(static c => c.Name)
            .Where(DatasetNaming.IsSafeIdentifier)
            .ToArray();

        string dynSelect = dynamicColNames.Length == 0
            ? string.Empty
            : ", " + string.Join(", ", dynamicColNames.Select(static c => $"{c}::text"));

        string dataSql = $"""
            {cteSql}
            SELECT result_id, run_id, task_id, attempt_epoch, exchange_id, business_key, collected_at_utc, raw_payload::text{dynSelect}
            FROM filtered
            ORDER BY collected_at_utc DESC, result_id DESC;
            """;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new(dataSql, conn);
        foreach (NpgsqlParameter p in parameters)
        {
            cmd.Parameters.Add(CloneParam(p));
        }

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            yield return ReadRecordItem(reader, dynamicColNames, entry.Columns);
        }
    }

    /// <inheritdoc />
    public async ValueTask<long> BackfillFromResultsAsync(CancellationToken ct = default)
    {
        const int batchSize = 500;
        long lastResultId = 0;
        long totalProcessed = 0;

        while (true)
        {
            List<ExtractedRow> batchRows = [];
            await using (NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
            await using (NpgsqlCommand cmd = new("""
                SELECT r.result_id,
                       COALESCE(rn.tenant_id, 'default') AS tenant_id,
                       COALESCE(r.spider_id, rn.spider_id) AS spider_id,
                       r.schema_id,
                       r.run_id,
                       r.task_id,
                       COALESCE(r.attempt_epoch, 1) AS attempt_epoch,
                       r.primary_exchange_id,
                       r.business_key,
                       r.created_at,
                       r.payload_json
                FROM runtime.result r
                LEFT JOIN runtime.run rn ON rn.run_id = r.run_id
                WHERE r.result_id > @last_id
                ORDER BY r.result_id ASC
                LIMIT @batch_size;
                """, conn))
            {
                cmd.Parameters.AddWithValue("@last_id", lastResultId);
                cmd.Parameters.AddWithValue("@batch_size", batchSize);

                await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    long resultId = reader.GetInt64(0);
                    lastResultId = resultId;
                    string tenantId = reader.GetString(1);
                    string? spiderId = reader.IsDBNull(2) ? null : reader.GetString(2);
                    string schemaId = reader.GetString(3);
                    long runId = reader.GetInt64(4);
                    long taskId = reader.GetInt64(5);
                    long attemptEpoch = reader.GetInt64(6);
                    long? exchangeId = reader.IsDBNull(7) ? null : reader.GetInt64(7);
                    string? businessKey = reader.IsDBNull(8) ? null : reader.GetString(8);
                    DateTimeOffset createdAt = reader.GetFieldValue<DateTimeOffset>(9);
                    byte[] payload = (byte[])reader.GetValue(10);

                    (string rawJson, var fields) = ExtractDynamicFields(payload);
                    batchRows.Add(new ExtractedRow(
                        resultId,
                        tenantId,
                        spiderId,
                        schemaId,
                        runId,
                        taskId,
                        attemptEpoch,
                        exchangeId,
                        businessKey,
                        createdAt,
                        rawJson,
                        fields));
                }
            }

            if (batchRows.Count == 0)
            {
                break;
            }

            await EnsureSchemaAndColumnsAsync(batchRows, ct).ConfigureAwait(false);

            await using (NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
            await using (NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false))
            {
                await UpsertRowsInTransactionAsync(conn, tx, batchRows, ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
            }

            totalProcessed += batchRows.Count;
            if (batchRows.Count < batchSize)
            {
                break;
            }
        }

        return totalProcessed;
    }

    private static (string CteSql, List<NpgsqlParameter> Parameters) BuildQuerySql(string tableName, DatasetRecordQuery query)
    {
        List<NpgsqlParameter> parameters =
        [
            new("@tenant_id", query.TenantId),
        ];

        StringBuilder baseWhere = new("tenant_id = @tenant_id");
        if (query.RunId.HasValue)
        {
            baseWhere.Append(" AND run_id = @run_id");
            parameters.Add(new NpgsqlParameter("@run_id", query.RunId.Value));
        }

        if (!string.IsNullOrWhiteSpace(query.BusinessKey))
        {
            baseWhere.Append(" AND business_key = @business_key");
            parameters.Add(new NpgsqlParameter("@business_key", query.BusinessKey.Trim()));
        }

        StringBuilder outerWhere = new("1=1");
        if (!string.IsNullOrWhiteSpace(query.Query))
        {
            outerWhere.Append(" AND (raw_payload::text ILIKE @q OR COALESCE(business_key, '') ILIKE @q)");
            parameters.Add(new NpgsqlParameter("@q", $"%{query.Query.Trim()}%"));
        }

        string cte = query.LatestOnly
            ? $"""
                WITH deduped AS (
                    SELECT DISTINCT ON (COALESCE(business_key, 'result:' || result_id::text)) *
                    FROM {tableName}
                    WHERE {baseWhere}
                    ORDER BY COALESCE(business_key, 'result:' || result_id::text), collected_at_utc DESC, result_id DESC
                ),
                filtered AS (
                    SELECT * FROM deduped WHERE {outerWhere}
                )
                """
            : $"""
                WITH filtered AS (
                    SELECT * FROM {tableName}
                    WHERE {baseWhere} AND {outerWhere}
                )
                """;

        return (cte, parameters);
    }

    private static DatasetRegistryEntry ReadRegistryEntry(NpgsqlDataReader reader)
    {
        string colsJson = reader.IsDBNull(5) ? "[]" : reader.GetString(5);
        DatasetColumnInfo[] cols;
        try
        {
            cols = JsonSerializer.Deserialize<DatasetColumnInfo[]>(colsJson, JsonOptions) ?? [];
        }
        catch (JsonException)
        {
            cols = [];
        }

        return new DatasetRegistryEntry(
            TenantId: reader.GetString(0),
            SchemaId: reader.GetString(1),
            TableName: reader.GetString(2),
            SpiderId: reader.IsDBNull(3) ? null : reader.GetString(3),
            DisplayName: reader.GetString(4),
            Columns: cols,
            RowCount: reader.GetInt64(6),
            LatestRunId: reader.IsDBNull(7) ? null : reader.GetInt64(7),
            LatestCollectedAtUtc: reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8),
            UpdatedAtUtc: reader.GetFieldValue<DateTimeOffset>(9));
    }

    private static DatasetRecordItem ReadRecordItem(
        NpgsqlDataReader reader,
        string[] dynamicColNames,
        IReadOnlyList<DatasetColumnInfo> columnsMeta)
    {
        Dictionary<string, object?> fields = new(dynamicColNames.Length, StringComparer.Ordinal);
        for (int i = 0; i < dynamicColNames.Length; i++)
        {
            int ord = 8 + i;
            if (reader.IsDBNull(ord))
            {
                fields[dynamicColNames[i]] = null;
                continue;
            }

            string raw = reader.GetString(ord);
            string colType = i < columnsMeta.Count ? columnsMeta[i].DataType : "TEXT";
            if (string.Equals(colType, "JSONB", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    using JsonDocument doc = JsonDocument.Parse(raw);
                    fields[dynamicColNames[i]] = doc.RootElement.Clone();
                    continue;
                }
                catch (JsonException)
                {
                }
            }

            fields[dynamicColNames[i]] = raw;
        }

        return new DatasetRecordItem(
            ResultId: reader.GetInt64(0),
            RunId: reader.GetInt64(1),
            TaskId: reader.GetInt64(2),
            AttemptEpoch: reader.GetInt64(3),
            ExchangeId: reader.IsDBNull(4) ? null : reader.GetInt64(4),
            BusinessKey: reader.IsDBNull(5) ? null : reader.GetString(5),
            CollectedAtUtc: reader.GetFieldValue<DateTimeOffset>(6),
            Fields: fields,
            RawPayloadJson: reader.GetString(7));
    }

    private static NpgsqlParameter CloneParam(NpgsqlParameter source) =>
        new(source.ParameterName, source.NpgsqlDbType) { Value = source.Value };

    /// <inheritdoc />
    public async ValueTask ApplyCommentsAsync(
        string tableName,
        string? tableComment,
        IReadOnlyDictionary<string, string>? columnComments,
        CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(tableName))
        {
            return;
        }

        string trimmedTable = tableName.Trim();
        string unqual = trimmedTable.StartsWith("datasets.", StringComparison.OrdinalIgnoreCase)
            ? trimmedTable["datasets.".Length..]
            : trimmedTable;
        if (!DatasetNaming.IsSafeIdentifier(unqual))
        {
            return;
        }

        string qualifiedTable = $"datasets.{unqual}";
        bool hasTableComment = !string.IsNullOrWhiteSpace(tableComment);
        List<(string ColumnName, string Comment)> validColumnComments = [];
        if (columnComments is { Count: > 0 })
        {
            foreach ((string col, string comment) in columnComments.OrderBy(static kv => kv.Key, StringComparer.Ordinal))
            {
                if (!string.IsNullOrWhiteSpace(comment) && DatasetNaming.IsSafeIdentifier(col))
                {
                    validColumnComments.Add((col, comment.Trim()));
                }
            }
        }

        if (!hasTableComment && validColumnComments.Count == 0)
        {
            return;
        }

        StringBuilder fingerprintBuilder = new(256);
        fingerprintBuilder.Append(tableComment?.Trim() ?? string.Empty).Append('\n');
        foreach ((string col, string comment) in validColumnComments)
        {
            fingerprintBuilder.Append(col).Append('=').Append(comment).Append('\n');
        }

        string hash = DatasetNaming.ComputeShortHash(fingerprintBuilder.ToString(), 16);
        if (_appliedCommentHashes.TryGetValue(qualifiedTable, out string? prevHash) &&
            string.Equals(prevHash, hash, StringComparison.Ordinal))
        {
            return;
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        if (hasTableComment)
        {
            string sql = $"COMMENT ON TABLE {qualifiedTable} IS {EscapeSqlLiteral(tableComment!.Trim())};";
            try
            {
                await using NpgsqlCommand cmd = new(sql, conn);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            catch (PostgresException ex) when (ex.SqlState is "42P01")
            {
                // Table does not exist yet.
                return;
            }
        }

        if (validColumnComments.Count > 0)
        {
            HashSet<string> existingColumns = new(StringComparer.Ordinal);
            await using (NpgsqlCommand colsCmd = new("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'datasets' AND table_name = @unqual;
                """, conn))
            {
                colsCmd.Parameters.AddWithValue("@unqual", unqual);
                await using NpgsqlDataReader reader = await colsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existingColumns.Add(reader.GetString(0));
                }
            }

            foreach ((string col, string comment) in validColumnComments)
            {
                if (!existingColumns.Contains(col))
                {
                    continue;
                }

                string sql = $"COMMENT ON COLUMN {qualifiedTable}.{col} IS {EscapeSqlLiteral(comment)};";
                try
                {
                    await using NpgsqlCommand cmd = new(sql, conn);
                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
                catch (PostgresException ex) when (ex.SqlState is "42P01" or "42703")
                {
                    // Ignore missing table/column during concurrent schema evolution.
                }
            }
        }

        _appliedCommentHashes[qualifiedTable] = hash;
    }

    private static string EscapeSqlLiteral(string value)
    {
        string sanitized = value.Replace("\0", string.Empty, StringComparison.Ordinal);
        return "'" + sanitized.Replace("'", "''", StringComparison.Ordinal) + "'";
    }
}
