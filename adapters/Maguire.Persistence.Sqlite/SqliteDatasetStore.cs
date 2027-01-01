using System.Collections.Concurrent;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Per-schema physical dataset table manager and query store for SQLite (<c>dataset_*</c>
/// + <c>runtime_dataset_registry</c>, Schema V13).
/// </summary>
public sealed class SqliteDatasetStore : IDatasetStore
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly string _connectionString;
    private readonly ConcurrentDictionary<(string TenantId, string SchemaId), CachedSchemaInfo> _cache = new();

    /// <summary>
    /// Initializes a new <see cref="SqliteDatasetStore"/>.
    /// </summary>
    public SqliteDatasetStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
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
        IReadOnlyDictionary<string, (string SourceName, string DataType, string? TextValue)> DynamicFields);

    internal sealed class CachedSchemaInfo
    {
        public required string TableName { get; init; }
        public required Dictionary<string, DatasetColumnInfo> Columns { get; init; }
        public readonly Lock Gate = new();
    }

    internal static (string RawJson, Dictionary<string, (string SourceName, string DataType, string? TextValue)> Fields)
        ExtractDynamicFields(ReadOnlyMemory<byte> payloadUtf8Json)
    {
        Dictionary<string, (string SourceName, string DataType, string? TextValue)> fields =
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
                if (!DatasetNaming.IsSafeIdentifier(safeCol) ||
                    DatasetNaming.FixedProvenanceColumns.Contains(safeCol) ||
                    fields.ContainsKey(safeCol))
                {
                    continue;
                }

                switch (prop.Value.ValueKind)
                {
                    case JsonValueKind.Object:
                    case JsonValueKind.Array:
                        fields[safeCol] = (prop.Name, "JSON", prop.Value.GetRawText());
                        break;
                    case JsonValueKind.Null:
                    case JsonValueKind.Undefined:
                        fields[safeCol] = (prop.Name, "TEXT", null);
                        break;
                    case JsonValueKind.String:
                        fields[safeCol] = (prop.Name, "TEXT", prop.Value.GetString());
                        break;
                    case JsonValueKind.True:
                        fields[safeCol] = (prop.Name, "TEXT", "true");
                        break;
                    case JsonValueKind.False:
                        fields[safeCol] = (prop.Name, "TEXT", "false");
                        break;
                    default:
                        fields[safeCol] = (prop.Name, "TEXT", prop.Value.GetRawText());
                        break;
                }
            }

            return (rawJson, fields);
        }
        catch (JsonException)
        {
            return (JsonSerializer.Serialize(new { raw = rawJson }), fields);
        }
    }

    internal async ValueTask UpsertRowsInTransactionAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        IReadOnlyList<ExtractedRow> rows,
        CancellationToken ct,
        List<Action>? onCommitted = null)
    {
        if (rows.Count == 0)
        {
            return;
        }

        // Group required columns per (tenantId, schemaId) and ensure physical tables/columns exist.
        Dictionary<(string TenantId, string SchemaId), (string? SpiderId, Dictionary<string, DatasetColumnInfo> Needed)> grouped = [];
        foreach (ExtractedRow row in rows)
        {
            (string TenantId, string SchemaId) key = (row.TenantId, row.SchemaId);
            if (!grouped.TryGetValue(key, out var entry))
            {
                entry = (row.SpiderId, new Dictionary<string, DatasetColumnInfo>(StringComparer.Ordinal));
                grouped[key] = entry;
            }

            foreach ((string colName, (string srcName, string dataType, _)) in row.DynamicFields)
            {
                if (!entry.Needed.ContainsKey(colName))
                {
                    entry.Needed[colName] = new DatasetColumnInfo(colName, srcName, dataType);
                }
            }
        }

        Dictionary<(string TenantId, string SchemaId), CachedSchemaInfo> txSchemas = [];
        foreach (((string tenantId, string schemaId), (string? spiderId, Dictionary<string, DatasetColumnInfo> needed)) in grouped)
        {
            CachedSchemaInfo schemaInfo = await EnsureTableAndColumnsAsync(conn, tx, tenantId, schemaId, spiderId, needed, ct, onCommitted).ConfigureAwait(false);
            txSchemas[(tenantId, schemaId)] = schemaInfo;
        }

        Dictionary<(string TenantId, string SchemaId), (long MaxRunId, DateTimeOffset MaxCollected, string? SpiderId)> regUpdates = [];

        foreach (ExtractedRow row in rows)
        {
            if (!txSchemas.TryGetValue((row.TenantId, row.SchemaId), out CachedSchemaInfo? info) &&
                !_cache.TryGetValue((row.TenantId, row.SchemaId), out info))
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

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.Parameters.AddWithValue("@result_id", row.ResultId);
            cmd.Parameters.AddWithValue("@tenant_id", row.TenantId);
            cmd.Parameters.AddWithValue("@run_id", row.RunId);
            cmd.Parameters.AddWithValue("@task_id", row.TaskId);
            cmd.Parameters.AddWithValue("@attempt_epoch", row.AttemptEpoch);
            cmd.Parameters.AddWithValue("@exchange_id", row.ExchangeId.HasValue ? row.ExchangeId.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@business_key", (object?)row.BusinessKey ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@collected_at_utc", FormatUtc(row.CollectedAtUtc));
            cmd.Parameters.AddWithValue("@raw_payload", row.RawPayloadJson);

            int pIdx = 0;
            using (info.Gate.EnterScope())
            {
                foreach ((string colName, (_, _, string? textVal)) in row.DynamicFields)
                {
                    if (!info.Columns.ContainsKey(colName) || !DatasetNaming.IsSafeIdentifier(colName))
                    {
                        continue;
                    }

                    string pName = $"@c{pIdx++}";
                    colNames.Add(colName);
                    paramNames.Add(pName);
                    cmd.Parameters.AddWithValue(pName, (object?)textVal ?? DBNull.Value);
                }
            }

            cmd.CommandText = $"""
                INSERT INTO {info.TableName} ({string.Join(", ", colNames)})
                VALUES ({string.Join(", ", paramNames)})
                ON CONFLICT (result_id) DO NOTHING;
                """;
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            (string TenantId, string SchemaId) regKey = (row.TenantId, row.SchemaId);
            if (!regUpdates.TryGetValue(regKey, out var agg))
            {
                agg = (row.RunId, row.CollectedAtUtc, row.SpiderId);
            }
            else
            {
                agg = (
                    Math.Max(agg.MaxRunId, row.RunId),
                    row.CollectedAtUtc > agg.MaxCollected ? row.CollectedAtUtc : agg.MaxCollected,
                    agg.SpiderId ?? row.SpiderId);
            }

            regUpdates[regKey] = agg;
        }

        string nowIso = FormatUtc(DateTimeOffset.UtcNow);
        foreach (((string tenantId, string schemaId), var agg) in regUpdates)
        {
            if (!txSchemas.TryGetValue((tenantId, schemaId), out CachedSchemaInfo? info) &&
                !_cache.TryGetValue((tenantId, schemaId), out info))
            {
                continue;
            }

            string columnsJson;
            using (info.Gate.EnterScope())
            {
                columnsJson = JsonSerializer.Serialize(info.Columns.Values.OrderBy(static c => c.Name, StringComparer.Ordinal).ToArray(), JsonOptions);
            }

            await using SqliteCommand regCmd = conn.CreateCommand();
            regCmd.Transaction = tx;
            regCmd.CommandText = $"""
                INSERT INTO runtime_dataset_registry (
                    tenant_id, schema_id, table_name, spider_id, display_name,
                    columns_json, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
                ) VALUES (
                    @tenant_id, @schema_id, @table_name, @spider_id, @display_name,
                    @columns_json,
                    (SELECT COUNT(*) FROM {info.TableName} WHERE tenant_id = @tenant_id),
                    @latest_run_id, @latest_collected_at_utc, @updated_at_utc
                )
                ON CONFLICT (tenant_id, schema_id) DO UPDATE SET
                    spider_id = COALESCE(excluded.spider_id, runtime_dataset_registry.spider_id),
                    columns_json = excluded.columns_json,
                    row_count = excluded.row_count,
                    latest_run_id = MAX(COALESCE(runtime_dataset_registry.latest_run_id, 0), COALESCE(excluded.latest_run_id, 0)),
                    latest_collected_at_utc = MAX(COALESCE(runtime_dataset_registry.latest_collected_at_utc, ''), excluded.latest_collected_at_utc),
                    updated_at_utc = excluded.updated_at_utc;
                """;
            regCmd.Parameters.AddWithValue("@tenant_id", tenantId);
            regCmd.Parameters.AddWithValue("@schema_id", schemaId);
            regCmd.Parameters.AddWithValue("@table_name", info.TableName);
            regCmd.Parameters.AddWithValue("@spider_id", (object?)agg.SpiderId ?? DBNull.Value);
            regCmd.Parameters.AddWithValue("@display_name", DatasetNaming.ToDisplayName(schemaId));
            regCmd.Parameters.AddWithValue("@columns_json", columnsJson);
            regCmd.Parameters.AddWithValue("@latest_run_id", agg.MaxRunId);
            regCmd.Parameters.AddWithValue("@latest_collected_at_utc", FormatUtc(agg.MaxCollected));
            regCmd.Parameters.AddWithValue("@updated_at_utc", nowIso);
            await regCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private async ValueTask<CachedSchemaInfo> EnsureTableAndColumnsAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string tenantId,
        string schemaId,
        string? spiderId,
        Dictionary<string, DatasetColumnInfo> needed,
        CancellationToken ct,
        List<Action>? onCommitted)
    {
        if (_cache.TryGetValue((tenantId, schemaId), out CachedSchemaInfo? existing))
        {
            bool allPresent = true;
            using (existing.Gate.EnterScope())
            {
                foreach (string col in needed.Keys)
                {
                    if (!existing.Columns.ContainsKey(col))
                    {
                        allPresent = false;
                        break;
                    }
                }
            }

            if (allPresent)
            {
                return existing;
            }
        }

        string? tableName = null;
        await using (SqliteCommand lookupCmd = conn.CreateCommand())
        {
            lookupCmd.Transaction = tx;
            lookupCmd.CommandText = "SELECT table_name FROM runtime_dataset_registry WHERE schema_id = @schema_id LIMIT 1;";
            lookupCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? obj = await lookupCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            tableName = obj is string s ? s : null;
        }

        if (tableName is null)
        {
            string baseSlug = DatasetNaming.ToSafeTableSlug(schemaId);
            string candidate = DatasetNaming.ToSqliteTableName(baseSlug);

            await using SqliteCommand colCmd = conn.CreateCommand();
            colCmd.Transaction = tx;
            colCmd.CommandText = "SELECT 1 FROM runtime_dataset_registry WHERE table_name = @tbl AND schema_id <> @schema_id LIMIT 1;";
            colCmd.Parameters.AddWithValue("@tbl", candidate);
            colCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? collided = await colCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);

            string slug = collided is not null
                ? DatasetNaming.ToCollisionResolvedSlug(baseSlug, schemaId)
                : baseSlug;
            tableName = DatasetNaming.ToSqliteTableName(slug);
        }

        if (!DatasetNaming.IsSafeIdentifier(tableName))
        {
            throw new InvalidOperationException($"Computed unsafe SQLite dataset table identifier '{tableName}'.");
        }

        await using (SqliteCommand createCmd = conn.CreateCommand())
        {
            createCmd.Transaction = tx;
            createCmd.CommandText = $"""
                CREATE TABLE IF NOT EXISTS {tableName} (
                    result_id INTEGER PRIMARY KEY,
                    tenant_id TEXT NOT NULL,
                    run_id INTEGER NOT NULL,
                    task_id INTEGER NOT NULL,
                    attempt_epoch INTEGER NOT NULL DEFAULT 1,
                    exchange_id INTEGER NULL,
                    business_key TEXT NULL,
                    collected_at_utc TEXT NOT NULL,
                    raw_payload TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_{tableName}_tenant_run
                    ON {tableName} (tenant_id, run_id);
                CREATE INDEX IF NOT EXISTS ix_{tableName}_tenant_bk_collected
                    ON {tableName} (tenant_id, business_key, collected_at_utc DESC, result_id DESC);
                """;
            await createCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        Dictionary<string, DatasetColumnInfo> actualCols = new(StringComparer.Ordinal);
        await using (SqliteCommand infoCmd = conn.CreateCommand())
        {
            infoCmd.Transaction = tx;
            infoCmd.CommandText = $"PRAGMA table_info({tableName});";
            await using SqliteDataReader reader = await infoCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string col = reader.GetString(1);
                if (!DatasetNaming.FixedProvenanceColumns.Contains(col))
                {
                    actualCols[col] = new DatasetColumnInfo(col, col, "TEXT");
                }
            }
        }

        // Preserve source names & JSON classification from registry.
        await using (SqliteCommand regColsCmd = conn.CreateCommand())
        {
            regColsCmd.Transaction = tx;
            regColsCmd.CommandText = "SELECT columns_json FROM runtime_dataset_registry WHERE tenant_id = @tenant_id AND schema_id = @schema_id;";
            regColsCmd.Parameters.AddWithValue("@tenant_id", tenantId);
            regColsCmd.Parameters.AddWithValue("@schema_id", schemaId);
            object? obj = await regColsCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (obj is string json && !string.IsNullOrWhiteSpace(json))
            {
                try
                {
                    DatasetColumnInfo[]? prev = JsonSerializer.Deserialize<DatasetColumnInfo[]>(json, JsonOptions);
                    if (prev is not null)
                    {
                        foreach (DatasetColumnInfo p in prev)
                        {
                            if (actualCols.ContainsKey(p.Name))
                            {
                                actualCols[p.Name] = p;
                            }
                        }
                    }
                }
                catch (JsonException)
                {
                }
            }
        }

        foreach ((string colName, DatasetColumnInfo colInfo) in needed)
        {
            if (actualCols.ContainsKey(colName) || !DatasetNaming.IsSafeIdentifier(colName))
            {
                continue;
            }

            await using SqliteCommand alterCmd = conn.CreateCommand();
            alterCmd.Transaction = tx;
            alterCmd.CommandText = $"ALTER TABLE {tableName} ADD COLUMN {colName} TEXT NULL;";
            await alterCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            actualCols[colName] = colInfo;
        }

        string mergedColsJson = JsonSerializer.Serialize(
            actualCols.Values.OrderBy(static c => c.Name, StringComparer.Ordinal).ToArray(),
            JsonOptions);
        await using (SqliteCommand regUpsert = conn.CreateCommand())
        {
            regUpsert.Transaction = tx;
            regUpsert.CommandText = """
                INSERT INTO runtime_dataset_registry (
                    tenant_id, schema_id, table_name, spider_id, display_name, columns_json, row_count, updated_at_utc
                ) VALUES (
                    @tenant_id, @schema_id, @table_name, @spider_id, @display_name, @columns_json, 0, @now
                )
                ON CONFLICT (tenant_id, schema_id) DO UPDATE SET
                    spider_id = COALESCE(excluded.spider_id, runtime_dataset_registry.spider_id),
                    columns_json = excluded.columns_json,
                    updated_at_utc = excluded.updated_at_utc;
                """;
            regUpsert.Parameters.AddWithValue("@tenant_id", tenantId);
            regUpsert.Parameters.AddWithValue("@schema_id", schemaId);
            regUpsert.Parameters.AddWithValue("@table_name", tableName);
            regUpsert.Parameters.AddWithValue("@spider_id", (object?)spiderId ?? DBNull.Value);
            regUpsert.Parameters.AddWithValue("@display_name", DatasetNaming.ToDisplayName(schemaId));
            regUpsert.Parameters.AddWithValue("@columns_json", mergedColsJson);
            regUpsert.Parameters.AddWithValue("@now", FormatUtc(DateTimeOffset.UtcNow));
            await regUpsert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        CachedSchemaInfo schemaInfo = new()
        {
            TableName = tableName,
            Columns = actualCols,
        };
        // Publish SQLite DDL cache ONLY after the enclosing transaction commits (SQLite DDL is transactional;
        // caching before CommitAsync leaves phantom table entries if a mid-transaction crash rolls back).
        if (onCommitted is not null)
        {
            (string TenantId, string SchemaId) cacheKey = (tenantId, schemaId);
            onCommitted.Add(() => _cache[cacheKey] = schemaInfo);
        }
        else
        {
            _cache[(tenantId, schemaId)] = schemaInfo;
        }

        return schemaInfo;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DatasetRegistryEntry>> ListDatasetsAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        string? tenantId = null,
        CancellationToken ct = default)
    {
        if (allowedTenantIds is { Count: 0 })
        {
            return Array.Empty<DatasetRegistryEntry>();
        }

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();

        StringBuilder sql = new("""
            SELECT tenant_id, schema_id, table_name, spider_id, display_name,
                   columns_json, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
            FROM runtime_dataset_registry
            WHERE 1=1
            """);
        AppendTenantFilter(sql, cmd, allowedTenantIds);
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            sql.Append(" AND tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Trim());
        }

        sql.Append(" ORDER BY schema_id ASC, tenant_id ASC;");
        cmd.CommandText = sql.ToString();

        List<DatasetRegistryEntry> list = [];
        await using (SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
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

        Dictionary<string, (long Total, long Table, long Index)> sizes = await LoadTableSizesAsync(conn, list, ct).ConfigureAwait(false);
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
        string databaseName = ResolveDatabaseName(_connectionString);
        string? serverVersion = null;
        long databaseSizeBytes = 0;

        await using (SqliteConnection conn = new(_connectionString))
        {
            await conn.OpenAsync(ct).ConfigureAwait(false);
            await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);

            await using (SqliteCommand verCmd = conn.CreateCommand())
            {
                verCmd.CommandText = "SELECT sqlite_version();";
                serverVersion = (await verCmd.ExecuteScalarAsync(ct).ConfigureAwait(false)) as string;
            }

            long pageCount = 0;
            long pageSize = 0;
            await using (SqliteCommand pcCmd = conn.CreateCommand())
            {
                pcCmd.CommandText = "PRAGMA page_count;";
                pageCount = Convert.ToInt64(await pcCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
            }

            await using (SqliteCommand psCmd = conn.CreateCommand())
            {
                psCmd.CommandText = "PRAGMA page_size;";
                pageSize = Convert.ToInt64(await psCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
            }

            databaseSizeBytes = Math.Max(0, pageCount * pageSize);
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
            Engine: "SQLite",
            DatabaseName: databaseName,
            SchemaName: "main",
            ServerVersion: serverVersion,
            DatabaseSizeBytes: databaseSizeBytes,
            DatasetsTotalSizeBytes: datasetsTotalSizeBytes,
            TableCount: tableCount,
            TotalRowCount: totalRowCount);
    }

    private static string ResolveDatabaseName(string connectionString)
    {
        try
        {
            SqliteConnectionStringBuilder csb = new(connectionString);
            if (csb.Mode == SqliteOpenMode.Memory || string.Equals(csb.DataSource, ":memory:", StringComparison.OrdinalIgnoreCase))
            {
                return ":memory:";
            }

            string fileName = Path.GetFileName(csb.DataSource);
            return string.IsNullOrWhiteSpace(fileName) ? csb.DataSource : fileName;
        }
        catch (ArgumentException)
        {
            return "sqlite";
        }
    }

    private static async ValueTask<Dictionary<string, (long Total, long Table, long Index)>> LoadTableSizesAsync(
        SqliteConnection conn,
        IReadOnlyList<DatasetRegistryEntry> entries,
        CancellationToken ct)
    {
        Dictionary<string, (long Total, long Table, long Index)> map = new(StringComparer.OrdinalIgnoreCase);

        // Attempt SQLite dbstat virtual table first for accurate page-level table + index sizes.
        try
        {
            Dictionary<string, string> indexToTable = new(StringComparer.OrdinalIgnoreCase);
            await using (SqliteCommand idxCmd = conn.CreateCommand())
            {
                idxCmd.CommandText = "SELECT name, tbl_name FROM sqlite_master WHERE type = 'index' AND tbl_name LIKE 'dataset_%';";
                await using SqliteDataReader idxReader = await idxCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await idxReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    if (!idxReader.IsDBNull(0) && !idxReader.IsDBNull(1))
                    {
                        indexToTable[idxReader.GetString(0)] = idxReader.GetString(1);
                    }
                }
            }

            Dictionary<string, long> tableBytes = new(StringComparer.OrdinalIgnoreCase);
            Dictionary<string, long> indexBytes = new(StringComparer.OrdinalIgnoreCase);
            await using (SqliteCommand statCmd = conn.CreateCommand())
            {
                statCmd.CommandText = "SELECT name, SUM(pgsize) FROM dbstat GROUP BY name;";
                await using SqliteDataReader statReader = await statCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await statReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    string name = statReader.GetString(0);
                    long bytes = statReader.IsDBNull(1) ? 0L : statReader.GetInt64(1);
                    if (name.StartsWith("dataset_", StringComparison.OrdinalIgnoreCase))
                    {
                        tableBytes[name] = bytes;
                    }
                    else if (indexToTable.TryGetValue(name, out string? tblName))
                    {
                        indexBytes[tblName] = indexBytes.GetValueOrDefault(tblName) + bytes;
                    }
                }
            }

            foreach (string tableName in entries.Select(static e => e.TableName).Distinct(StringComparer.OrdinalIgnoreCase))
            {
                long t = tableBytes.GetValueOrDefault(tableName);
                long ix = indexBytes.GetValueOrDefault(tableName);
                map[tableName] = (t + ix, t, ix);
            }

            return map;
        }
        catch (SqliteException)
        {
            // Fallback when dbstat is unavailable: sum raw_payload byte length per dataset table.
        }

        foreach (string tableName in entries.Select(static e => e.TableName).Distinct(StringComparer.OrdinalIgnoreCase))
        {
            if (!DatasetNaming.IsSafeIdentifier(tableName))
            {
                continue;
            }

            try
            {
                await using SqliteCommand sumCmd = conn.CreateCommand();
                sumCmd.CommandText = $"SELECT COALESCE(SUM(LENGTH(CAST(raw_payload AS BLOB))), 0) FROM {tableName};";
                long bytes = Convert.ToInt64(await sumCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
                map[tableName] = (bytes, bytes, 0L);
            }
            catch (SqliteException)
            {
                map[tableName] = (0L, 0L, 0L);
            }
        }

        return map;
    }

    private static async ValueTask<Dictionary<string, string>> LoadSpiderPackageMapAsync(
        SqliteConnection conn,
        CancellationToken ct)
    {
        Dictionary<string, string> map = new(StringComparer.OrdinalIgnoreCase);

        try
        {
            await using SqliteCommand pvCmd = conn.CreateCommand();
            pvCmd.CommandText = """
                SELECT package_id, spider_ids_json
                FROM runtime_plugin_version
                WHERE is_dev_session = 0
                ORDER BY is_default_active DESC, updated_at_utc DESC;
                """;
            await using SqliteDataReader reader = await pvCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string packageId = reader.GetString(0);
                string spiderIdsJson = reader.IsDBNull(1) ? "[]" : reader.GetString(1);
                RegisterSpiderIds(map, packageId, spiderIdsJson);
            }
        }
        catch (SqliteException)
        {
            // Non-fatal if table does not exist.
        }

        try
        {
            await using SqliteCommand runCmd = conn.CreateCommand();
            runCmd.CommandText = """
                SELECT spider_id, package_id
                FROM runtime_run
                WHERE spider_id IS NOT NULL AND package_id IS NOT NULL AND package_id <> ''
                ORDER BY created_at_utc DESC;
                """;
            await using SqliteDataReader reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string spiderId = reader.GetString(0);
                string packageId = reader.GetString(1);
                map.TryAdd(spiderId, packageId);
            }
        }
        catch (SqliteException)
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
        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT tenant_id, schema_id, table_name, spider_id, display_name,
                   columns_json, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
            FROM runtime_dataset_registry
            WHERE tenant_id = @tenant_id AND schema_id = @schema_id;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId);
        cmd.Parameters.AddWithValue("@schema_id", schemaId);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        if (allowedTenantIds is { Count: 0 })
        {
            return Array.Empty<DatasetRegistryEntry>();
        }

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();

        StringBuilder sql = new("""
            SELECT tenant_id, schema_id, table_name, spider_id, display_name,
                   columns_json, row_count, latest_run_id, latest_collected_at_utc, updated_at_utc
            FROM runtime_dataset_registry
            WHERE schema_id = @schema_id
            """);
        cmd.Parameters.AddWithValue("@schema_id", schemaId);
        AppendTenantFilter(sql, cmd, allowedTenantIds);
        if (!string.IsNullOrWhiteSpace(tenantId))
        {
            sql.Append(" AND tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Trim());
        }

        sql.Append(" ORDER BY tenant_id ASC;");
        cmd.CommandText = sql.ToString();

        List<DatasetRegistryEntry> list = [];
        await using (SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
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

        Dictionary<string, (long Total, long Table, long Index)> sizes = await LoadTableSizesAsync(conn, list, ct).ConfigureAwait(false);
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

        if (!DatasetNaming.IsSafeIdentifier(entry.TableName))
        {
            throw new InvalidOperationException($"Unsafe SQLite dataset table name '{entry.TableName}'.");
        }

        int limit = Math.Clamp(query.Limit, 1, 500);
        int offset = Math.Max(0, query.Offset);

        (string cteSql, List<(string Name, object Value)> parameters) = BuildQuerySql(entry.TableName, query);

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);

        long totalCount;
        await using (SqliteCommand countCmd = conn.CreateCommand())
        {
            countCmd.CommandText = $"{cteSql} SELECT COUNT(*) FROM filtered;";
            foreach ((string name, object val) in parameters)
            {
                countCmd.Parameters.AddWithValue(name, val);
            }

            totalCount = Convert.ToInt64(await countCmd.ExecuteScalarAsync(ct).ConfigureAwait(false) ?? 0L);
        }

        string[] dynamicColNames = entry.Columns
            .Select(static c => c.Name)
            .Where(DatasetNaming.IsSafeIdentifier)
            .ToArray();
        string dynSelect = dynamicColNames.Length == 0
            ? string.Empty
            : ", " + string.Join(", ", dynamicColNames);

        List<DatasetRecordItem> items = [];
        await using (SqliteCommand dataCmd = conn.CreateCommand())
        {
            dataCmd.CommandText = $"""
                {cteSql}
                SELECT result_id, run_id, task_id, attempt_epoch, exchange_id, business_key, collected_at_utc, raw_payload{dynSelect}
                FROM filtered
                ORDER BY collected_at_utc DESC, result_id DESC
                LIMIT @limit OFFSET @offset;
                """;
            foreach ((string name, object val) in parameters)
            {
                dataCmd.Parameters.AddWithValue(name, val);
            }

            dataCmd.Parameters.AddWithValue("@limit", limit);
            dataCmd.Parameters.AddWithValue("@offset", offset);

            await using SqliteDataReader reader = await dataCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        if (!DatasetNaming.IsSafeIdentifier(entry.TableName))
        {
            throw new InvalidOperationException($"Unsafe SQLite dataset table name '{entry.TableName}'.");
        }

        (string cteSql, List<(string Name, object Value)> parameters) = BuildQuerySql(entry.TableName, query);
        string[] dynamicColNames = entry.Columns
            .Select(static c => c.Name)
            .Where(DatasetNaming.IsSafeIdentifier)
            .ToArray();
        string dynSelect = dynamicColNames.Length == 0
            ? string.Empty
            : ", " + string.Join(", ", dynamicColNames);

        await using SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            {cteSql}
            SELECT result_id, run_id, task_id, attempt_epoch, exchange_id, business_key, collected_at_utc, raw_payload{dynSelect}
            FROM filtered
            ORDER BY collected_at_utc DESC, result_id DESC;
            """;
        foreach ((string name, object val) in parameters)
        {
            cmd.Parameters.AddWithValue(name, val);
        }

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            await using (SqliteConnection conn = new(_connectionString))
            {
                await conn.OpenAsync(ct).ConfigureAwait(false);
                await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
                await using SqliteCommand cmd = conn.CreateCommand();
                cmd.CommandText = """
                    SELECT r.result_id,
                           COALESCE(rn.tenant_id, 'default') AS tenant_id,
                           COALESCE(r.spider_id, rn.spider_id) AS spider_id,
                           r.schema_id,
                           r.run_id,
                           r.task_id,
                           COALESCE(r.attempt_epoch, 1) AS attempt_epoch,
                           r.primary_exchange_id,
                           r.business_key,
                           r.created_at_utc,
                           r.payload_json
                    FROM runtime_result r
                    LEFT JOIN runtime_run rn ON rn.run_id = r.run_id
                    WHERE r.result_id > @last_id
                    ORDER BY r.result_id ASC
                    LIMIT @batch_size;
                    """;
                cmd.Parameters.AddWithValue("@last_id", lastResultId);
                cmd.Parameters.AddWithValue("@batch_size", batchSize);

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                    DateTimeOffset createdAt = ParseUtc(reader.GetString(9));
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

            List<Action> postCommit = [];
            await using (SqliteConnection writeConn = new(_connectionString))
            {
                await writeConn.OpenAsync(ct).ConfigureAwait(false);
                await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(writeConn, ct).ConfigureAwait(false);
                await using SqliteTransaction tx = (SqliteTransaction)await writeConn.BeginTransactionAsync(ct).ConfigureAwait(false);
                await UpsertRowsInTransactionAsync(writeConn, tx, batchRows, ct, postCommit).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
            }

            foreach (Action action in postCommit)
            {
                action();
            }

            totalProcessed += batchRows.Count;
            if (batchRows.Count < batchSize)
            {
                break;
            }
        }

        return totalProcessed;
    }

    private static (string CteSql, List<(string Name, object Value)> Parameters) BuildQuerySql(
        string tableName,
        DatasetRecordQuery query)
    {
        List<(string Name, object Value)> parameters =
        [
            ("@tenant_id", query.TenantId),
        ];

        StringBuilder baseWhere = new("tenant_id = @tenant_id");
        if (query.RunId.HasValue)
        {
            baseWhere.Append(" AND run_id = @run_id");
            parameters.Add(("@run_id", query.RunId.Value));
        }

        if (!string.IsNullOrWhiteSpace(query.BusinessKey))
        {
            baseWhere.Append(" AND business_key = @business_key");
            parameters.Add(("@business_key", query.BusinessKey.Trim()));
        }

        StringBuilder outerWhere = new("1=1");
        if (!string.IsNullOrWhiteSpace(query.Query))
        {
            outerWhere.Append(" AND (LOWER(raw_payload) LIKE LOWER(@q) OR LOWER(COALESCE(business_key, '')) LIKE LOWER(@q))");
            parameters.Add(("@q", $"%{query.Query.Trim()}%"));
        }

        string cte = query.LatestOnly
            ? $"""
                WITH ranked AS (
                    SELECT *,
                           ROW_NUMBER() OVER (
                               PARTITION BY COALESCE(business_key, 'result:' || CAST(result_id AS TEXT))
                               ORDER BY collected_at_utc DESC, result_id DESC
                           ) AS _rn
                    FROM {tableName}
                    WHERE {baseWhere}
                ),
                filtered AS (
                    SELECT * FROM ranked WHERE _rn = 1 AND {outerWhere}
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

    private static DatasetRegistryEntry ReadRegistryEntry(SqliteDataReader reader)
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
            LatestCollectedAtUtc: reader.IsDBNull(8) ? null : ParseUtc(reader.GetString(8)),
            UpdatedAtUtc: ParseUtc(reader.GetString(9)));
    }

    private static DatasetRecordItem ReadRecordItem(
        SqliteDataReader reader,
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
            if (string.Equals(colType, "JSON", StringComparison.OrdinalIgnoreCase) ||
                string.Equals(colType, "JSONB", StringComparison.OrdinalIgnoreCase))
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
            CollectedAtUtc: ParseUtc(reader.GetString(6)),
            Fields: fields,
            RawPayloadJson: reader.GetString(7));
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
