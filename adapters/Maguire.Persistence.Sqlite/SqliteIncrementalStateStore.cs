using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// SQLite WAL implementation of <see cref="IIncrementalStateStore"/>
/// managing Layer 2 scoped HTTP validators and Layer 4 conditional entity state/history/outbox updates
/// (<c>TECHNICAL-SPEC.md</c> §11.1, <c>P16</c>).
/// </summary>
public sealed class SqliteIncrementalStateStore : IIncrementalStateStore, IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteIncrementalStateStore"/>.
    /// </summary>
    public SqliteIncrementalStateStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = connectionString;
    }

    /// <summary>
    /// Applies idempotent Schema V4 WAL migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask<HttpValidatorEntry?> GetHttpValidatorAsync(
        HttpValidatorCacheKey key,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT etag, last_modified_at_utc, content_sha256, cached_payload_json, business_hash, updated_at_utc
            FROM runtime_http_validator_cache
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND authorization_scope = @auth_scope
              AND representation_key = @rep_key
              AND vary_signature = @vary_sig
              AND parser_schema_version = @schema_ver;
            """;
        BindValidatorKey(cmd, key);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new HttpValidatorEntry(
            key,
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : ParseIso(reader.GetString(1)),
            reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            ParseIso(reader.GetString(5)));
    }

    /// <inheritdoc />
    public async ValueTask UpsertHttpValidatorAsync(
        HttpValidatorEntry entry,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entry);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT INTO runtime_http_validator_cache (
                    tenant_id, source_id, authorization_scope, representation_key, vary_signature, parser_schema_version,
                    etag, last_modified_at_utc, content_sha256, cached_payload_json, business_hash, updated_at_utc)
                VALUES (
                    @tenant_id, @source_id, @auth_scope, @rep_key, @vary_sig, @schema_ver,
                    @etag, @last_modified_at, @content_sha256, @cached_payload_json, @business_hash, @updated_at)
                ON CONFLICT (tenant_id, source_id, authorization_scope, representation_key, vary_signature, parser_schema_version)
                DO UPDATE SET
                    etag = excluded.etag,
                    last_modified_at_utc = excluded.last_modified_at_utc,
                    content_sha256 = excluded.content_sha256,
                    cached_payload_json = excluded.cached_payload_json,
                    business_hash = excluded.business_hash,
                    updated_at_utc = excluded.updated_at_utc;
                """;
            BindValidatorKey(cmd, entry.Key);
            cmd.Parameters.AddWithValue("@etag", (object?)entry.ETag ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@last_modified_at", entry.LastModifiedUtc.HasValue ? FormatIso(entry.LastModifiedUtc.Value) : DBNull.Value);
            cmd.Parameters.AddWithValue("@content_sha256", entry.ContentSha256);
            cmd.Parameters.AddWithValue("@cached_payload_json", entry.CachedPayloadUtf8Json.HasValue ? entry.CachedPayloadUtf8Json.Value.ToArray() : DBNull.Value);
            cmd.Parameters.AddWithValue("@business_hash", (object?)entry.BusinessHash ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@updated_at", FormatIso(entry.UpdatedAtUtc));
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<EntityUpsertOutcome> UpsertEntityStateAsync(
        EntityUpsertRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        DateTimeOffset checkedAt = request.CheckedAtUtc.ToUniversalTime();
        string checkedIso = FormatIso(checkedAt);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            long existingVersion = 0;
            string? existingHash = null;
            DateTimeOffset existingChangedAt = checkedAt;

            await using (SqliteCommand selectCmd = conn.CreateCommand())
            {
                selectCmd.Transaction = tx;
                selectCmd.CommandText = """
                    SELECT entity_version, business_hash, last_changed_at_utc
                    FROM runtime_entity_state
                    WHERE tenant_id = @tenant_id
                      AND source_id = @source_id
                      AND entity_type = @entity_type
                      AND entity_key = @entity_key;
                    """;
                selectCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                selectCmd.Parameters.AddWithValue("@source_id", request.SourceId);
                selectCmd.Parameters.AddWithValue("@entity_type", request.EntityType);
                selectCmd.Parameters.AddWithValue("@entity_key", request.EntityKey);

                await using SqliteDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existingVersion = reader.GetInt64(0);
                    existingHash = reader.GetString(1);
                    existingChangedAt = ParseIso(reader.GetString(2));
                }
            }

            if (existingHash is not null && string.Equals(existingHash, request.BusinessHash, StringComparison.Ordinal))
            {
                await using SqliteCommand touchCmd = conn.CreateCommand();
                touchCmd.Transaction = tx;
                touchCmd.CommandText = """
                    UPDATE runtime_entity_state
                    SET last_checked_at_utc = @checked_at
                    WHERE tenant_id = @tenant_id
                      AND source_id = @source_id
                      AND entity_type = @entity_type
                      AND entity_key = @entity_key;
                    """;
                touchCmd.Parameters.AddWithValue("@checked_at", checkedIso);
                touchCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                touchCmd.Parameters.AddWithValue("@source_id", request.SourceId);
                touchCmd.Parameters.AddWithValue("@entity_type", request.EntityType);
                touchCmd.Parameters.AddWithValue("@entity_key", request.EntityKey);
                await touchCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new EntityUpsertOutcome(
                    Changed: false,
                    existingVersion,
                    existingHash,
                    EmittedEvent: false,
                    checkedAt,
                    existingChangedAt);
            }

            long nextVersion = existingVersion + 1;
            byte[] payloadBytes = request.CanonicalPayloadUtf8Json.ToArray();

            await using (SqliteCommand upsertCmd = conn.CreateCommand())
            {
                upsertCmd.Transaction = tx;
                upsertCmd.CommandText = """
                    INSERT INTO runtime_entity_state (
                        tenant_id, source_id, entity_type, entity_key,
                        entity_version, business_hash, parser_schema_version, payload_json,
                        last_checked_at_utc, last_changed_at_utc)
                    VALUES (
                        @tenant_id, @source_id, @entity_type, @entity_key,
                        @ver, @hash, @schema_ver, @payload,
                        @checked_at, @checked_at)
                    ON CONFLICT (tenant_id, source_id, entity_type, entity_key)
                    DO UPDATE SET
                        entity_version = excluded.entity_version,
                        business_hash = excluded.business_hash,
                        parser_schema_version = excluded.parser_schema_version,
                        payload_json = excluded.payload_json,
                        last_checked_at_utc = excluded.last_checked_at_utc,
                        last_changed_at_utc = excluded.last_changed_at_utc;
                    """;
                upsertCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                upsertCmd.Parameters.AddWithValue("@source_id", request.SourceId);
                upsertCmd.Parameters.AddWithValue("@entity_type", request.EntityType);
                upsertCmd.Parameters.AddWithValue("@entity_key", request.EntityKey);
                upsertCmd.Parameters.AddWithValue("@ver", nextVersion);
                upsertCmd.Parameters.AddWithValue("@hash", request.BusinessHash);
                upsertCmd.Parameters.AddWithValue("@schema_ver", request.ParserSchemaVersion);
                upsertCmd.Parameters.AddWithValue("@payload", payloadBytes);
                upsertCmd.Parameters.AddWithValue("@checked_at", checkedIso);
                await upsertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand histCmd = conn.CreateCommand())
            {
                histCmd.Transaction = tx;
                histCmd.CommandText = """
                    INSERT INTO runtime_entity_history (
                        tenant_id, source_id, entity_type, entity_key,
                        entity_version, business_hash, parser_schema_version, payload_json,
                        run_id, task_id, changed_at_utc)
                    VALUES (
                        @tenant_id, @source_id, @entity_type, @entity_key,
                        @ver, @hash, @schema_ver, @payload,
                        @run_id, @task_id, @changed_at);
                    """;
                histCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                histCmd.Parameters.AddWithValue("@source_id", request.SourceId);
                histCmd.Parameters.AddWithValue("@entity_type", request.EntityType);
                histCmd.Parameters.AddWithValue("@entity_key", request.EntityKey);
                histCmd.Parameters.AddWithValue("@ver", nextVersion);
                histCmd.Parameters.AddWithValue("@hash", request.BusinessHash);
                histCmd.Parameters.AddWithValue("@schema_ver", request.ParserSchemaVersion);
                histCmd.Parameters.AddWithValue("@payload", payloadBytes);
                histCmd.Parameters.AddWithValue("@run_id", request.RunId.Value);
                histCmd.Parameters.AddWithValue("@task_id", request.TaskId.Value);
                histCmd.Parameters.AddWithValue("@changed_at", checkedIso);
                await histCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            byte[] eventPayload = JsonSerializer.SerializeToUtf8Bytes(new
            {
                tenantId = request.TenantId.Value,
                sourceId = request.SourceId,
                entityType = request.EntityType,
                entityKey = request.EntityKey,
                entityVersion = nextVersion,
                businessHash = request.BusinessHash,
                parserSchemaVersion = request.ParserSchemaVersion,
                runId = request.RunId.Value,
                taskId = request.TaskId.Value,
                changedAtUtc = checkedAt,
            });

            await using (SqliteCommand outboxCmd = conn.CreateCommand())
            {
                outboxCmd.Transaction = tx;
                outboxCmd.CommandText = """
                    INSERT INTO events_outbox (
                        event_id, run_id, task_id, tenant_id, event_type, payload_json, delivery_state, attempts, available_at_utc, created_at_utc)
                    VALUES (
                        @event_id, @run_id, @task_id, @tenant_id, 'entity.changed', @payload, 0, 0, @now, @now)
                    ON CONFLICT (event_id) DO NOTHING;
                    """;
                outboxCmd.Parameters.AddWithValue("@event_id", request.EventId.Value);
                outboxCmd.Parameters.AddWithValue("@run_id", request.RunId.Value);
                outboxCmd.Parameters.AddWithValue("@task_id", request.TaskId.Value);
                outboxCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                outboxCmd.Parameters.AddWithValue("@payload", eventPayload);
                outboxCmd.Parameters.AddWithValue("@now", checkedIso);
                await outboxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new EntityUpsertOutcome(
                Changed: true,
                nextVersion,
                request.BusinessHash,
                EmittedEvent: true,
                checkedAt,
                checkedAt);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<EntityStateRecord?> GetEntityStateAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT entity_version, business_hash, parser_schema_version, payload_json, last_checked_at_utc, last_changed_at_utc
            FROM runtime_entity_state
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND entity_type = @entity_type
              AND entity_key = @entity_key;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", sourceId);
        cmd.Parameters.AddWithValue("@entity_type", entityType);
        cmd.Parameters.AddWithValue("@entity_key", entityKey);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new EntityStateRecord(
            tenantId,
            sourceId,
            entityType,
            entityKey,
            reader.GetInt64(0),
            reader.GetString(1),
            reader.GetInt32(2),
            reader.GetFieldValue<byte[]>(3),
            ParseIso(reader.GetString(4)),
            ParseIso(reader.GetString(5)));
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<EntityHistoryRecord>> GetEntityHistoryAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT history_id, entity_version, business_hash, parser_schema_version, payload_json, run_id, task_id, changed_at_utc
            FROM runtime_entity_history
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND entity_type = @entity_type
              AND entity_key = @entity_key
            ORDER BY entity_version ASC;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", sourceId);
        cmd.Parameters.AddWithValue("@entity_type", entityType);
        cmd.Parameters.AddWithValue("@entity_key", entityKey);

        List<EntityHistoryRecord> history = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            history.Add(new EntityHistoryRecord(
                reader.GetInt64(0),
                tenantId,
                sourceId,
                entityType,
                entityKey,
                reader.GetInt64(1),
                reader.GetString(2),
                reader.GetInt32(3),
                reader.GetFieldValue<byte[]>(4),
                new RunId(reader.GetInt64(5)),
                new GlobalTaskId(reader.GetInt64(6)),
                ParseIso(reader.GetString(7))));
        }

        return history;
    }

    private async ValueTask<SqliteConnection> OpenConfiguredConnectionAsync(CancellationToken ct)
    {
        SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqliteCommand pragma = conn.CreateCommand();
        pragma.CommandText = "PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;";
        await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return conn;
    }

    private static void BindValidatorKey(SqliteCommand cmd, HttpValidatorCacheKey key)
    {
        cmd.Parameters.AddWithValue("@tenant_id", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", key.SourceId);
        cmd.Parameters.AddWithValue("@auth_scope", key.AuthorizationScope);
        cmd.Parameters.AddWithValue("@rep_key", key.RepresentationKey);
        cmd.Parameters.AddWithValue("@vary_sig", key.VarySignature);
        cmd.Parameters.AddWithValue("@schema_ver", key.ParserSchemaVersion);
    }

    private static string FormatIso(DateTimeOffset dto) => dto.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string raw) => DateTimeOffset.Parse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        if (!_disposed)
        {
            _disposed = true;
            _writeGate.Dispose();
            SqliteConnection.ClearAllPools();
        }

        return ValueTask.CompletedTask;
    }
}
