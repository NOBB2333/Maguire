using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL 16 implementation of <see cref="IIncrementalStateStore"/>
/// managing Layer 2 scoped HTTP validators and Layer 4 conditional entity state/history/outbox updates
/// (<c>TECHNICAL-SPEC.md</c> §11.1, <c>P16</c>).
/// </summary>
public sealed class PostgresIncrementalStateStore : IIncrementalStateStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresIncrementalStateStore"/>.
    /// </summary>
    public PostgresIncrementalStateStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresIncrementalStateStore"/> wrapping an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresIncrementalStateStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
    }

    /// <summary>
    /// Applies idempotent Schema V4 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask<HttpValidatorEntry?> GetHttpValidatorAsync(
        HttpValidatorCacheKey key,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT etag, last_modified_at, content_sha256, cached_payload_json, business_hash, updated_at
            FROM runtime.http_validator_cache
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND authorization_scope = @auth_scope
              AND representation_key = @rep_key
              AND vary_signature = @vary_sig
              AND parser_schema_version = @schema_ver;
            """, conn);
        BindValidatorKey(cmd, key);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new HttpValidatorEntry(
            key,
            reader.IsDBNull(0) ? null : reader.GetString(0),
            reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTimeOffset>(1),
            reader.GetString(2),
            reader.IsDBNull(3) ? null : reader.GetFieldValue<byte[]>(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.GetFieldValue<DateTimeOffset>(5));
    }

    /// <inheritdoc />
    public async ValueTask UpsertHttpValidatorAsync(
        HttpValidatorEntry entry,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entry);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.http_validator_cache (
                tenant_id, source_id, authorization_scope, representation_key, vary_signature, parser_schema_version,
                etag, last_modified_at, content_sha256, cached_payload_json, business_hash, updated_at)
            VALUES (
                @tenant_id, @source_id, @auth_scope, @rep_key, @vary_sig, @schema_ver,
                @etag, @last_modified_at, @content_sha256, @cached_payload_json, @business_hash, @updated_at)
            ON CONFLICT (tenant_id, source_id, authorization_scope, representation_key, vary_signature, parser_schema_version)
            DO UPDATE SET
                etag = EXCLUDED.etag,
                last_modified_at = EXCLUDED.last_modified_at,
                content_sha256 = EXCLUDED.content_sha256,
                cached_payload_json = EXCLUDED.cached_payload_json,
                business_hash = EXCLUDED.business_hash,
                updated_at = EXCLUDED.updated_at;
            """, conn);
        BindValidatorKey(cmd, entry.Key);
        cmd.Parameters.Add(new NpgsqlParameter("@etag", NpgsqlDbType.Text) { Value = (object?)entry.ETag ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@last_modified_at", NpgsqlDbType.TimestampTz)
        {
            Value = entry.LastModifiedUtc.HasValue ? entry.LastModifiedUtc.Value.ToUniversalTime() : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@content_sha256", entry.ContentSha256);
        cmd.Parameters.Add(new NpgsqlParameter("@cached_payload_json", NpgsqlDbType.Bytea)
        {
            Value = entry.CachedPayloadUtf8Json.HasValue ? entry.CachedPayloadUtf8Json.Value.ToArray() : DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@business_hash", NpgsqlDbType.Text) { Value = (object?)entry.BusinessHash ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@updated_at", entry.UpdatedAtUtc.ToUniversalTime());
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<EntityUpsertOutcome> UpsertEntityStateAsync(
        EntityUpsertRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        DateTimeOffset checkedAt = request.CheckedAtUtc.ToUniversalTime();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        long existingVersion = 0;
        string? existingHash = null;
        DateTimeOffset existingChangedAt = checkedAt;

        await using (NpgsqlCommand selectCmd = new("""
            SELECT entity_version, business_hash, last_changed_at
            FROM runtime.entity_state
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND entity_type = @entity_type
              AND entity_key = @entity_key
            FOR UPDATE;
            """, conn, tx))
        {
            selectCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            selectCmd.Parameters.AddWithValue("@source_id", request.SourceId);
            selectCmd.Parameters.AddWithValue("@entity_type", request.EntityType);
            selectCmd.Parameters.AddWithValue("@entity_key", request.EntityKey);

            await using NpgsqlDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                existingVersion = reader.GetInt64(0);
                existingHash = reader.GetString(1);
                existingChangedAt = reader.GetFieldValue<DateTimeOffset>(2);
            }
        }

        if (existingHash is not null && string.Equals(existingHash, request.BusinessHash, StringComparison.Ordinal))
        {
            await using NpgsqlCommand touchCmd = new("""
                UPDATE runtime.entity_state
                SET last_checked_at = @checked_at
                WHERE tenant_id = @tenant_id
                  AND source_id = @source_id
                  AND entity_type = @entity_type
                  AND entity_key = @entity_key;
                """, conn, tx);
            touchCmd.Parameters.AddWithValue("@checked_at", checkedAt);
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

        await using (NpgsqlCommand upsertCmd = new("""
            INSERT INTO runtime.entity_state (
                tenant_id, source_id, entity_type, entity_key,
                entity_version, business_hash, parser_schema_version, payload_json,
                last_checked_at, last_changed_at)
            VALUES (
                @tenant_id, @source_id, @entity_type, @entity_key,
                @ver, @hash, @schema_ver, @payload,
                @checked_at, @checked_at)
            ON CONFLICT (tenant_id, source_id, entity_type, entity_key)
            DO UPDATE SET
                entity_version = EXCLUDED.entity_version,
                business_hash = EXCLUDED.business_hash,
                parser_schema_version = EXCLUDED.parser_schema_version,
                payload_json = EXCLUDED.payload_json,
                last_checked_at = EXCLUDED.last_checked_at,
                last_changed_at = EXCLUDED.last_changed_at;
            """, conn, tx))
        {
            upsertCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            upsertCmd.Parameters.AddWithValue("@source_id", request.SourceId);
            upsertCmd.Parameters.AddWithValue("@entity_type", request.EntityType);
            upsertCmd.Parameters.AddWithValue("@entity_key", request.EntityKey);
            upsertCmd.Parameters.AddWithValue("@ver", nextVersion);
            upsertCmd.Parameters.AddWithValue("@hash", request.BusinessHash);
            upsertCmd.Parameters.AddWithValue("@schema_ver", request.ParserSchemaVersion);
            upsertCmd.Parameters.AddWithValue("@payload", payloadBytes);
            upsertCmd.Parameters.AddWithValue("@checked_at", checkedAt);
            await upsertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand histCmd = new("""
            INSERT INTO runtime.entity_history (
                tenant_id, source_id, entity_type, entity_key,
                entity_version, business_hash, parser_schema_version, payload_json,
                run_id, task_id, changed_at)
            VALUES (
                @tenant_id, @source_id, @entity_type, @entity_key,
                @ver, @hash, @schema_ver, @payload,
                @run_id, @task_id, @changed_at);
            """, conn, tx))
        {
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
            histCmd.Parameters.AddWithValue("@changed_at", checkedAt);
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

        await using (NpgsqlCommand outboxCmd = new("""
            INSERT INTO events.outbox (
                event_id, run_id, task_id, tenant_id, event_type, payload_json, delivery_state, attempts, available_at, created_at)
            VALUES (
                @event_id, @run_id, @task_id, @tenant_id, 'entity.changed', @payload, 0, 0, @now, @now)
            ON CONFLICT (event_id) DO NOTHING;
            """, conn, tx))
        {
            outboxCmd.Parameters.AddWithValue("@event_id", request.EventId.Value);
            outboxCmd.Parameters.AddWithValue("@run_id", request.RunId.Value);
            outboxCmd.Parameters.AddWithValue("@task_id", request.TaskId.Value);
            outboxCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            outboxCmd.Parameters.AddWithValue("@payload", eventPayload);
            outboxCmd.Parameters.AddWithValue("@now", checkedAt);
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

    /// <inheritdoc />
    public async ValueTask<EntityStateRecord?> GetEntityStateAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT entity_version, business_hash, parser_schema_version, payload_json, last_checked_at, last_changed_at
            FROM runtime.entity_state
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND entity_type = @entity_type
              AND entity_key = @entity_key;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", sourceId);
        cmd.Parameters.AddWithValue("@entity_type", entityType);
        cmd.Parameters.AddWithValue("@entity_key", entityKey);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            reader.GetFieldValue<DateTimeOffset>(4),
            reader.GetFieldValue<DateTimeOffset>(5));
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<EntityHistoryRecord>> GetEntityHistoryAsync(
        TenantId tenantId,
        string sourceId,
        string entityType,
        string entityKey,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT history_id, entity_version, business_hash, parser_schema_version, payload_json, run_id, task_id, changed_at
            FROM runtime.entity_history
            WHERE tenant_id = @tenant_id
              AND source_id = @source_id
              AND entity_type = @entity_type
              AND entity_key = @entity_key
            ORDER BY entity_version ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", sourceId);
        cmd.Parameters.AddWithValue("@entity_type", entityType);
        cmd.Parameters.AddWithValue("@entity_key", entityKey);

        List<EntityHistoryRecord> history = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                reader.GetFieldValue<DateTimeOffset>(7)));
        }

        return history;
    }

    private static void BindValidatorKey(NpgsqlCommand cmd, HttpValidatorCacheKey key)
    {
        cmd.Parameters.AddWithValue("@tenant_id", key.TenantId.Value);
        cmd.Parameters.AddWithValue("@source_id", key.SourceId);
        cmd.Parameters.AddWithValue("@auth_scope", key.AuthorizationScope);
        cmd.Parameters.AddWithValue("@rep_key", key.RepresentationKey);
        cmd.Parameters.AddWithValue("@vary_sig", key.VarySignature);
        cmd.Parameters.AddWithValue("@schema_ver", key.ParserSchemaVersion);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }
}
