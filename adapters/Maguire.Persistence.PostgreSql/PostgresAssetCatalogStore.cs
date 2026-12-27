using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// PostgreSQL implementation of <see cref="IAssetCatalogStore"/> persisting tenant-scoped CAS objects,
/// task asset references, and durable range-resume checkpoints in <c>assets.*</c> (<c>TECHNICAL-SPEC.md</c> §11.2, §12.5.2, <c>R09</c>).
/// </summary>
public sealed class PostgresAssetCatalogStore : IAssetCatalogStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresAssetCatalogStore"/> creating an owned <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresAssetCatalogStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresAssetCatalogStore"/> wrapping an externally managed <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresAssetCatalogStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
    }

    /// <summary>
    /// Applies idempotent Schema V3 DDL migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at
            FROM assets.object
            WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@digest", digest.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new AssetObjectRecord(
            new TenantId(reader.GetString(0)),
            new AssetId(reader.GetString(1)),
            reader.GetString(2),
            reader.GetString(3),
            reader.GetString(4),
            reader.GetInt64(5),
            reader.IsDBNull(6) ? null : reader.GetString(6),
            reader.GetFieldValue<DateTimeOffset>(7));
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(
        AssetCommitRequest request,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(request);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand objCmd = new("""
            INSERT INTO assets.object (
                tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at)
            VALUES (
                @tenant_id, @digest, @store_id, @bucket, @object_key, @length_bytes, @content_type, clock_timestamp())
            ON CONFLICT (tenant_id, sha256_digest) DO NOTHING;
            """, conn, tx))
        {
            objCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            objCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
            objCmd.Parameters.AddWithValue("@store_id", request.StoreId);
            objCmd.Parameters.AddWithValue("@bucket", request.Bucket);
            objCmd.Parameters.AddWithValue("@object_key", request.ObjectKey);
            objCmd.Parameters.AddWithValue("@length_bytes", request.LengthBytes);
            objCmd.Parameters.AddWithValue("@content_type", (object?)request.ContentType ?? DBNull.Value);
            await objCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand refCmd = new("""
            INSERT INTO assets.reference (
                tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope, etag,
                business_key, file_name, idempotency_key, created_at)
            VALUES (
                @tenant_id, @run_id, @task_id, @digest, @source_uri, @auth_scope, @etag,
                @business_key, @file_name, @idempotency_key, clock_timestamp())
            ON CONFLICT (tenant_id, run_id, idempotency_key)
                WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL
                DO NOTHING;
            """, conn, tx))
        {
            refCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            refCmd.Parameters.AddWithValue("@run_id", request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value);
            refCmd.Parameters.AddWithValue("@task_id", request.TaskId.HasValue ? request.TaskId.Value.Value : DBNull.Value);
            refCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
            refCmd.Parameters.AddWithValue("@source_uri", request.SourceUri);
            refCmd.Parameters.AddWithValue("@auth_scope", request.AuthorizationScope);
            refCmd.Parameters.AddWithValue("@etag", (object?)request.ETag ?? DBNull.Value);
            refCmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(request.BusinessKey) ? DBNull.Value : request.BusinessKey.Trim() });
            refCmd.Parameters.Add(new NpgsqlParameter("@file_name", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(request.FileName) ? DBNull.Value : request.FileName.Trim() });
            refCmd.Parameters.Add(new NpgsqlParameter("@idempotency_key", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(request.IdempotencyKey) ? DBNull.Value : request.IdempotencyKey.Trim() });
            await refCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        AssetObjectRecord committed;
        await using (NpgsqlCommand readCmd = new("""
            SELECT tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at
            FROM assets.object
            WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
            """, conn, tx))
        {
            readCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            readCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
            await using NpgsqlDataReader reader = await readCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await reader.ReadAsync(ct).ConfigureAwait(false);
            committed = new AssetObjectRecord(
                new TenantId(reader.GetString(0)),
                new AssetId(reader.GetString(1)),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.GetFieldValue<DateTimeOffset>(7));
            await reader.CloseAsync().ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return committed;
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> TryAddReferenceToExistingObjectAsync(
        AssetCommitRequest request,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(request);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        AssetObjectRecord? existing;
        await using (NpgsqlCommand readCmd = new("""
            SELECT tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at
            FROM assets.object
            WHERE tenant_id = @tenant_id AND sha256_digest = @digest
            FOR KEY SHARE;
            """, conn, tx))
        {
            readCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            readCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
            await using NpgsqlDataReader reader = await readCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                await reader.CloseAsync().ConfigureAwait(false);
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            existing = new AssetObjectRecord(
                new TenantId(reader.GetString(0)),
                new AssetId(reader.GetString(1)),
                reader.GetString(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt64(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.GetFieldValue<DateTimeOffset>(7));
            await reader.CloseAsync().ConfigureAwait(false);
        }

        await using (NpgsqlCommand refCmd = new("""
            INSERT INTO assets.reference (
                tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope, etag,
                business_key, file_name, idempotency_key, created_at)
            VALUES (
                @tenant_id, @run_id, @task_id, @digest, @source_uri, @auth_scope, @etag,
                @business_key, @file_name, @idempotency_key, clock_timestamp())
            ON CONFLICT (tenant_id, run_id, idempotency_key)
                WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL
                DO NOTHING;
            """, conn, tx))
        {
            refCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            refCmd.Parameters.AddWithValue("@run_id", request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value);
            refCmd.Parameters.AddWithValue("@task_id", request.TaskId.HasValue ? request.TaskId.Value.Value : DBNull.Value);
            refCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
            refCmd.Parameters.AddWithValue("@source_uri", request.SourceUri);
            refCmd.Parameters.AddWithValue("@auth_scope", request.AuthorizationScope);
            refCmd.Parameters.AddWithValue("@etag", (object?)request.ETag ?? DBNull.Value);
            refCmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(request.BusinessKey) ? DBNull.Value : request.BusinessKey.Trim() });
            refCmd.Parameters.Add(new NpgsqlParameter("@file_name", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(request.FileName) ? DBNull.Value : request.FileName.Trim() });
            refCmd.Parameters.Add(new NpgsqlParameter("@idempotency_key", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(request.IdempotencyKey) ? DBNull.Value : request.IdempotencyKey.Trim() });
            await refCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return existing;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(
        TenantId tenantId,
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT reference_id, tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope, etag, created_at
            FROM assets.reference
            WHERE tenant_id = @tenant_id AND task_id = @task_id
            ORDER BY reference_id ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        List<AssetReferenceRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new AssetReferenceRecord(
                reader.GetInt64(0),
                new TenantId(reader.GetString(1)),
                reader.IsDBNull(2) ? null : new RunId(reader.GetInt64(2)),
                reader.IsDBNull(3) ? null : new GlobalTaskId(reader.GetInt64(3)),
                new AssetId(reader.GetString(4)),
                reader.GetString(5),
                reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.GetFieldValue<DateTimeOffset>(8)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<int> CountObjectReferencesAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT COUNT(*)
            FROM assets.reference
            WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@digest", digest.Value);

        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt32(scalar);
    }

    /// <inheritdoc />
    public async ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT asset_key, tenant_id, source_uri, authorization_scope, strong_etag,
                   total_length, flushed_bytes, partial_chunk_hashes_json, updated_at, version
            FROM assets.download_checkpoint
            WHERE tenant_id = @tenant_id AND asset_key = @asset_key;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@asset_key", assetKey.Trim());

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        string[] hashes = JsonSerializer.Deserialize<string[]>(reader.GetString(7)) ?? [];
        return new AssetDownloadCheckpoint(
            reader.GetString(0),
            new TenantId(reader.GetString(1)),
            new Uri(reader.GetString(2), UriKind.RelativeOrAbsolute),
            reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetInt64(5),
            reader.GetInt64(6),
            hashes,
            reader.GetFieldValue<DateTimeOffset>(8),
            reader.GetInt64(9));
    }

    /// <inheritdoc />
    public async ValueTask SaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        bool saved = await TrySaveCheckpointAsync(checkpoint, ct).ConfigureAwait(false);
        if (!saved)
        {
            throw new InvalidOperationException(
                $"Stale asset download checkpoint version conflict for '{checkpoint.TenantId.Value}/{checkpoint.AssetKey}' (version {checkpoint.Version}).");
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> TrySaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(checkpoint);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            INSERT INTO assets.download_checkpoint (
                tenant_id, asset_key, source_uri, authorization_scope, strong_etag,
                total_length, flushed_bytes, partial_chunk_hashes_json, updated_at, version)
            VALUES (
                @tenant_id, @asset_key, @source_uri, @auth_scope, @strong_etag,
                @total_length, @flushed_bytes, @hashes_json, @updated_at, @version)
            ON CONFLICT (tenant_id, asset_key) DO UPDATE SET
                source_uri = EXCLUDED.source_uri,
                authorization_scope = EXCLUDED.authorization_scope,
                strong_etag = EXCLUDED.strong_etag,
                total_length = EXCLUDED.total_length,
                flushed_bytes = EXCLUDED.flushed_bytes,
                partial_chunk_hashes_json = EXCLUDED.partial_chunk_hashes_json,
                updated_at = EXCLUDED.updated_at,
                version = EXCLUDED.version
            WHERE EXCLUDED.version = 0 OR EXCLUDED.version > assets.download_checkpoint.version;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", checkpoint.TenantId.Value);
        cmd.Parameters.AddWithValue("@asset_key", checkpoint.AssetKey);
        cmd.Parameters.AddWithValue("@source_uri", checkpoint.SourceUri.OriginalString);
        cmd.Parameters.AddWithValue("@auth_scope", checkpoint.AuthorizationScope);
        cmd.Parameters.AddWithValue("@strong_etag", (object?)checkpoint.StrongETag ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@total_length", checkpoint.TotalLength.HasValue ? checkpoint.TotalLength.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@flushed_bytes", checkpoint.FlushedBytes);
        cmd.Parameters.AddWithValue("@hashes_json", JsonSerializer.Serialize(checkpoint.PartialChunkHashes));
        cmd.Parameters.AddWithValue("@updated_at", checkpoint.UpdatedAtUtc);
        cmd.Parameters.AddWithValue("@version", checkpoint.Version);

        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM assets.download_checkpoint
            WHERE tenant_id = @tenant_id AND asset_key = @asset_key;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@asset_key", assetKey.Trim());

        int deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return deleted > 0;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        long expectedVersion,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM assets.download_checkpoint
            WHERE tenant_id = @tenant_id AND asset_key = @asset_key AND version = @expected_version;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@asset_key", assetKey.Trim());
        cmd.Parameters.AddWithValue("@expected_version", expectedVersion);

        int deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return deleted > 0;
    }

    /// <inheritdoc />
    public async ValueTask<RunAssetsPage> QueryRunAssetsPagedAsync(
        TenantId tenantId,
        RunId runId,
        long? cursorReferenceId = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        int clampedLimit = Math.Clamp(limit, 1, 200);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        long totalReferenceCount = 0;
        long distinctObjectCount = 0;
        await using (NpgsqlCommand countCmd = new("""
            SELECT COUNT(*), COUNT(DISTINCT sha256_digest)
            FROM assets.reference
            WHERE tenant_id = @tenant_id AND run_id = @run_id;
            """, conn))
        {
            countCmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
            countCmd.Parameters.AddWithValue("@run_id", runId.Value);
            await using NpgsqlDataReader reader = await countCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                totalReferenceCount = reader.GetInt64(0);
                distinctObjectCount = reader.GetInt64(1);
            }
        }

        // Deliberately omit storage bucket, object_key, and raw source_uri query strings from the returned projection.
        await using NpgsqlCommand listCmd = new("""
            SELECT r.reference_id, r.run_id, r.task_id, r.business_key, r.file_name, r.source_uri,
                   o.content_type, o.length_bytes, r.sha256_digest, r.created_at,
                   (o.sha256_digest IS NOT NULL) AS object_present
            FROM assets.reference r
            LEFT JOIN assets.object o
              ON o.tenant_id = r.tenant_id AND o.sha256_digest = r.sha256_digest
            WHERE r.tenant_id = @tenant_id
              AND r.run_id = @run_id
              AND (@cursor IS NULL OR r.reference_id > @cursor)
            ORDER BY r.reference_id ASC
            LIMIT @limit_plus_one;
            """, conn);
        listCmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        listCmd.Parameters.AddWithValue("@run_id", runId.Value);
        listCmd.Parameters.Add(new NpgsqlParameter("@cursor", NpgsqlDbType.Bigint) { Value = cursorReferenceId.HasValue ? cursorReferenceId.Value : DBNull.Value });
        listCmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<RunAssetReferenceItem> items = [];
        await using (NpgsqlDataReader reader = await listCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                long referenceId = reader.GetInt64(0);
                string? fileName = reader.IsDBNull(4) ? null : reader.GetString(4);
                string? sourceUri = reader.IsDBNull(5) ? null : reader.GetString(5);
                bool objectPresent = !reader.IsDBNull(10) && reader.GetBoolean(10);

                items.Add(new RunAssetReferenceItem(
                    referenceId,
                    new RunId(reader.GetInt64(1)),
                    reader.IsDBNull(2) ? null : new GlobalTaskId(reader.GetInt64(2)),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    AssetFileNameSanitizer.DeriveSafeFileName(fileName, sourceUri, referenceId),
                    reader.IsDBNull(6) ? "application/octet-stream" : reader.GetString(6),
                    reader.IsDBNull(7) ? 0L : reader.GetInt64(7),
                    new AssetId(reader.GetString(8)),
                    reader.GetFieldValue<DateTimeOffset>(9),
                    objectPresent ? "Available" : "Missing"));
            }
        }

        bool hasMore = items.Count > clampedLimit;
        if (hasMore)
        {
            items.RemoveAt(items.Count - 1);
        }

        long? nextCursor = hasMore && items.Count > 0 ? items[^1].ReferenceId : null;
        return new RunAssetsPage(items, nextCursor, hasMore, totalReferenceCount, distinctObjectCount);
    }

    /// <inheritdoc />
    public async ValueTask<ResolvedRunAssetReadDescriptor?> ResolveRunAssetForReadAsync(
        TenantId tenantId,
        RunId runId,
        long referenceId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT r.reference_id, o.store_id, o.bucket, o.object_key, o.sha256_digest,
                   o.length_bytes, o.content_type, r.file_name, r.source_uri, r.created_at
            FROM assets.reference r
            INNER JOIN assets.object o
              ON o.tenant_id = r.tenant_id AND o.sha256_digest = r.sha256_digest
            WHERE r.tenant_id = @tenant_id
              AND r.run_id = @run_id
              AND r.reference_id = @reference_id;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@reference_id", referenceId);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        long refId = reader.GetInt64(0);
        AssetId digest = new(reader.GetString(4));
        long lengthBytes = reader.GetInt64(5);
        string contentType = reader.IsDBNull(6) ? "application/octet-stream" : reader.GetString(6);
        string? fileName = reader.IsDBNull(7) ? null : reader.GetString(7);
        string? sourceUri = reader.IsDBNull(8) ? null : reader.GetString(8);

        StoredObjectRef objRef = new(
            reader.GetString(1),
            reader.GetString(2),
            reader.GetString(3),
            digest,
            lengthBytes,
            contentType);

        return new ResolvedRunAssetReadDescriptor(
            refId,
            objRef,
            AssetFileNameSanitizer.DeriveSafeFileName(fileName, sourceUri, refId),
            contentType,
            lengthBytes,
            reader.GetFieldValue<DateTimeOffset>(9));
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
