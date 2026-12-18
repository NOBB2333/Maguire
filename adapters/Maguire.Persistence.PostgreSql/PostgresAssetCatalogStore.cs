using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Npgsql;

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
                tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope, etag, created_at)
            VALUES (
                @tenant_id, @run_id, @task_id, @digest, @source_uri, @auth_scope, @etag, clock_timestamp());
            """, conn, tx))
        {
            refCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            refCmd.Parameters.AddWithValue("@run_id", request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value);
            refCmd.Parameters.AddWithValue("@task_id", request.TaskId.HasValue ? request.TaskId.Value.Value : DBNull.Value);
            refCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
            refCmd.Parameters.AddWithValue("@source_uri", request.SourceUri);
            refCmd.Parameters.AddWithValue("@auth_scope", request.AuthorizationScope);
            refCmd.Parameters.AddWithValue("@etag", (object?)request.ETag ?? DBNull.Value);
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
                   total_length, flushed_bytes, partial_chunk_hashes_json, updated_at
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
            reader.GetFieldValue<DateTimeOffset>(8));
    }

    /// <inheritdoc />
    public async ValueTask SaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(checkpoint);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            INSERT INTO assets.download_checkpoint (
                tenant_id, asset_key, source_uri, authorization_scope, strong_etag,
                total_length, flushed_bytes, partial_chunk_hashes_json, updated_at)
            VALUES (
                @tenant_id, @asset_key, @source_uri, @auth_scope, @strong_etag,
                @total_length, @flushed_bytes, @hashes_json, @updated_at)
            ON CONFLICT (tenant_id, asset_key) DO UPDATE SET
                source_uri = EXCLUDED.source_uri,
                authorization_scope = EXCLUDED.authorization_scope,
                strong_etag = EXCLUDED.strong_etag,
                total_length = EXCLUDED.total_length,
                flushed_bytes = EXCLUDED.flushed_bytes,
                partial_chunk_hashes_json = EXCLUDED.partial_chunk_hashes_json,
                updated_at = EXCLUDED.updated_at;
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

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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
