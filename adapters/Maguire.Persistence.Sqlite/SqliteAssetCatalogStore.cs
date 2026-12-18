using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Embedded SQLite WAL implementation of <see cref="IAssetCatalogStore"/> persisting tenant-scoped CAS objects,
/// task asset references, and durable range-resume checkpoints (<c>TECHNICAL-SPEC.md</c> §11.2, §12.5.2, <c>R09</c>).
/// </summary>
public sealed class SqliteAssetCatalogStore : IAssetCatalogStore, IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly TimeProvider _timeProvider;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteAssetCatalogStore"/>.
    /// </summary>
    public SqliteAssetCatalogStore(string connectionString, TimeProvider? timeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = connectionString;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Configures WAL + FULL synchronous pragmas and applies Schema V3 DDL migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord?> FindObjectByDigestAsync(
        TenantId tenantId,
        AssetId digest,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at_utc
            FROM assets_object
            WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@digest", digest.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            DateTimeOffset.Parse(reader.GetString(7), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
    }

    /// <inheritdoc />
    public async ValueTask<AssetObjectRecord> CommitObjectAndReferenceAsync(
        AssetCommitRequest request,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(request);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            string nowIso = _timeProvider.GetUtcNow().ToString("O", CultureInfo.InvariantCulture);

            await using (SqliteCommand objCmd = conn.CreateCommand())
            {
                objCmd.Transaction = tx;
                objCmd.CommandText = """
                    INSERT OR IGNORE INTO assets_object (
                        tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at_utc)
                    VALUES (
                        @tenant_id, @digest, @store_id, @bucket, @object_key, @length_bytes, @content_type, @now);
                    """;
                objCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                objCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
                objCmd.Parameters.AddWithValue("@store_id", request.StoreId);
                objCmd.Parameters.AddWithValue("@bucket", request.Bucket);
                objCmd.Parameters.AddWithValue("@object_key", request.ObjectKey);
                objCmd.Parameters.AddWithValue("@length_bytes", request.LengthBytes);
                objCmd.Parameters.AddWithValue("@content_type", (object?)request.ContentType ?? DBNull.Value);
                objCmd.Parameters.AddWithValue("@now", nowIso);
                await objCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand refCmd = conn.CreateCommand())
            {
                refCmd.Transaction = tx;
                refCmd.CommandText = """
                    INSERT INTO assets_reference (
                        tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope, etag, created_at_utc)
                    VALUES (
                        @tenant_id, @run_id, @task_id, @digest, @source_uri, @auth_scope, @etag, @now);
                    """;
                refCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                refCmd.Parameters.AddWithValue("@run_id", request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value);
                refCmd.Parameters.AddWithValue("@task_id", request.TaskId.HasValue ? request.TaskId.Value.Value : DBNull.Value);
                refCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
                refCmd.Parameters.AddWithValue("@source_uri", request.SourceUri);
                refCmd.Parameters.AddWithValue("@auth_scope", request.AuthorizationScope);
                refCmd.Parameters.AddWithValue("@etag", (object?)request.ETag ?? DBNull.Value);
                refCmd.Parameters.AddWithValue("@now", nowIso);
                await refCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            AssetObjectRecord committed;
            await using (SqliteCommand readCmd = conn.CreateCommand())
            {
                readCmd.Transaction = tx;
                readCmd.CommandText = """
                    SELECT tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at_utc
                    FROM assets_object
                    WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
                    """;
                readCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                readCmd.Parameters.AddWithValue("@digest", request.Digest.Value);
                await using SqliteDataReader reader = await readCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                await reader.ReadAsync(ct).ConfigureAwait(false);
                committed = new AssetObjectRecord(
                    new TenantId(reader.GetString(0)),
                    new AssetId(reader.GetString(1)),
                    reader.GetString(2),
                    reader.GetString(3),
                    reader.GetString(4),
                    reader.GetInt64(5),
                    reader.IsDBNull(6) ? null : reader.GetString(6),
                    DateTimeOffset.Parse(reader.GetString(7), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
                await reader.CloseAsync().ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return committed;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<AssetReferenceRecord>> GetReferencesByTaskAsync(
        TenantId tenantId,
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT reference_id, tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope, etag, created_at_utc
            FROM assets_reference
            WHERE tenant_id = @tenant_id AND task_id = @task_id
            ORDER BY reference_id ASC;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        List<AssetReferenceRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                DateTimeOffset.Parse(reader.GetString(8), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)));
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(*)
            FROM assets_reference
            WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@digest", digest.Value);

        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc />
    public async ValueTask<AssetDownloadCheckpoint?> GetCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT asset_key, tenant_id, source_uri, authorization_scope, strong_etag,
                   total_length, flushed_bytes, partial_chunk_hashes_json, updated_at_utc
            FROM assets_download_checkpoint
            WHERE tenant_id = @tenant_id AND asset_key = @asset_key;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@asset_key", assetKey.Trim());

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            DateTimeOffset.Parse(reader.GetString(8), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
    }

    /// <inheritdoc />
    public async ValueTask SaveCheckpointAsync(
        AssetDownloadCheckpoint checkpoint,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(checkpoint);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO assets_download_checkpoint (
                    tenant_id, asset_key, source_uri, authorization_scope, strong_etag,
                    total_length, flushed_bytes, partial_chunk_hashes_json, updated_at_utc)
                VALUES (
                    @tenant_id, @asset_key, @source_uri, @auth_scope, @strong_etag,
                    @total_length, @flushed_bytes, @hashes_json, @updated_at_utc)
                ON CONFLICT (tenant_id, asset_key) DO UPDATE SET
                    source_uri = excluded.source_uri,
                    authorization_scope = excluded.authorization_scope,
                    strong_etag = excluded.strong_etag,
                    total_length = excluded.total_length,
                    flushed_bytes = excluded.flushed_bytes,
                    partial_chunk_hashes_json = excluded.partial_chunk_hashes_json,
                    updated_at_utc = excluded.updated_at_utc;
                """;
            cmd.Parameters.AddWithValue("@tenant_id", checkpoint.TenantId.Value);
            cmd.Parameters.AddWithValue("@asset_key", checkpoint.AssetKey);
            cmd.Parameters.AddWithValue("@source_uri", checkpoint.SourceUri.OriginalString);
            cmd.Parameters.AddWithValue("@auth_scope", checkpoint.AuthorizationScope);
            cmd.Parameters.AddWithValue("@strong_etag", (object?)checkpoint.StrongETag ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@total_length", checkpoint.TotalLength.HasValue ? checkpoint.TotalLength.Value : DBNull.Value);
            cmd.Parameters.AddWithValue("@flushed_bytes", checkpoint.FlushedBytes);
            cmd.Parameters.AddWithValue("@hashes_json", JsonSerializer.Serialize(checkpoint.PartialChunkHashes));
            cmd.Parameters.AddWithValue("@updated_at_utc", checkpoint.UpdatedAtUtc.ToString("O", CultureInfo.InvariantCulture));
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteCheckpointAsync(
        TenantId tenantId,
        string assetKey,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(assetKey);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                DELETE FROM assets_download_checkpoint
                WHERE tenant_id = @tenant_id AND asset_key = @asset_key;
                """;
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
            cmd.Parameters.AddWithValue("@asset_key", assetKey.Trim());
            int deleted = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return deleted > 0;
        }
        finally
        {
            _writeGate.Release();
        }
    }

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

    private async ValueTask<SqliteConnection> OpenConfiguredConnectionAsync(CancellationToken ct)
    {
        SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        return conn;
    }
}
