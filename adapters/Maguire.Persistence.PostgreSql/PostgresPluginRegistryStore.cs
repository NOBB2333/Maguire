using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL 16 implementation of <see cref="IPluginRegistryStore"/> backed by
/// <c>runtime.plugin_version</c> (<c>ADR-0005</c>, <c>D05</c>, <c>D06</c>, <c>R07</c>).
/// </summary>
public sealed class PostgresPluginRegistryStore : IPluginRegistryStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;

    /// <summary>
    /// Initializes a new <see cref="PostgresPluginRegistryStore"/> creating an owned <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresPluginRegistryStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresPluginRegistryStore"/> wrapping an externally managed <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresPluginRegistryStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
    }

    /// <summary>
    /// Applies idempotent Schema V5 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord> RegisterVersionAsync(
        PluginVersionRegistration registration,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ValidateRegistration(registration);

        string spiderIdsJson = SerializeSpiderIds(registration.SpiderIds);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        if (!registration.IsDevSession)
        {
            // Lock any existing production rows for (package_id, version) to enforce immutability atomically.
            await using NpgsqlCommand checkCmd = new("""
                SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                       manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                       is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                       operations_metadata_json
                FROM runtime.plugin_version
                WHERE package_id = @package_id
                  AND version = @version
                  AND is_dev_session = FALSE
                FOR UPDATE;
                """, conn, tx);
            checkCmd.Parameters.AddWithValue("@package_id", registration.VersionId.PackageId);
            checkCmd.Parameters.AddWithValue("@version", registration.VersionId.Version);

            await using NpgsqlDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                PluginVersionRecord existing = MapRecord(reader);
                await reader.CloseAsync().ConfigureAwait(false);

                if (!string.Equals(existing.VersionId.ContentHash, registration.VersionId.ContentHash, StringComparison.Ordinal))
                {
                    throw new PluginDuplicateVersionException(
                        registration.VersionId.PackageId,
                        registration.VersionId.Version,
                        existing.VersionId.ContentHash,
                        registration.VersionId.ContentHash);
                }

                if (string.IsNullOrWhiteSpace(existing.OperationsMetadataJson) &&
                    !string.IsNullOrWhiteSpace(registration.OperationsMetadataJson))
                {
                    await UpdateOperationsMetadataInTxAsync(conn, tx, existing.VersionId, registration.OperationsMetadataJson, ct).ConfigureAwait(false);
                    existing = existing with { OperationsMetadataJson = registration.OperationsMetadataJson };
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing;
            }
        }
        else
        {
            await using NpgsqlCommand checkDevCmd = new("""
                SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                       manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                       is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                       operations_metadata_json
                FROM runtime.plugin_version
                WHERE package_id = @package_id
                  AND version = @version
                  AND content_hash = @content_hash
                FOR UPDATE;
                """, conn, tx);
            checkDevCmd.Parameters.AddWithValue("@package_id", registration.VersionId.PackageId);
            checkDevCmd.Parameters.AddWithValue("@version", registration.VersionId.Version);
            checkDevCmd.Parameters.AddWithValue("@content_hash", registration.VersionId.ContentHash);

            await using NpgsqlDataReader reader = await checkDevCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                PluginVersionRecord existing = MapRecord(reader);
                await reader.CloseAsync().ConfigureAwait(false);
                if (string.IsNullOrWhiteSpace(existing.OperationsMetadataJson) &&
                    !string.IsNullOrWhiteSpace(registration.OperationsMetadataJson))
                {
                    await UpdateOperationsMetadataInTxAsync(conn, tx, existing.VersionId, registration.OperationsMetadataJson, ct).ConfigureAwait(false);
                    existing = existing with { OperationsMetadataJson = registration.OperationsMetadataJson };
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing;
            }
        }

        await using NpgsqlCommand insertCmd = new("""
            INSERT INTO runtime.plugin_version (
                package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                operations_metadata_json)
            VALUES (
                @package_id, @version, @content_hash, @sdk_version, @entry_assembly, @entry_type,
                @manifest_json, @spider_ids_json, @artifact_path, @lifecycle_state, FALSE,
                @is_dev_session, @dev_session_id, @expires_at, NULL, 1, clock_timestamp(),
                @operations_metadata_json)
            RETURNING package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                      manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                      is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                      operations_metadata_json;
            """, conn, tx);
        insertCmd.Parameters.AddWithValue("@package_id", registration.VersionId.PackageId);
        insertCmd.Parameters.AddWithValue("@version", registration.VersionId.Version);
        insertCmd.Parameters.AddWithValue("@content_hash", registration.VersionId.ContentHash);
        insertCmd.Parameters.AddWithValue("@sdk_version", registration.SdkVersion);
        insertCmd.Parameters.AddWithValue("@entry_assembly", registration.EntryAssembly);
        insertCmd.Parameters.AddWithValue("@entry_type", registration.EntryType);
        insertCmd.Parameters.AddWithValue("@manifest_json", registration.ManifestJson);
        insertCmd.Parameters.AddWithValue("@spider_ids_json", spiderIdsJson);
        insertCmd.Parameters.AddWithValue("@artifact_path", registration.ArtifactPath);
        insertCmd.Parameters.AddWithValue("@lifecycle_state", (int)registration.InitialState);
        insertCmd.Parameters.AddWithValue("@is_dev_session", registration.IsDevSession);
        insertCmd.Parameters.Add(new NpgsqlParameter("@dev_session_id", NpgsqlDbType.Text)
        {
            Value = (object?)registration.DevSessionId ?? DBNull.Value,
        });
        insertCmd.Parameters.Add(new NpgsqlParameter("@expires_at", NpgsqlDbType.TimestampTz)
        {
            Value = registration.ExpiresAtUtc.HasValue ? registration.ExpiresAtUtc.Value.UtcDateTime : DBNull.Value,
        });
        insertCmd.Parameters.Add(new NpgsqlParameter("@operations_metadata_json", NpgsqlDbType.Text)
        {
            Value = (object?)registration.OperationsMetadataJson ?? DBNull.Value,
        });

        await using NpgsqlDataReader insertReader = await insertCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await insertReader.ReadAsync(ct).ConfigureAwait(false);
        PluginVersionRecord created = MapRecord(insertReader);
        await insertReader.CloseAsync().ConfigureAwait(false);

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return created;
    }

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord> TransitionStateAsync(
        SpiderVersionId versionId,
        PluginLifecycleState targetState,
        string? failureReason = null,
        long? expectedRevision = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        PluginVersionRecord current = await RequireForUpdateAsync(conn, tx, versionId, ct).ConfigureAwait(false);
        if (expectedRevision.HasValue && current.Revision != expectedRevision.Value)
        {
            throw new PluginVersionConflictException(
                $"Expected revision {expectedRevision.Value} for '{versionId}', but current revision is {current.Revision}.");
        }

        if (current.State == targetState)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current;
        }

        PluginStateMachine.Transition(current.State, targetState);
        bool keepDefaultActive = targetState == PluginLifecycleState.Active && current.IsDefaultActive;

        await using NpgsqlCommand updateCmd = new("""
            UPDATE runtime.plugin_version
            SET lifecycle_state = @target_state,
                is_default_active = @is_default_active,
                failure_reason = @failure_reason,
                revision = revision + 1,
                updated_at = clock_timestamp()
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
            RETURNING package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                      manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                      is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                      operations_metadata_json;
            """, conn, tx);
        updateCmd.Parameters.AddWithValue("@target_state", (int)targetState);
        updateCmd.Parameters.AddWithValue("@is_default_active", keepDefaultActive);
        updateCmd.Parameters.Add(new NpgsqlParameter("@failure_reason", NpgsqlDbType.Text)
        {
            Value = (object?)failureReason ?? DBNull.Value,
        });
        updateCmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        updateCmd.Parameters.AddWithValue("@version", versionId.Version);
        updateCmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using NpgsqlDataReader reader = await updateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        PluginVersionRecord updated = MapRecord(reader);
        await reader.CloseAsync().ConfigureAwait(false);

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return updated;
    }

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord> ActivateVersionAsync(
        SpiderVersionId versionId,
        PluginActivationMode mode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        PluginVersionRecord target = await RequireForUpdateAsync(conn, tx, versionId, ct).ConfigureAwait(false);
        if (target.IsDevSession)
        {
            throw new PluginVersionConflictException(
                $"Development session version '{versionId}' cannot be activated as production default.");
        }

        if (target.State != PluginLifecycleState.Active)
        {
            PluginStateMachine.Transition(target.State, PluginLifecycleState.Active);
        }

        // Lock all production versions for the same package_id in deterministic order.
        List<PluginVersionRecord> packageVersions = [];
        await using (NpgsqlCommand lockPkgCmd = new("""
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                   operations_metadata_json
            FROM runtime.plugin_version
            WHERE package_id = @package_id
              AND is_dev_session = FALSE
            ORDER BY version ASC, content_hash ASC
            FOR UPDATE;
            """, conn, tx))
        {
            lockPkgCmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
            await using NpgsqlDataReader reader = await lockPkgCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                packageVersions.Add(MapRecord(reader));
            }
        }

        foreach (PluginVersionRecord other in packageVersions)
        {
            if (string.Equals(other.VersionId.Version, versionId.Version, StringComparison.Ordinal) &&
                string.Equals(other.VersionId.ContentHash, versionId.ContentHash, StringComparison.Ordinal))
            {
                continue;
            }

            if (mode == PluginActivationMode.Exclusive &&
                other.State is PluginLifecycleState.Active or PluginLifecycleState.Draining)
            {
                throw new PluginVersionConflictException(
                    $"Cannot exclusively activate '{versionId}': version '{other.VersionId}' is still {other.State}.");
            }

            bool shouldDrain = mode == PluginActivationMode.GracefulDrain && other.State == PluginLifecycleState.Active;
            if (other.IsDefaultActive || shouldDrain)
            {
                PluginLifecycleState nextState = shouldDrain
                    ? PluginStateMachine.Transition(other.State, PluginLifecycleState.Draining)
                    : other.State;

                await using NpgsqlCommand updOther = new("""
                    UPDATE runtime.plugin_version
                    SET lifecycle_state = @state,
                        is_default_active = FALSE,
                        revision = revision + 1,
                        updated_at = clock_timestamp()
                    WHERE package_id = @package_id
                      AND version = @version
                      AND content_hash = @content_hash;
                    """, conn, tx);
                updOther.Parameters.AddWithValue("@state", (int)nextState);
                updOther.Parameters.AddWithValue("@package_id", other.VersionId.PackageId);
                updOther.Parameters.AddWithValue("@version", other.VersionId.Version);
                updOther.Parameters.AddWithValue("@content_hash", other.VersionId.ContentHash);
                await updOther.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }

        await using NpgsqlCommand activateCmd = new("""
            UPDATE runtime.plugin_version
            SET lifecycle_state = @active_state,
                is_default_active = TRUE,
                failure_reason = NULL,
                revision = revision + 1,
                updated_at = clock_timestamp()
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
            RETURNING package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                      manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                      is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                      operations_metadata_json;
            """, conn, tx);
        activateCmd.Parameters.AddWithValue("@active_state", (int)PluginLifecycleState.Active);
        activateCmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        activateCmd.Parameters.AddWithValue("@version", versionId.Version);
        activateCmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using NpgsqlDataReader actReader = await activateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await actReader.ReadAsync(ct).ConfigureAwait(false);
        PluginVersionRecord activated = MapRecord(actReader);
        await actReader.CloseAsync().ConfigureAwait(false);

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return activated;
    }

    /// <inheritdoc />
    public ValueTask<PluginVersionRecord> FreezeVersionAsync(
        SpiderVersionId versionId,
        string? reason = null,
        CancellationToken ct = default) =>
        TransitionStateAsync(versionId, PluginLifecycleState.Frozen, reason, expectedRevision: null, ct);

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord?> GetVersionAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                   operations_metadata_json
            FROM runtime.plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash;
            """, conn);
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapRecord(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord?> ResolveDefaultVersionAsync(
        SpiderId spiderId,
        CancellationToken ct = default)
    {
        if (!spiderId.IsValid)
        {
            throw new ArgumentException("SpiderId must be valid.", nameof(spiderId));
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                   operations_metadata_json
            FROM runtime.plugin_version
            WHERE is_default_active = TRUE
              AND is_dev_session = FALSE
              AND lifecycle_state = @active_state
            ORDER BY updated_at DESC;
            """, conn);
        cmd.Parameters.AddWithValue("@active_state", (int)PluginLifecycleState.Active);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            PluginVersionRecord record = MapRecord(reader);
            if (record.SpiderIds.Any(id => string.Equals(id.Value, spiderId.Value, StringComparison.Ordinal)))
            {
                return record;
            }
        }

        return null;
    }

    /// <inheritdoc />
    public ValueTask<PluginVersionRecord?> ResolvePinnedVersionAsync(
        SpiderVersionId versionId,
        CancellationToken ct = default) =>
        GetVersionAsync(versionId, ct);

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PluginVersionRecord>> ListVersionsAsync(
        string? packageId = null,
        bool includeDevSessions = false,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                   operations_metadata_json
            FROM runtime.plugin_version
            WHERE (@package_id IS NULL OR package_id = @package_id)
              AND (@include_dev = TRUE OR is_dev_session = FALSE)
            ORDER BY package_id ASC, updated_at DESC, version ASC;
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter("@package_id", NpgsqlDbType.Text)
        {
            Value = string.IsNullOrWhiteSpace(packageId) ? DBNull.Value : packageId.Trim(),
        });
        cmd.Parameters.AddWithValue("@include_dev", includeDevSessions);

        List<PluginVersionRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(MapRecord(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<int> CleanupExpiredDevSessionsAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM runtime.plugin_version
            WHERE is_dev_session = TRUE
              AND expires_at IS NOT NULL
              AND expires_at <= @utc_now;
            """, conn);
        cmd.Parameters.AddWithValue("@utc_now", utcNow.UtcDateTime);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<(long MaxRevision, int ActiveOrDrainingCount)> GetRegistryRevisionWatermarkAsync(
        CancellationToken ct = default)
    {
        // Compute order-independent 64-bit XOR digest inside PostgreSQL so polling performs zero row hydration,
        // zero string/UTF-8 allocation, and zero SHA-256 work in .NET while detecting inserts, deletes,
        // lifecycle transitions, default-active flips, revisions, and spider_ids_json updates.
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT
                COUNT(*)::bigint,
                COALESCE(bit_xor(hashtextextended(
                    package_id || '|' || version || '|' || content_hash || '|' ||
                    lifecycle_state::text || '|' || (CASE WHEN is_default_active THEN '1' ELSE '0' END) || '|' ||
                    revision::text || '|' || spider_ids_json,
                    0
                )), 0)::bigint,
                COUNT(*) FILTER (WHERE lifecycle_state IN (@active, @draining))::int
            FROM runtime.plugin_version;
            """, conn);
        cmd.Parameters.AddWithValue("@active", (int)PluginLifecycleState.Active);
        cmd.Parameters.AddWithValue("@draining", (int)PluginLifecycleState.Draining);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return (0L, 0);
        }

        long rowCount = reader.GetInt64(0);
        if (rowCount == 0)
        {
            return (0L, 0);
        }

        long xorDigest = reader.GetInt64(1);
        int activeOrDrainingCount = reader.GetInt32(2);
        long canonicalDigest = unchecked(xorDigest ^ (rowCount * -7046029254386353131L));
        return (canonicalDigest, activeOrDrainingCount);
    }

    /// <inheritdoc />
    public async ValueTask UpdateOperationsMetadataAsync(
        SpiderVersionId versionId,
        string operationsMetadataJson,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationsMetadataJson);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        await UpdateOperationsMetadataInTxAsync(conn, tx, versionId, operationsMetadataJson, ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdateOperationsMetadataInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SpiderVersionId versionId,
        string operationsMetadataJson,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.plugin_version
            SET operations_metadata_json = @ops_meta,
                updated_at = clock_timestamp()
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
              AND operations_metadata_json IS DISTINCT FROM @ops_meta;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@ops_meta", operationsMetadataJson);
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        if (_ownsDataSource)
        {
            return _dataSource.DisposeAsync();
        }

        return ValueTask.CompletedTask;
    }

    private static async ValueTask<PluginVersionRecord> RequireForUpdateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SpiderVersionId versionId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at, failure_reason, revision, updated_at,
                   operations_metadata_json
            FROM runtime.plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
            FOR UPDATE;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new PluginVersionConflictException($"Plugin version '{versionId}' does not exist in registry.");
        }

        PluginVersionRecord record = MapRecord(reader);
        await reader.CloseAsync().ConfigureAwait(false);
        return record;
    }

    private static void ValidateRegistration(PluginVersionRegistration registration)
    {
        ArgumentNullException.ThrowIfNull(registration.VersionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.SdkVersion);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.EntryAssembly);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.EntryType);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.ManifestJson);
        ArgumentException.ThrowIfNullOrWhiteSpace(registration.ArtifactPath);

        if (registration.IsDevSession)
        {
            if (!registration.VersionId.Version.StartsWith("dev.", StringComparison.Ordinal))
            {
                throw new ArgumentException(
                    $"Development session plugin version '{registration.VersionId.Version}' must start with 'dev.'.",
                    nameof(registration));
            }

            if (string.IsNullOrWhiteSpace(registration.DevSessionId))
            {
                throw new ArgumentException(
                    "DevSessionId is required when IsDevSession is true.",
                    nameof(registration));
            }
        }
        else if (registration.VersionId.Version.StartsWith("dev.", StringComparison.Ordinal))
        {
            throw new ArgumentException(
                "Production plugin version cannot use the reserved 'dev.' version prefix.",
                nameof(registration));
        }
    }

    private static string SerializeSpiderIds(IReadOnlyList<SpiderId> spiderIds)
    {
        string[] values = spiderIds.Select(static s => s.Value).ToArray();
        return JsonSerializer.Serialize(values);
    }

    private static IReadOnlyList<SpiderId> DeserializeSpiderIds(string json)
    {
        string[]? values = JsonSerializer.Deserialize<string[]>(json);
        if (values is null || values.Length == 0)
        {
            return Array.Empty<SpiderId>();
        }

        SpiderId[] ids = new SpiderId[values.Length];
        for (int i = 0; i < values.Length; i++)
        {
            ids[i] = new SpiderId(values[i]);
        }

        return ids;
    }

    private static PluginVersionRecord MapRecord(NpgsqlDataReader reader)
    {
        SpiderVersionId versionId = new(
            reader.GetString(0),
            reader.GetString(1),
            reader.GetString(2));

        return new PluginVersionRecord(
            versionId,
            reader.GetString(3),
            reader.GetString(4),
            reader.GetString(5),
            reader.GetString(6),
            reader.GetString(8),
            DeserializeSpiderIds(reader.GetString(7)),
            (PluginLifecycleState)reader.GetInt32(9),
            reader.GetBoolean(10),
            reader.GetBoolean(11),
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13),
            reader.IsDBNull(14) ? null : reader.GetString(14),
            reader.GetInt64(15),
            reader.GetFieldValue<DateTimeOffset>(16),
            reader.IsDBNull(17) ? null : reader.GetString(17));
    }
}
