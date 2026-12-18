using System.Buffers.Binary;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Embedded WAL SQLite implementation of <see cref="IPluginRegistryStore"/> backed by
/// <c>runtime_plugin_version</c> (<c>ADR-0005</c>, <c>D05</c>, <c>D06</c>, <c>R07</c>).
/// </summary>
public sealed class SqlitePluginRegistryStore : IPluginRegistryStore, IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqlitePluginRegistryStore"/>.
    /// </summary>
    public SqlitePluginRegistryStore(string connectionString, TimeProvider? timeProvider = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = connectionString;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Applies WAL pragmas and idempotent Schema V5 DDL migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord> RegisterVersionAsync(
        PluginVersionRegistration registration,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(registration);
        ValidateRegistration(registration);

        string spiderIdsJson = SerializeSpiderIds(registration.SpiderIds);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await BeginImmediateAsync(conn, ct).ConfigureAwait(false);

            try
            {
                if (!registration.IsDevSession)
                {
                    await using SqliteCommand checkCmd = conn.CreateCommand();
                    checkCmd.CommandText = """
                        SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                               manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                               is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                               operations_metadata_json
                        FROM runtime_plugin_version
                        WHERE package_id = @package_id
                          AND version = @version
                          AND is_dev_session = 0;
                        """;
                    checkCmd.Parameters.AddWithValue("@package_id", registration.VersionId.PackageId);
                    checkCmd.Parameters.AddWithValue("@version", registration.VersionId.Version);

                    await using SqliteDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                            await UpdateOperationsMetadataInTxAsync(conn, existing.VersionId, registration.OperationsMetadataJson, FormatIso(_timeProvider.GetUtcNow()), ct).ConfigureAwait(false);
                            existing = existing with { OperationsMetadataJson = registration.OperationsMetadataJson };
                        }

                        await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
                        return existing;
                    }
                }
                else
                {
                    await using SqliteCommand checkDevCmd = conn.CreateCommand();
                    checkDevCmd.CommandText = """
                        SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                               manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                               is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                               operations_metadata_json
                        FROM runtime_plugin_version
                        WHERE package_id = @package_id
                          AND version = @version
                          AND content_hash = @content_hash;
                        """;
                    checkDevCmd.Parameters.AddWithValue("@package_id", registration.VersionId.PackageId);
                    checkDevCmd.Parameters.AddWithValue("@version", registration.VersionId.Version);
                    checkDevCmd.Parameters.AddWithValue("@content_hash", registration.VersionId.ContentHash);

                    await using SqliteDataReader reader = await checkDevCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        PluginVersionRecord existing = MapRecord(reader);
                        await reader.CloseAsync().ConfigureAwait(false);
                        if (string.IsNullOrWhiteSpace(existing.OperationsMetadataJson) &&
                            !string.IsNullOrWhiteSpace(registration.OperationsMetadataJson))
                        {
                            await UpdateOperationsMetadataInTxAsync(conn, existing.VersionId, registration.OperationsMetadataJson, FormatIso(_timeProvider.GetUtcNow()), ct).ConfigureAwait(false);
                            existing = existing with { OperationsMetadataJson = registration.OperationsMetadataJson };
                        }

                        await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
                        return existing;
                    }
                }

                DateTimeOffset now = _timeProvider.GetUtcNow();
                string nowIso = FormatIso(now);

                await using SqliteCommand insertCmd = conn.CreateCommand();
                insertCmd.CommandText = """
                    INSERT INTO runtime_plugin_version (
                        package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                        manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                        is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                        operations_metadata_json)
                    VALUES (
                        @package_id, @version, @content_hash, @sdk_version, @entry_assembly, @entry_type,
                        @manifest_json, @spider_ids_json, @artifact_path, @lifecycle_state, 0,
                        @is_dev_session, @dev_session_id, @expires_at_unix_ms, NULL, 1, @now,
                        @operations_metadata_json);
                    """;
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
                insertCmd.Parameters.AddWithValue("@is_dev_session", registration.IsDevSession ? 1 : 0);
                insertCmd.Parameters.AddWithValue("@dev_session_id", (object?)registration.DevSessionId ?? DBNull.Value);
                insertCmd.Parameters.AddWithValue(
                    "@expires_at_unix_ms",
                    registration.ExpiresAtUtc.HasValue ? registration.ExpiresAtUtc.Value.ToUnixTimeMilliseconds() : DBNull.Value);
                insertCmd.Parameters.AddWithValue("@now", nowIso);
                insertCmd.Parameters.AddWithValue("@operations_metadata_json", (object?)registration.OperationsMetadataJson ?? DBNull.Value);
                await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                PluginVersionRecord created = new(
                    registration.VersionId,
                    registration.SdkVersion,
                    registration.EntryAssembly,
                    registration.EntryType,
                    registration.ManifestJson,
                    registration.ArtifactPath,
                    registration.SpiderIds,
                    registration.InitialState,
                    IsDefaultActive: false,
                    registration.IsDevSession,
                    registration.DevSessionId,
                    registration.ExpiresAtUtc,
                    FailureReason: null,
                    Revision: 1,
                    UpdatedAtUtc: now,
                    OperationsMetadataJson: registration.OperationsMetadataJson);

                await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
                return created;
            }
            catch
            {
                await RollbackTransactionAsync(conn).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _writeGate.Release();
        }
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await BeginImmediateAsync(conn, ct).ConfigureAwait(false);

            try
            {
                PluginVersionRecord current = await RequireAsync(conn, versionId, ct).ConfigureAwait(false);
                if (expectedRevision.HasValue && current.Revision != expectedRevision.Value)
                {
                    throw new PluginVersionConflictException(
                        $"Expected revision {expectedRevision.Value} for '{versionId}', but current revision is {current.Revision}.");
                }

                if (current.State == targetState)
                {
                    await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
                    return current;
                }

                PluginStateMachine.Transition(current.State, targetState);
                bool keepDefaultActive = targetState == PluginLifecycleState.Active && current.IsDefaultActive;
                DateTimeOffset now = _timeProvider.GetUtcNow();
                string nowIso = FormatIso(now);

                await using SqliteCommand updCmd = conn.CreateCommand();
                updCmd.CommandText = """
                    UPDATE runtime_plugin_version
                    SET lifecycle_state = @target_state,
                        is_default_active = @is_default_active,
                        failure_reason = @failure_reason,
                        revision = revision + 1,
                        updated_at_utc = @now
                    WHERE package_id = @package_id
                      AND version = @version
                      AND content_hash = @content_hash;
                    """;
                updCmd.Parameters.AddWithValue("@target_state", (int)targetState);
                updCmd.Parameters.AddWithValue("@is_default_active", keepDefaultActive ? 1 : 0);
                updCmd.Parameters.AddWithValue("@failure_reason", (object?)failureReason ?? DBNull.Value);
                updCmd.Parameters.AddWithValue("@now", nowIso);
                updCmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
                updCmd.Parameters.AddWithValue("@version", versionId.Version);
                updCmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);
                await updCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                PluginVersionRecord updated = current with
                {
                    State = targetState,
                    IsDefaultActive = keepDefaultActive,
                    FailureReason = failureReason,
                    Revision = current.Revision + 1,
                    UpdatedAtUtc = now,
                };

                await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
                return updated;
            }
            catch
            {
                await RollbackTransactionAsync(conn).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PluginVersionRecord> ActivateVersionAsync(
        SpiderVersionId versionId,
        PluginActivationMode mode = PluginActivationMode.GracefulDrain,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(versionId);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await BeginImmediateAsync(conn, ct).ConfigureAwait(false);

            try
            {
                PluginVersionRecord target = await RequireAsync(conn, versionId, ct).ConfigureAwait(false);
                if (target.IsDevSession)
                {
                    throw new PluginVersionConflictException(
                        $"Development session version '{versionId}' cannot be activated as production default.");
                }

                if (target.State != PluginLifecycleState.Active)
                {
                    PluginStateMachine.Transition(target.State, PluginLifecycleState.Active);
                }

                List<PluginVersionRecord> packageVersions = [];
                await using (SqliteCommand listCmd = conn.CreateCommand())
                {
                    listCmd.CommandText = """
                        SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                               manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                               is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                               operations_metadata_json
                        FROM runtime_plugin_version
                        WHERE package_id = @package_id
                          AND is_dev_session = 0;
                        """;
                    listCmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
                    await using SqliteDataReader reader = await listCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        packageVersions.Add(MapRecord(reader));
                    }
                }

                DateTimeOffset now = _timeProvider.GetUtcNow();
                string nowIso = FormatIso(now);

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

                        await using SqliteCommand updOther = conn.CreateCommand();
                        updOther.CommandText = """
                            UPDATE runtime_plugin_version
                            SET lifecycle_state = @state,
                                is_default_active = 0,
                                revision = revision + 1,
                                updated_at_utc = @now
                            WHERE package_id = @package_id
                              AND version = @version
                              AND content_hash = @content_hash;
                            """;
                        updOther.Parameters.AddWithValue("@state", (int)nextState);
                        updOther.Parameters.AddWithValue("@now", nowIso);
                        updOther.Parameters.AddWithValue("@package_id", other.VersionId.PackageId);
                        updOther.Parameters.AddWithValue("@version", other.VersionId.Version);
                        updOther.Parameters.AddWithValue("@content_hash", other.VersionId.ContentHash);
                        await updOther.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }

                await using (SqliteCommand actCmd = conn.CreateCommand())
                {
                    actCmd.CommandText = """
                        UPDATE runtime_plugin_version
                        SET lifecycle_state = @active_state,
                            is_default_active = 1,
                            failure_reason = NULL,
                            revision = revision + 1,
                            updated_at_utc = @now
                        WHERE package_id = @package_id
                          AND version = @version
                          AND content_hash = @content_hash;
                        """;
                    actCmd.Parameters.AddWithValue("@active_state", (int)PluginLifecycleState.Active);
                    actCmd.Parameters.AddWithValue("@now", nowIso);
                    actCmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
                    actCmd.Parameters.AddWithValue("@version", versionId.Version);
                    actCmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);
                    await actCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                PluginVersionRecord activated = target with
                {
                    State = PluginLifecycleState.Active,
                    IsDefaultActive = true,
                    FailureReason = null,
                    Revision = target.Revision + 1,
                    UpdatedAtUtc = now,
                };

                await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
                return activated;
            }
            catch
            {
                await RollbackTransactionAsync(conn).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _writeGate.Release();
        }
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                   operations_metadata_json
            FROM runtime_plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash;
            """;
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                   operations_metadata_json
            FROM runtime_plugin_version
            WHERE is_default_active = 1
              AND is_dev_session = 0
              AND lifecycle_state = @active_state
            ORDER BY updated_at_utc DESC;
            """;
        cmd.Parameters.AddWithValue("@active_state", (int)PluginLifecycleState.Active);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                   operations_metadata_json
            FROM runtime_plugin_version
            WHERE (@package_id IS NULL OR package_id = @package_id)
              AND (@include_dev = 1 OR is_dev_session = 0)
            ORDER BY package_id ASC, updated_at_utc DESC, version ASC;
            """;
        cmd.Parameters.AddWithValue("@package_id", string.IsNullOrWhiteSpace(packageId) ? DBNull.Value : packageId.Trim());
        cmd.Parameters.AddWithValue("@include_dev", includeDevSessions ? 1 : 0);

        List<PluginVersionRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(MapRecord(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<int> CleanupExpiredDevSessionsAsync(DateTimeOffset utcNow, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                DELETE FROM runtime_plugin_version
                WHERE is_dev_session = 1
                  AND expires_at_unix_ms IS NOT NULL
                  AND expires_at_unix_ms <= @utc_ms;
                """;
            cmd.Parameters.AddWithValue("@utc_ms", utcNow.ToUnixTimeMilliseconds());
            return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<(long MaxRevision, int ActiveOrDrainingCount)> GetRegistryRevisionWatermarkAsync(
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT package_id, version, content_hash, lifecycle_state, is_default_active, revision, spider_ids_json
            FROM runtime_plugin_version
            ORDER BY package_id ASC, version ASC, content_hash ASC;
            """;

        int activeOrDrainingCount = 0;
        int rowCount = 0;
        using IncrementalHash hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rowCount++;
            int state = reader.GetInt32(3);
            if ((PluginLifecycleState)state is PluginLifecycleState.Active or PluginLifecycleState.Draining)
            {
                activeOrDrainingCount++;
            }

            string line = string.Create(
                CultureInfo.InvariantCulture,
                $"{reader.GetString(0)}|{reader.GetString(1)}|{reader.GetString(2)}|{state}|{reader.GetInt32(4)}|{reader.GetInt64(5)}|{reader.GetString(6)}\n");
            hasher.AppendData(Encoding.UTF8.GetBytes(line));
        }

        if (rowCount == 0)
        {
            return (0L, 0);
        }

        Span<byte> digest = stackalloc byte[32];
        hasher.GetHashAndReset(digest);
        long canonicalDigest = BinaryPrimitives.ReadInt64LittleEndian(digest[..8]);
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await BeginImmediateAsync(conn, ct).ConfigureAwait(false);
            try
            {
                await UpdateOperationsMetadataInTxAsync(
                    conn,
                    versionId,
                    operationsMetadataJson,
                    FormatIso(_timeProvider.GetUtcNow()),
                    ct).ConfigureAwait(false);
                await CommitTransactionAsync(conn, ct).ConfigureAwait(false);
            }
            catch
            {
                await RollbackTransactionAsync(conn).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private static async ValueTask UpdateOperationsMetadataInTxAsync(
        SqliteConnection conn,
        SpiderVersionId versionId,
        string operationsMetadataJson,
        string nowIso,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE runtime_plugin_version
            SET operations_metadata_json = @ops_meta,
                updated_at_utc = @now
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
              AND (operations_metadata_json IS NULL OR operations_metadata_json <> @ops_meta);
            """;
        cmd.Parameters.AddWithValue("@ops_meta", operationsMetadataJson);
        cmd.Parameters.AddWithValue("@now", nowIso);
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        if (!_disposed)
        {
            _disposed = true;
            _writeGate.Dispose();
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

    private static async ValueTask BeginImmediateAsync(SqliteConnection conn, CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = "BEGIN IMMEDIATE;";
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask CommitTransactionAsync(SqliteConnection conn, CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = "COMMIT;";
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask RollbackTransactionAsync(SqliteConnection conn)
    {
        try
        {
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = "ROLLBACK;";
            await cmd.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static async ValueTask<PluginVersionRecord> RequireAsync(
        SqliteConnection conn,
        SpiderVersionId versionId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT package_id, version, content_hash, sdk_version, entry_assembly, entry_type,
                   manifest_json, spider_ids_json, artifact_path, lifecycle_state, is_default_active,
                   is_dev_session, dev_session_id, expires_at_unix_ms, failure_reason, revision, updated_at_utc,
                   operations_metadata_json
            FROM runtime_plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash;
            """;
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new PluginVersionConflictException($"Plugin version '{versionId}' does not exist in registry.");
        }

        return MapRecord(reader);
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

    private static string FormatIso(DateTimeOffset dto) =>
        dto.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string iso) =>
        DateTimeOffset.Parse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

    private static PluginVersionRecord MapRecord(SqliteDataReader reader)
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
            reader.GetInt32(10) != 0,
            reader.GetInt32(11) != 0,
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.IsDBNull(13) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(13)),
            reader.IsDBNull(14) ? null : reader.GetString(14),
            reader.GetInt64(15),
            ParseIso(reader.GetString(16)),
            reader.IsDBNull(17) ? null : reader.GetString(17));
    }
}
