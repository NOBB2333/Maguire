using System.Globalization;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Embedded SQLite WAL implementation of <see cref="IClusterCoordinator"/> backed by <c>cluster_worker</c>
/// and <c>cluster_partition</c> (<c>F04</c>). Enables multi-process parity across separate API and Worker processes
/// sharing a SQLite file, matching <c>PostgresClusterCoordinator</c> fencing semantics.
/// </summary>
public sealed class SqliteClusterCoordinator : IClusterCoordinator, IClusterPartitionRebalancer, IPlacementReservationStore, IAsyncDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly string _connectionString;
    private readonly string _defaultShardId;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteClusterCoordinator"/>.
    /// </summary>
    public SqliteClusterCoordinator(string connectionString, string defaultShardId = "shard-0")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultShardId);
        _connectionString = connectionString;
        _defaultShardId = defaultShardId.Trim();
    }

    /// <summary>
    /// Applies idempotent Schema V11 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask<WorkerState> RegisterWorkerAsync(
        WorkerIdentity worker,
        IReadOnlyList<SpiderVersionId> pluginVersions,
        CancellationToken ct = default,
        string? zone = null)
    {
        ArgumentNullException.ThrowIfNull(pluginVersions);
        string? normalizedZone = string.IsNullOrWhiteSpace(zone) ? null : zone.Trim();
        byte[] versionsJson = JsonSerializer.SerializeToUtf8Bytes(
            pluginVersions.Select(static v => v.ToString()).ToArray(),
            JsonOptions);
        string nowIso = FormatIso(DateTimeOffset.UtcNow);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);

            long? prevIncarnation = null;
            await using (SqliteCommand prevCmd = conn.CreateCommand())
            {
                prevCmd.Transaction = tx;
                prevCmd.CommandText = "SELECT incarnation FROM cluster_worker WHERE worker_id = @worker_id;";
                prevCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                object? prevObj = await prevCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (prevObj is long prevLong)
                {
                    prevIncarnation = prevLong;
                }
            }

            if (prevIncarnation.HasValue && worker.Incarnation < prevIncarnation.Value)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                throw new InvalidStateTransitionException(
                    $"Stale worker incarnation {worker.Incarnation} rejected for worker '{worker.WorkerId.Value}'.");
            }

            WorkerState registeredState;
            await using (SqliteCommand upsert = conn.CreateCommand())
            {
                upsert.Transaction = tx;
                upsert.CommandText = """
                    INSERT INTO cluster_worker (
                        worker_id, incarnation, zone, capabilities_json, plugin_versions_json, capacity_json,
                        state, last_seen_utc, telemetry_seq, activity_json, telemetry_updated_at)
                    VALUES (
                        @worker_id, @incarnation, @zone, X'7B7D', @versions, X'7B7D',
                        @active, @now, 0, NULL, NULL)
                    ON CONFLICT (worker_id) DO UPDATE SET
                        incarnation = EXCLUDED.incarnation,
                        zone = EXCLUDED.zone,
                        plugin_versions_json = EXCLUDED.plugin_versions_json,
                        state = CASE
                            WHEN EXCLUDED.incarnation > cluster_worker.incarnation
                              OR cluster_worker.state NOT IN (@draining, @offline) THEN @active
                            ELSE cluster_worker.state
                        END,
                        last_seen_utc = EXCLUDED.last_seen_utc,
                        telemetry_seq = CASE
                            WHEN EXCLUDED.incarnation > cluster_worker.incarnation THEN 0
                            ELSE cluster_worker.telemetry_seq
                        END,
                        activity_json = CASE
                            WHEN EXCLUDED.incarnation > cluster_worker.incarnation THEN NULL
                            ELSE cluster_worker.activity_json
                        END,
                        telemetry_updated_at = CASE
                            WHEN EXCLUDED.incarnation > cluster_worker.incarnation THEN NULL
                            ELSE cluster_worker.telemetry_updated_at
                        END
                    WHERE EXCLUDED.incarnation >= cluster_worker.incarnation
                    RETURNING state;
                    """;
                upsert.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                upsert.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                upsert.Parameters.AddWithValue("@zone", (object?)normalizedZone ?? DBNull.Value);
                upsert.Parameters.AddWithValue("@versions", versionsJson);
                upsert.Parameters.AddWithValue("@active", (int)WorkerState.Active);
                upsert.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
                upsert.Parameters.AddWithValue("@offline", (int)WorkerState.Offline);
                upsert.Parameters.AddWithValue("@now", nowIso);

                object? scalar = await upsert.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is null || scalar is DBNull)
                {
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    throw new InvalidStateTransitionException(
                        $"Stale worker incarnation {worker.Incarnation} rejected for worker '{worker.WorkerId.Value}'.");
                }

                registeredState = (WorkerState)Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
            }

            if (prevIncarnation.HasValue && worker.Incarnation > prevIncarnation.Value)
            {
                await using (SqliteCommand revokePart = conn.CreateCommand())
                {
                    revokePart.Transaction = tx;
                    revokePart.CommandText = """
                        UPDATE cluster_partition
                        SET owner_id = NULL,
                            owner_incarnation = 0,
                            owner_epoch = owner_epoch + 1,
                            lease_until_utc = NULL,
                            status = 'expired'
                        WHERE owner_id = @worker_id
                          AND owner_incarnation < @incarnation;
                        """;
                    revokePart.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                    revokePart.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                    await revokePart.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                long expiredUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - 1;
                await using (SqliteCommand expireTasks = conn.CreateCommand())
                {
                    expireTasks.Transaction = tx;
                    expireTasks.CommandText = """
                        UPDATE runtime_task
                        SET lease_until_unix_ms = @expired_ms
                        WHERE state IN (@leased, @running)
                          AND lease_owner = @worker_id
                          AND COALESCE(lease_owner_incarnation, 0) < @incarnation;
                        """;
                    expireTasks.Parameters.AddWithValue("@expired_ms", expiredUnixMs);
                    expireTasks.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
                    expireTasks.Parameters.AddWithValue("@running", (int)TaskState.Running);
                    expireTasks.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                    expireTasks.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                    await expireTasks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return registeredState;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> HeartbeatAsync(
        WorkerIdentity worker,
        long telemetrySequence,
        CancellationToken ct = default)
    {
        string nowIso = FormatIso(DateTimeOffset.UtcNow);
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                UPDATE cluster_worker
                SET last_seen_utc = @now,
                    telemetry_seq = @seq
                WHERE worker_id = @worker_id
                  AND incarnation = @incarnation
                  AND telemetry_seq <= @seq
                  AND state = @active;
                """;
            cmd.Parameters.AddWithValue("@now", nowIso);
            cmd.Parameters.AddWithValue("@seq", telemetrySequence);
            cmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            cmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
            cmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);

            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return rows == 1;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReportWorkerTelemetryAsync(
        WorkerTelemetryReport report,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(report);
        byte[] activityBytes = JsonSerializer.SerializeToUtf8Bytes(report, JsonOptions);
        string updatedIso = FormatIso(DateTimeOffset.UtcNow);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                UPDATE cluster_worker
                SET activity_json = @activity_json,
                    telemetry_updated_at = @updated_at,
                    telemetry_seq = @seq
                WHERE worker_id = @worker_id
                  AND incarnation = @incarnation
                  AND telemetry_seq < @seq;
                """;
            cmd.Parameters.AddWithValue("@activity_json", activityBytes);
            cmd.Parameters.AddWithValue("@updated_at", updatedIso);
            cmd.Parameters.AddWithValue("@seq", report.TelemetrySequence);
            cmd.Parameters.AddWithValue("@worker_id", report.WorkerId.Value);
            cmd.Parameters.AddWithValue("@incarnation", report.Incarnation);

            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return rows == 1;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PartitionOwnership?> AcquirePartitionAsync(
        PartitionId partitionId,
        WorkerIdentity candidateOwner,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            string leaseUntilIso = FormatIso(now.Add(leaseDuration));

            bool workerValid = false;
            await using (SqliteCommand workerCmd = conn.CreateCommand())
            {
                workerCmd.Transaction = tx;
                workerCmd.CommandText = "SELECT state, incarnation FROM cluster_worker WHERE worker_id = @owner;";
                workerCmd.Parameters.AddWithValue("@owner", candidateOwner.WorkerId.Value);
                await using SqliteDataReader reader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    workerValid = (WorkerState)reader.GetInt32(0) == WorkerState.Active &&
                                  reader.GetInt64(1) == candidateOwner.Incarnation;
                }
            }

            if (!workerValid)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            await using (SqliteCommand ensure = conn.CreateCommand())
            {
                ensure.Transaction = tx;
                ensure.CommandText = """
                    INSERT OR IGNORE INTO cluster_partition (
                        partition_id, route_version, shard_id, owner_id, owner_incarnation, owner_epoch, lease_until_utc, status)
                    VALUES (@pid, 1, @shard_id, NULL, 0, 0, NULL, 'expired');
                    """;
                ensure.Parameters.AddWithValue("@pid", partitionId.Value);
                ensure.Parameters.AddWithValue("@shard_id", _defaultShardId);
                await ensure.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            string? currentOwner = null;
            long currentOwnerInc = 0;
            long currentEpoch = 0;
            string? currentLeaseIso = null;
            string currentStatus = "expired";
            await using (SqliteCommand readPart = conn.CreateCommand())
            {
                readPart.Transaction = tx;
                readPart.CommandText = """
                    SELECT owner_id, owner_incarnation, owner_epoch, lease_until_utc, status
                    FROM cluster_partition
                    WHERE partition_id = @pid;
                    """;
                readPart.Parameters.AddWithValue("@pid", partitionId.Value);
                await using SqliteDataReader reader = await readPart.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    currentOwner = reader.IsDBNull(0) ? null : reader.GetString(0);
                    currentOwnerInc = reader.GetInt64(1);
                    currentEpoch = reader.GetInt64(2);
                    currentLeaseIso = reader.IsDBNull(3) ? null : reader.GetString(3);
                    currentStatus = reader.GetString(4);
                }
            }

            // If coordinator already assigned this partition to this exact worker incarnation with an active unexpired lease,
            // immediately recognize ownership without bumping owner_epoch.
            if (string.Equals(currentOwner, candidateOwner.WorkerId.Value, StringComparison.Ordinal) &&
                currentOwnerInc == candidateOwner.Incarnation &&
                string.Equals(currentStatus, "active", StringComparison.Ordinal) &&
                !string.IsNullOrWhiteSpace(currentLeaseIso) &&
                ParseIso(currentLeaseIso) > now)
            {
                DateTimeOffset existingLease = ParseIso(currentLeaseIso);
                DateTimeOffset targetLease = now.Add(leaseDuration);
                DateTimeOffset effectiveLease = existingLease >= targetLease ? existingLease : targetLease;
                if (effectiveLease > existingLease)
                {
                    await using SqliteCommand extendCmd = conn.CreateCommand();
                    extendCmd.Transaction = tx;
                    extendCmd.CommandText = """
                        UPDATE cluster_partition
                        SET lease_until_utc = @lease_until
                        WHERE partition_id = @pid
                          AND owner_id = @owner
                          AND owner_incarnation = @inc
                          AND owner_epoch = @epoch;
                        """;
                    extendCmd.Parameters.AddWithValue("@lease_until", FormatIso(effectiveLease));
                    extendCmd.Parameters.AddWithValue("@pid", partitionId.Value);
                    extendCmd.Parameters.AddWithValue("@owner", candidateOwner.WorkerId.Value);
                    extendCmd.Parameters.AddWithValue("@inc", candidateOwner.Incarnation);
                    extendCmd.Parameters.AddWithValue("@epoch", currentEpoch);
                    await extendCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new PartitionOwnership(
                    partitionId,
                    candidateOwner.WorkerId,
                    new OwnerEpoch(currentEpoch),
                    effectiveLease,
                    RebalancePhase.Active);
            }

            bool canAcquire = string.IsNullOrWhiteSpace(currentOwner) ||
                              string.IsNullOrWhiteSpace(currentLeaseIso) ||
                              string.Equals(currentStatus, "expired", StringComparison.Ordinal) ||
                              string.Equals(currentStatus, "available", StringComparison.Ordinal) ||
                              ParseIso(currentLeaseIso) <= now;

            if (!canAcquire)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            PartitionOwnership? ownership = null;
            await using (SqliteCommand update = conn.CreateCommand())
            {
                update.Transaction = tx;
                update.CommandText = """
                    UPDATE cluster_partition
                    SET owner_id = @owner,
                        owner_incarnation = @inc,
                        owner_epoch = owner_epoch + 1,
                        lease_until_utc = @lease_until,
                        status = 'active'
                    WHERE partition_id = @pid
                    RETURNING owner_id, owner_epoch, lease_until_utc;
                    """;
                update.Parameters.AddWithValue("@owner", candidateOwner.WorkerId.Value);
                update.Parameters.AddWithValue("@inc", candidateOwner.Incarnation);
                update.Parameters.AddWithValue("@lease_until", leaseUntilIso);
                update.Parameters.AddWithValue("@pid", partitionId.Value);

                await using SqliteDataReader reader = await update.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    ownership = new PartitionOwnership(
                        partitionId,
                        new WorkerId(reader.GetString(0)),
                        new OwnerEpoch(reader.GetInt64(1)),
                        ParseIso(reader.GetString(2)),
                        RebalancePhase.Active);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return ownership;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PartitionOwnership?> RenewPartitionAsync(
        PartitionId partitionId,
        WorkerIdentity currentOwner,
        OwnerEpoch expectedEpoch,
        TimeSpan leaseExtension,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseExtension, TimeSpan.Zero);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            string leaseUntilIso = FormatIso(now.Add(leaseExtension));

            bool workerValid = false;
            await using (SqliteCommand workerCmd = conn.CreateCommand())
            {
                workerCmd.Transaction = tx;
                workerCmd.CommandText = "SELECT state, incarnation FROM cluster_worker WHERE worker_id = @owner;";
                workerCmd.Parameters.AddWithValue("@owner", currentOwner.WorkerId.Value);
                await using SqliteDataReader reader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    workerValid = (WorkerState)reader.GetInt32(0) == WorkerState.Active &&
                                  reader.GetInt64(1) == currentOwner.Incarnation;
                }
            }

            if (!workerValid)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            string? currentLeaseIso = null;
            await using (SqliteCommand checkCmd = conn.CreateCommand())
            {
                checkCmd.Transaction = tx;
                checkCmd.CommandText = """
                    SELECT lease_until_utc
                    FROM cluster_partition
                    WHERE partition_id = @pid
                      AND owner_id = @owner
                      AND owner_incarnation = @inc
                      AND owner_epoch = @epoch
                      AND status = 'active';
                    """;
                checkCmd.Parameters.AddWithValue("@pid", partitionId.Value);
                checkCmd.Parameters.AddWithValue("@owner", currentOwner.WorkerId.Value);
                checkCmd.Parameters.AddWithValue("@inc", currentOwner.Incarnation);
                checkCmd.Parameters.AddWithValue("@epoch", expectedEpoch.Value);
                object? obj = await checkCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (obj is string s)
                {
                    currentLeaseIso = s;
                }
            }

            if (string.IsNullOrWhiteSpace(currentLeaseIso) || ParseIso(currentLeaseIso) <= now)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            PartitionOwnership? renewed = null;
            await using (SqliteCommand update = conn.CreateCommand())
            {
                update.Transaction = tx;
                update.CommandText = """
                    UPDATE cluster_partition
                    SET lease_until_utc = @lease_until
                    WHERE partition_id = @pid
                      AND owner_id = @owner
                      AND owner_incarnation = @inc
                      AND owner_epoch = @epoch
                      AND status = 'active'
                    RETURNING owner_id, owner_epoch, lease_until_utc;
                    """;
                update.Parameters.AddWithValue("@lease_until", leaseUntilIso);
                update.Parameters.AddWithValue("@pid", partitionId.Value);
                update.Parameters.AddWithValue("@owner", currentOwner.WorkerId.Value);
                update.Parameters.AddWithValue("@inc", currentOwner.Incarnation);
                update.Parameters.AddWithValue("@epoch", expectedEpoch.Value);

                await using SqliteDataReader reader = await update.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    renewed = new PartitionOwnership(
                        partitionId,
                        new WorkerId(reader.GetString(0)),
                        new OwnerEpoch(reader.GetInt64(1)),
                        ParseIso(reader.GetString(2)),
                        RebalancePhase.Active);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return renewed;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<ClusterRebalanceResult> RebalancePartitionsAsync(
        int partitionCount,
        TimeSpan leaseDuration,
        TimeSpan workerStaleThreshold,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(partitionCount);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(workerStaleThreshold, TimeSpan.Zero);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            DateTimeOffset staleCutoff = now - workerStaleThreshold;

            List<ActiveWorkerCandidate> activeWorkers = [];
            await using (SqliteCommand workersCmd = conn.CreateCommand())
            {
                workersCmd.Transaction = tx;
                workersCmd.CommandText = """
                    SELECT worker_id, incarnation, zone, state, last_seen_utc
                    FROM cluster_worker
                    ORDER BY worker_id ASC;
                    """;
                await using SqliteDataReader reader = await workersCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    WorkerState state = (WorkerState)reader.GetInt32(3);
                    long incarnation = reader.GetInt64(1);
                    DateTimeOffset lastSeen = ParseIso(reader.GetString(4));
                    if (state == WorkerState.Active && incarnation > 0 && lastSeen >= staleCutoff)
                    {
                        activeWorkers.Add(new ActiveWorkerCandidate(
                            new WorkerId(reader.GetString(0)),
                            incarnation,
                            reader.IsDBNull(2) ? null : reader.GetString(2)));
                    }
                }
            }

            for (int p = 0; p < partitionCount; p++)
            {
                await using SqliteCommand ensure = conn.CreateCommand();
                ensure.Transaction = tx;
                ensure.CommandText = """
                    INSERT OR IGNORE INTO cluster_partition (
                        partition_id, route_version, shard_id, owner_id, owner_incarnation, owner_epoch, lease_until_utc, status)
                    VALUES (@pid, 1, @shard_id, NULL, 0, 0, NULL, 'expired');
                    """;
                ensure.Parameters.AddWithValue("@pid", p);
                ensure.Parameters.AddWithValue("@shard_id", _defaultShardId);
                await ensure.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            Dictionary<int, (string? OwnerId, long OwnerIncarnation, long OwnerEpoch, DateTimeOffset? LeaseUntil, string Status)> currentByPid = new(partitionCount);
            await using (SqliteCommand partsCmd = conn.CreateCommand())
            {
                partsCmd.Transaction = tx;
                partsCmd.CommandText = """
                    SELECT partition_id, owner_id, owner_incarnation, owner_epoch, lease_until_utc, status
                    FROM cluster_partition
                    WHERE partition_id >= 0 AND partition_id < @partition_count
                    ORDER BY partition_id ASC;
                    """;
                partsCmd.Parameters.AddWithValue("@partition_count", partitionCount);
                await using SqliteDataReader reader = await partsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    currentByPid[reader.GetInt32(0)] = (
                        reader.IsDBNull(1) ? null : reader.GetString(1),
                        reader.GetInt64(2),
                        reader.GetInt64(3),
                        reader.IsDBNull(4) ? null : ParseIso(reader.GetString(4)),
                        reader.GetString(5));
                }
            }

            if (activeWorkers.Count == 0)
            {
                List<PartitionOwnership> snapshot = [];
                for (int p = 0; p < partitionCount; p++)
                {
                    if (currentByPid.TryGetValue(p, out var cur) && !string.IsNullOrWhiteSpace(cur.OwnerId))
                    {
                        snapshot.Add(new PartitionOwnership(
                            new PartitionId(p),
                            new WorkerId(cur.OwnerId!),
                            new OwnerEpoch(cur.OwnerEpoch),
                            cur.LeaseUntil ?? DateTimeOffset.MinValue,
                            MapPartitionStatus(cur.Status)));
                    }
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new ClusterRebalanceResult(0, 0, partitionCount, snapshot);
            }

            IReadOnlyDictionary<int, ActiveWorkerCandidate> assignments =
                BoundedLoadHrwPartitionBalancer.ComputeAssignments(partitionCount, activeWorkers);

            DateTimeOffset targetLeaseUntil = now.Add(leaseDuration);
            string leaseUntilIso = FormatIso(targetLeaseUntil);
            int rebalancedCount = 0;
            List<PartitionOwnership> finalPartitions = new(partitionCount);

            for (int p = 0; p < partitionCount; p++)
            {
                ActiveWorkerCandidate target = assignments[p];
                bool hasCurrent = currentByPid.TryGetValue(p, out var cur);
                bool needsTransfer = !hasCurrent ||
                                     !string.Equals(cur.OwnerId, target.WorkerId.Value, StringComparison.Ordinal) ||
                                     cur.OwnerIncarnation != target.Incarnation ||
                                     !string.Equals(cur.Status, "active", StringComparison.Ordinal) ||
                                     !cur.LeaseUntil.HasValue ||
                                     cur.LeaseUntil.Value <= now;

                if (needsTransfer)
                {
                    await using SqliteCommand updCmd = conn.CreateCommand();
                    updCmd.Transaction = tx;
                    updCmd.CommandText = """
                        UPDATE cluster_partition
                        SET owner_id = @owner,
                            owner_incarnation = @inc,
                            owner_epoch = owner_epoch + 1,
                            lease_until_utc = @lease_until,
                            status = 'active'
                        WHERE partition_id = @pid
                        RETURNING owner_epoch, lease_until_utc;
                        """;
                    updCmd.Parameters.AddWithValue("@owner", target.WorkerId.Value);
                    updCmd.Parameters.AddWithValue("@inc", target.Incarnation);
                    updCmd.Parameters.AddWithValue("@lease_until", leaseUntilIso);
                    updCmd.Parameters.AddWithValue("@pid", p);

                    await using SqliteDataReader reader = await updCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    await reader.ReadAsync(ct).ConfigureAwait(false);
                    finalPartitions.Add(new PartitionOwnership(
                        new PartitionId(p),
                        target.WorkerId,
                        new OwnerEpoch(reader.GetInt64(0)),
                        ParseIso(reader.GetString(1)),
                        RebalancePhase.Active));
                    rebalancedCount++;
                }
                else
                {
                    finalPartitions.Add(new PartitionOwnership(
                        new PartitionId(p),
                        new WorkerId(cur.OwnerId!),
                        new OwnerEpoch(cur.OwnerEpoch),
                        cur.LeaseUntil ?? targetLeaseUntil,
                        RebalancePhase.Active));
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new ClusterRebalanceResult(rebalancedCount, activeWorkers.Count, partitionCount, finalPartitions);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private static RebalancePhase MapPartitionStatus(string status) =>
        status switch
        {
            "draining" => RebalancePhase.Draining,
            "checkpointed" => RebalancePhase.Checkpointed,
            "transferring" => RebalancePhase.OwnerTransferred,
            "expired" => RebalancePhase.Expired,
            "fenced" => RebalancePhase.Fenced,
            "recovering" => RebalancePhase.Recovering,
            _ => RebalancePhase.Active,
        };

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<PartitionOwnership>> GetPartitionsAsync(CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT partition_id, owner_id, owner_epoch, lease_until_utc, status
            FROM cluster_partition
            ORDER BY partition_id ASC;
            """;

        List<PartitionOwnership> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string? ownerId = reader.IsDBNull(1) ? null : reader.GetString(1);
            if (string.IsNullOrWhiteSpace(ownerId))
            {
                continue;
            }

            string status = reader.GetString(4);
            RebalancePhase phase = status switch
            {
                "draining" => RebalancePhase.Draining,
                "checkpointed" => RebalancePhase.Checkpointed,
                "transferring" => RebalancePhase.OwnerTransferred,
                "expired" => RebalancePhase.Expired,
                "fenced" => RebalancePhase.Fenced,
                "recovering" => RebalancePhase.Recovering,
                _ => RebalancePhase.Active,
            };

            list.Add(new PartitionOwnership(
                new PartitionId(reader.GetInt32(0)),
                new WorkerId(ownerId),
                new OwnerEpoch(reader.GetInt64(2)),
                reader.IsDBNull(3) ? DateTimeOffset.MinValue : ParseIso(reader.GetString(3)),
                phase));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> TryReserveCapacityAsync(
        WorkerIdentity worker,
        int workerAvailableSlots,
        int requestedSlots,
        TimeSpan reservationTtl,
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(requestedSlots);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(reservationTtl, TimeSpan.Zero);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        string opId = operationId.Trim();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            string nowIso = FormatIso(now);
            DateTimeOffset expiresAt = now + reservationTtl;
            string expiresIso = FormatIso(expiresAt);

            await using (SqliteCommand sweepCmd = conn.CreateCommand())
            {
                sweepCmd.Transaction = tx;
                sweepCmd.CommandText = """
                    DELETE FROM cluster_placement_reservation
                    WHERE is_bound = 0
                      AND expires_at_utc <= @now;
                    """;
                sweepCmd.Parameters.AddWithValue("@now", nowIso);
                await sweepCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand existingCmd = conn.CreateCommand())
            {
                existingCmd.Transaction = tx;
                existingCmd.CommandText = """
                    SELECT reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound
                    FROM cluster_placement_reservation
                    WHERE operation_id = @op_id;
                    """;
                existingCmd.Parameters.AddWithValue("@op_id", opId);
                await using SqliteDataReader reader = await existingCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    PlacementReservation existing = new(
                        reader.GetString(0),
                        new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
                        reader.GetInt32(3),
                        ParseIso(reader.GetString(4)),
                        reader.GetInt32(5) != 0);
                    await reader.CloseAsync().ConfigureAwait(false);
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return existing;
                }
            }

            long activeReserved = 0;
            await using (SqliteCommand sumCmd = conn.CreateCommand())
            {
                sumCmd.Transaction = tx;
                sumCmd.CommandText = """
                    SELECT COALESCE(SUM(reserved_slots), 0)
                    FROM cluster_placement_reservation
                    WHERE worker_id = @worker_id
                      AND worker_incarnation = @inc
                      AND (is_bound = 1 OR expires_at_utc > @now);
                    """;
                sumCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                sumCmd.Parameters.AddWithValue("@inc", worker.Incarnation);
                sumCmd.Parameters.AddWithValue("@now", nowIso);
                object? scalar = await sumCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                activeReserved = scalar is long l ? l : Convert.ToInt64(scalar ?? 0L, CultureInfo.InvariantCulture);
            }

            if (workerAvailableSlots - activeReserved < requestedSlots)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            string reservationId = $"res-{Guid.NewGuid():N}";
            await using (SqliteCommand insertCmd = conn.CreateCommand())
            {
                insertCmd.Transaction = tx;
                insertCmd.CommandText = """
                    INSERT INTO cluster_placement_reservation (
                        reservation_id, operation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound, updated_at_utc)
                    VALUES (
                        @res_id, @op_id, @worker_id, @inc, @slots, @expires, 0, @now);
                    """;
                insertCmd.Parameters.AddWithValue("@res_id", reservationId);
                insertCmd.Parameters.AddWithValue("@op_id", opId);
                insertCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                insertCmd.Parameters.AddWithValue("@inc", worker.Incarnation);
                insertCmd.Parameters.AddWithValue("@slots", requestedSlots);
                insertCmd.Parameters.AddWithValue("@expires", expiresIso);
                insertCmd.Parameters.AddWithValue("@now", nowIso);
                await insertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new PlacementReservation(reservationId, worker, requestedSlots, expiresAt, IsBound: false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);
            string nowIso = FormatIso(DateTimeOffset.UtcNow);

            PlacementReservation? bound = null;
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    UPDATE cluster_placement_reservation
                    SET is_bound = 1,
                        updated_at_utc = @now
                    WHERE reservation_id = @res_id
                      AND operation_id = @op_id
                      AND (is_bound = 1 OR expires_at_utc > @now)
                    RETURNING reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound;
                    """;
                cmd.Parameters.AddWithValue("@now", nowIso);
                cmd.Parameters.AddWithValue("@res_id", reservationId.Trim());
                cmd.Parameters.AddWithValue("@op_id", operationId.Trim());

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    bound = new PlacementReservation(
                        reader.GetString(0),
                        new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
                        reader.GetInt32(3),
                        ParseIso(reader.GetString(4)),
                        reader.GetInt32(5) != 0);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return bound;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReleaseReservationAsync(
        string reservationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = "DELETE FROM cluster_placement_reservation WHERE reservation_id = @res_id;";
            cmd.Parameters.AddWithValue("@res_id", reservationId.Trim());
            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return rows > 0;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepExpiredReservationsAsync(CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = await BeginImmediateTransactionAsync(conn, ct).ConfigureAwait(false);
            string nowIso = FormatIso(DateTimeOffset.UtcNow);

            int swept;
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    DELETE FROM cluster_placement_reservation
                    WHERE is_bound = 0
                      AND expires_at_utc <= @now;
                    """;
                cmd.Parameters.AddWithValue("@now", nowIso);
                swept = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return swept;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyDictionary<WorkerIdentity, int>> GetActiveReservedSlotsAsync(
        CancellationToken ct = default)
    {
        string nowIso = FormatIso(DateTimeOffset.UtcNow);
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT worker_id, worker_incarnation, COALESCE(SUM(reserved_slots), 0)
            FROM cluster_placement_reservation
            WHERE is_bound = 1 OR expires_at_utc > @now
            GROUP BY worker_id, worker_incarnation;
            """;
        cmd.Parameters.AddWithValue("@now", nowIso);

        Dictionary<WorkerIdentity, int> result = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            WorkerIdentity id = new(new WorkerId(reader.GetString(0)), reader.GetInt64(1));
            result[id] = Convert.ToInt32(reader.GetInt64(2), CultureInfo.InvariantCulture);
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> GetReservationByOperationIdAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        string nowIso = FormatIso(DateTimeOffset.UtcNow);
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound
            FROM cluster_placement_reservation
            WHERE operation_id = @op_id
              AND (is_bound = 1 OR expires_at_utc > @now);
            """;
        cmd.Parameters.AddWithValue("@op_id", operationId.Trim());
        cmd.Parameters.AddWithValue("@now", nowIso);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new PlacementReservation(
            reader.GetString(0),
            new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
            reader.GetInt32(3),
            ParseIso(reader.GetString(4)),
            reader.GetInt32(5) != 0);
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

    private async ValueTask<SqliteConnection> OpenConnectionAsync(CancellationToken ct)
    {
        SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        return conn;
    }

    private static ValueTask<SqliteTransaction> BeginImmediateTransactionAsync(
        SqliteConnection conn,
        CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        SqliteTransaction tx = conn.BeginTransaction(deferred: false);
        return ValueTask.FromResult(tx);
    }

    private static string FormatIso(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string raw) =>
        DateTimeOffset.Parse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime();
}
