using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Observability;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Authoritative multi-coordinator PostgreSQL 16 implementation of <see cref="IClusterCoordinator"/>
/// and <see cref="IClusterRebalanceStore"/> (<c>TECHNICAL-SPEC.md</c> §12.2–12.6, <c>R15</c>).
/// Enforces monotonic <see cref="OwnerEpoch"/> fencing, atomic partition lease acquisition/renewal,
/// durable <c>cluster.rebalance</c> journal transitions, and versioned <c>cluster.route_manifest</c> updates.
/// </summary>
public sealed class PostgresClusterCoordinator : IClusterCoordinator, IClusterPartitionRebalancer, IClusterRebalanceStore, IPlacementReservationStore, IAsyncDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly string _defaultShardId;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresClusterCoordinator"/>.
    /// </summary>
    public PostgresClusterCoordinator(string connectionString, string defaultShardId = "shard-0")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultShardId);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
        _defaultShardId = defaultShardId.Trim();
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresClusterCoordinator"/> wrapping an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresClusterCoordinator(NpgsqlDataSource dataSource, string defaultShardId = "shard-0")
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentException.ThrowIfNullOrWhiteSpace(defaultShardId);
        _dataSource = dataSource;
        _ownsDataSource = false;
        _defaultShardId = defaultShardId.Trim();
    }

    /// <summary>
    /// Applies idempotent Schema V4 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask<WorkerState> RegisterWorkerAsync(
        WorkerIdentity worker,
        IReadOnlyList<SpiderVersionId> pluginVersions,
        CancellationToken ct = default,
        string? zone = null)
    {
        ArgumentNullException.ThrowIfNull(pluginVersions);
        string? normalizedZone = string.IsNullOrWhiteSpace(zone) ? null : zone.Trim();

        string versionsJson = JsonSerializer.Serialize(
            pluginVersions.Select(static v => v.ToString()).ToArray(),
            JsonOptions);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        long? prevIncarnation = null;
        await using (NpgsqlCommand prevCmd = new("""
            SELECT incarnation
            FROM cluster.worker
            WHERE worker_id = @worker_id
            FOR UPDATE;
            """, conn, tx))
        {
            prevCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            object? prevObj = await prevCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (prevObj is long prevVal)
            {
                prevIncarnation = prevVal;
            }
        }

        int? registeredState = null;
        await using (NpgsqlCommand cmd = new("""
            INSERT INTO cluster.worker (
                worker_id, incarnation, zone, capabilities_json, plugin_versions_json, capacity_json,
                state, last_seen, telemetry_seq)
            VALUES (
                @worker_id, @incarnation, @zone, '{}'::jsonb, @versions::jsonb, '{}'::jsonb,
                @active, clock_timestamp(), 0)
            ON CONFLICT (worker_id) DO UPDATE SET
                incarnation = EXCLUDED.incarnation,
                zone = EXCLUDED.zone,
                plugin_versions_json = EXCLUDED.plugin_versions_json,
                state = CASE
                    WHEN EXCLUDED.incarnation > cluster.worker.incarnation
                      OR cluster.worker.state NOT IN (@draining, @offline) THEN @active
                    ELSE cluster.worker.state
                END,
                last_seen = clock_timestamp(),
                telemetry_seq = CASE
                    WHEN EXCLUDED.incarnation > cluster.worker.incarnation THEN 0
                    ELSE cluster.worker.telemetry_seq
                END,
                activity_json = CASE
                    WHEN EXCLUDED.incarnation > cluster.worker.incarnation THEN NULL
                    ELSE cluster.worker.activity_json
                END,
                telemetry_updated_at = CASE
                    WHEN EXCLUDED.incarnation > cluster.worker.incarnation THEN NULL
                    ELSE cluster.worker.telemetry_updated_at
                END
            WHERE EXCLUDED.incarnation >= cluster.worker.incarnation
            RETURNING state;
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            cmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
            cmd.Parameters.Add(new NpgsqlParameter("@zone", NpgsqlDbType.Text) { Value = (object?)normalizedZone ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@versions", versionsJson);
            cmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);
            cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
            cmd.Parameters.AddWithValue("@offline", (int)WorkerState.Offline);

            object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (scalar is int stateInt)
            {
                registeredState = stateInt;
            }
        }

        if (!registeredState.HasValue)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(
                $"Stale worker incarnation {worker.Incarnation} rejected for worker '{worker.WorkerId.Value}'.");
        }

        if (prevIncarnation.HasValue && worker.Incarnation > prevIncarnation.Value)
        {
            // Canonical global lock order: cluster.worker -> cluster.partition -> cluster.rebalance -> runtime.task.
            await using (NpgsqlCommand revokePartCmd = new("""
                UPDATE cluster.partition
                SET owner_id = NULL,
                    owner_incarnation = 0,
                    owner_epoch = owner_epoch + 1,
                    lease_until = NULL,
                    status = 'expired'
                WHERE owner_id = @worker_id
                  AND owner_incarnation < @incarnation;
                """, conn, tx))
            {
                revokePartCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                revokePartCmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                await revokePartCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            Dictionary<int, (string? OwnerId, long OwnerInc, long OwnerEpoch, string Status, bool IsUnexpired)> lockedParts = new();
            await using (NpgsqlCommand lockRebPartsCmd = new("""
                SELECT p.partition_id, p.owner_id, p.owner_incarnation, p.owner_epoch, p.status,
                       (p.lease_until IS NOT NULL AND p.lease_until > clock_timestamp()) AS is_unexpired
                FROM cluster.partition p
                WHERE p.partition_id IN (
                    SELECT DISTINCT r.partition_id
                    FROM cluster.rebalance r
                    WHERE r.phase <> @aborted
                      AND (
                            (r.old_owner = @worker_id AND r.source_incarnation > 0 AND r.source_incarnation < @incarnation)
                         OR (r.new_owner = @worker_id AND r.target_incarnation > 0 AND r.target_incarnation < @incarnation)
                      )
                )
                ORDER BY p.partition_id ASC
                FOR UPDATE OF p;
                """, conn, tx))
            {
                lockRebPartsCmd.Parameters.AddWithValue("@aborted", (int)RebalancePhase.Aborted);
                lockRebPartsCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                lockRebPartsCmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                await using NpgsqlDataReader partReader = await lockRebPartsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await partReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    lockedParts[partReader.GetInt32(0)] = (
                        partReader.IsDBNull(1) ? null : partReader.GetString(1),
                        partReader.GetInt64(2),
                        partReader.GetInt64(3),
                        partReader.GetString(4),
                        !partReader.IsDBNull(5) && partReader.GetBoolean(5));
                }
            }

            List<RebalanceOperationRecord> candidateRebalances = [];
            await using (NpgsqlCommand lockRebCmd = new("""
                SELECT r.operation_id, r.partition_id, r.old_owner, r.new_owner, r.old_epoch, r.new_epoch, r.phase, r.checkpoint_json, r.updated_at,
                       r.source_incarnation, r.source_epoch, r.target_incarnation
                FROM cluster.rebalance r
                WHERE r.phase <> @aborted
                  AND (
                        (r.old_owner = @worker_id AND r.source_incarnation > 0 AND r.source_incarnation < @incarnation)
                     OR (r.new_owner = @worker_id AND r.target_incarnation > 0 AND r.target_incarnation < @incarnation)
                  )
                ORDER BY r.operation_id ASC
                FOR UPDATE OF r;
                """, conn, tx))
            {
                lockRebCmd.Parameters.AddWithValue("@aborted", (int)RebalancePhase.Aborted);
                lockRebCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                lockRebCmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                await using NpgsqlDataReader rebReader = await lockRebCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await rebReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    candidateRebalances.Add(MapRebalance(rebReader));
                }
            }

            foreach (RebalanceOperationRecord reb in candidateRebalances)
            {
                bool hasPart = lockedParts.TryGetValue(reb.PartitionId.Value, out var part);
                bool isCompleted = reb.Phase == RebalancePhase.Active &&
                    hasPart &&
                    string.Equals(part.OwnerId, reb.NewOwner.Value, StringComparison.Ordinal) &&
                    part.OwnerEpoch >= reb.NewEpoch.Value;
                if (isCompleted)
                {
                    continue;
                }

                bool isPreCutover = reb.Phase is RebalancePhase.Active
                    or RebalancePhase.Draining
                    or RebalancePhase.Checkpointed
                    or RebalancePhase.Expired;
                bool isSourceRestart = reb.OldOwner.HasValue &&
                    string.Equals(reb.OldOwner.Value.Value, worker.WorkerId.Value, StringComparison.Ordinal) &&
                    reb.SourceIncarnation > 0 &&
                    reb.SourceIncarnation < worker.Incarnation;
                bool isTargetRestart = string.Equals(reb.NewOwner.Value, worker.WorkerId.Value, StringComparison.Ordinal) &&
                    reb.TargetIncarnation > 0 &&
                    reb.TargetIncarnation < worker.Incarnation;

                // Post-cutover (OwnerTransferred / Fenced / Recovering): old source restart MUST NOT abort new owner's completion.
                if (!isPreCutover && isSourceRestart && !isTargetRestart)
                {
                    continue;
                }

                await using (NpgsqlCommand abortSingleCmd = new("""
                    UPDATE cluster.rebalance
                    SET phase = @aborted,
                        updated_at = clock_timestamp()
                    WHERE operation_id = @op_id;
                    """, conn, tx))
                {
                    abortSingleCmd.Parameters.AddWithValue("@aborted", (int)RebalancePhase.Aborted);
                    abortSingleCmd.Parameters.AddWithValue("@op_id", reb.OperationId);
                    await abortSingleCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                if (isPreCutover && isTargetRestart && !isSourceRestart && hasPart)
                {
                    long srcEpoch = reb.SourceEpoch > 0 ? reb.SourceEpoch : reb.OldEpoch.Value;
                    bool sourceStillOwns = reb.OldOwner.HasValue &&
                        string.Equals(part.OwnerId, reb.OldOwner.Value.Value, StringComparison.Ordinal) &&
                        part.OwnerEpoch == srcEpoch &&
                        (reb.SourceIncarnation <= 0 || part.OwnerInc == reb.SourceIncarnation);

                    if (sourceStillOwns && part.IsUnexpired && part.Status is "draining" or "checkpointed")
                    {
                        await using NpgsqlCommand restoreCmd = new("""
                            UPDATE cluster.partition
                            SET status = 'active'
                            WHERE partition_id = @pid
                              AND owner_id = @owner
                              AND owner_incarnation = @inc
                              AND owner_epoch = @epoch
                              AND status IN ('draining', 'checkpointed');
                            """, conn, tx);
                        restoreCmd.Parameters.AddWithValue("@pid", reb.PartitionId.Value);
                        restoreCmd.Parameters.AddWithValue("@owner", reb.OldOwner!.Value.Value);
                        restoreCmd.Parameters.AddWithValue("@inc", part.OwnerInc);
                        restoreCmd.Parameters.AddWithValue("@epoch", part.OwnerEpoch);
                        await restoreCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                    else if (part.Status == "fenced" || (sourceStillOwns && !part.IsUnexpired && part.Status is "draining" or "checkpointed"))
                    {
                        await using NpgsqlCommand expirePartCmd = new("""
                            UPDATE cluster.partition
                            SET owner_id = NULL,
                                owner_incarnation = 0,
                                owner_epoch = owner_epoch + 1,
                                lease_until = NULL,
                                status = 'expired'
                            WHERE partition_id = @pid
                              AND owner_epoch = @epoch
                              AND status IN ('draining', 'checkpointed', 'fenced');
                            """, conn, tx);
                        expirePartCmd.Parameters.AddWithValue("@pid", reb.PartitionId.Value);
                        expirePartCmd.Parameters.AddWithValue("@epoch", part.OwnerEpoch);
                        await expirePartCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }
            }

            await using (NpgsqlCommand expireTasksCmd = new("""
                UPDATE runtime.task
                SET lease_until = clock_timestamp() - interval '1 millisecond'
                WHERE state IN (@leased, @running)
                  AND lease_owner = @worker_id
                  AND COALESCE(lease_owner_incarnation, 0) < @incarnation;
                """, conn, tx))
            {
                expireTasksCmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
                expireTasksCmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
                expireTasksCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                expireTasksCmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
                await expireTasksCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return (WorkerState)registeredState.Value;
    }

    /// <inheritdoc />
    public async ValueTask<bool> HeartbeatAsync(
        WorkerIdentity worker,
        long telemetrySequence,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE cluster.worker
            SET last_seen = clock_timestamp(),
                telemetry_seq = @seq
            WHERE worker_id = @worker_id
              AND incarnation = @incarnation
              AND telemetry_seq <= @seq
              AND state = @active;
            """, conn);
        cmd.Parameters.AddWithValue("@seq", telemetrySequence);
        cmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
        cmd.Parameters.AddWithValue("@incarnation", worker.Incarnation);
        cmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);
        int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows == 1;
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReportWorkerTelemetryAsync(
        WorkerTelemetryReport report,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(report);
        string activityJson = JsonSerializer.Serialize(report, JsonOptions);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE cluster.worker
            SET activity_json = @activity_json::jsonb,
                telemetry_updated_at = clock_timestamp(),
                telemetry_seq = @seq
            WHERE worker_id = @worker_id
              AND incarnation = @incarnation
              AND telemetry_seq < @seq;
            """, conn);
        cmd.Parameters.AddWithValue("@activity_json", activityJson);
        cmd.Parameters.AddWithValue("@seq", report.TelemetrySequence);
        cmd.Parameters.AddWithValue("@worker_id", report.WorkerId.Value);
        cmd.Parameters.AddWithValue("@incarnation", report.Incarnation);
        int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows == 1;
    }

    /// <inheritdoc />
    public async ValueTask<PartitionOwnership?> AcquirePartitionAsync(
        PartitionId partitionId,
        WorkerIdentity candidateOwner,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Canonical lock order: cluster.worker -> cluster.partition.
        // Require an existing Active registration row matching candidateOwner.Incarnation before touching cluster.partition.
        bool workerValid = false;
        await using (NpgsqlCommand workerCmd = new("""
            SELECT state, incarnation
            FROM cluster.worker
            WHERE worker_id = @owner
            FOR SHARE;
            """, conn, tx))
        {
            workerCmd.Parameters.AddWithValue("@owner", candidateOwner.WorkerId.Value);
            await using NpgsqlDataReader workerReader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await workerReader.ReadAsync(ct).ConfigureAwait(false))
            {
                WorkerState workerState = (WorkerState)workerReader.GetInt32(0);
                long workerIncarnation = workerReader.GetInt64(1);
                workerValid = workerState == WorkerState.Active && workerIncarnation == candidateOwner.Incarnation;
            }
        }

        if (!workerValid)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return null;
        }

        await EnsurePartitionRowAsync(conn, tx, partitionId, _defaultShardId, 1, ct).ConfigureAwait(false);

        await using NpgsqlCommand acquireCmd = new("""
            UPDATE cluster.partition
            SET owner_id = @owner,
                owner_incarnation = @inc,
                owner_epoch = CASE
                    WHEN owner_id = @owner
                     AND owner_incarnation = @inc
                     AND status = 'active'
                     AND lease_until IS NOT NULL
                     AND lease_until > clock_timestamp()
                    THEN owner_epoch
                    ELSE owner_epoch + 1
                END,
                lease_until = CASE
                    WHEN owner_id = @owner
                     AND owner_incarnation = @inc
                     AND status = 'active'
                     AND lease_until IS NOT NULL
                     AND lease_until > clock_timestamp()
                    THEN GREATEST(lease_until, clock_timestamp() + @ttl)
                    ELSE clock_timestamp() + @ttl
                END,
                status = 'active'
            WHERE partition_id = @pid
              AND (
                  owner_id IS NULL
                  OR lease_until IS NULL
                  OR lease_until <= clock_timestamp()
                  OR status = 'expired'
                  OR status = 'available'
                  OR (owner_id = @owner AND owner_incarnation = @inc AND status = 'active' AND lease_until > clock_timestamp())
              )
              AND EXISTS (
                  SELECT 1
                  FROM cluster.worker w
                  WHERE w.worker_id = @owner
                    AND w.incarnation = @inc
                    AND w.state = @active
              )
            RETURNING owner_id, owner_epoch, lease_until;
            """, conn, tx);
        acquireCmd.Parameters.AddWithValue("@owner", candidateOwner.WorkerId.Value);
        acquireCmd.Parameters.AddWithValue("@inc", candidateOwner.Incarnation);
        acquireCmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);
        acquireCmd.Parameters.Add(new NpgsqlParameter("@ttl", NpgsqlDbType.Interval) { Value = leaseDuration });
        acquireCmd.Parameters.AddWithValue("@pid", partitionId.Value);

        PartitionOwnership? ownership = null;
        await using (NpgsqlDataReader reader = await acquireCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                ownership = new PartitionOwnership(
                    partitionId,
                    new WorkerId(reader.GetString(0)),
                    new OwnerEpoch(reader.GetInt64(1)),
                    reader.GetFieldValue<DateTimeOffset>(2),
                    RebalancePhase.Active);
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return ownership;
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        bool workerValid = false;
        await using (NpgsqlCommand workerCmd = new("""
            SELECT state, incarnation
            FROM cluster.worker
            WHERE worker_id = @owner
            FOR SHARE;
            """, conn, tx))
        {
            workerCmd.Parameters.AddWithValue("@owner", currentOwner.WorkerId.Value);
            await using NpgsqlDataReader workerReader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await workerReader.ReadAsync(ct).ConfigureAwait(false))
            {
                WorkerState workerState = (WorkerState)workerReader.GetInt32(0);
                long workerIncarnation = workerReader.GetInt64(1);
                workerValid = workerState == WorkerState.Active && workerIncarnation == currentOwner.Incarnation;
            }
        }

        if (!workerValid)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return null;
        }

        await using NpgsqlCommand cmd = new("""
            UPDATE cluster.partition
            SET lease_until = clock_timestamp() + @ext
            WHERE partition_id = @pid
              AND owner_id = @owner
              AND owner_incarnation = @inc
              AND owner_epoch = @epoch
              AND status = 'active'
              AND lease_until > clock_timestamp()
              AND EXISTS (
                  SELECT 1
                  FROM cluster.worker w
                  WHERE w.worker_id = @owner
                    AND w.incarnation = @inc
                    AND w.state = @active
              )
            RETURNING owner_id, owner_epoch, lease_until;
            """, conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("@ext", NpgsqlDbType.Interval) { Value = leaseExtension });
        cmd.Parameters.AddWithValue("@pid", partitionId.Value);
        cmd.Parameters.AddWithValue("@owner", currentOwner.WorkerId.Value);
        cmd.Parameters.AddWithValue("@inc", currentOwner.Incarnation);
        cmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);
        cmd.Parameters.AddWithValue("@epoch", expectedEpoch.Value);

        PartitionOwnership? renewed = null;
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                renewed = new PartitionOwnership(
                    partitionId,
                    new WorkerId(reader.GetString(0)),
                    new OwnerEpoch(reader.GetInt64(1)),
                    reader.GetFieldValue<DateTimeOffset>(2),
                    RebalancePhase.Active);
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return renewed;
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Canonical lock order: cluster.worker -> cluster.partition.
        DateTimeOffset dbNow;
        await using (NpgsqlCommand nowCmd = new("SELECT clock_timestamp();", conn, tx))
        await using (NpgsqlDataReader nowReader = await nowCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            await nowReader.ReadAsync(ct).ConfigureAwait(false);
            dbNow = nowReader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime();
        }

        DateTimeOffset staleCutoff = dbNow - workerStaleThreshold;
        List<ActiveWorkerCandidate> activeWorkers = [];
        await using (NpgsqlCommand workersCmd = new("""
            SELECT worker_id, incarnation, zone, state, last_seen
            FROM cluster.worker
            ORDER BY worker_id ASC
            FOR SHARE;
            """, conn, tx))
        {
            await using NpgsqlDataReader reader = await workersCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                WorkerState state = (WorkerState)reader.GetInt32(3);
                long incarnation = reader.GetInt64(1);
                DateTimeOffset lastSeen = reader.GetFieldValue<DateTimeOffset>(4);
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
            await EnsurePartitionRowAsync(conn, tx, new PartitionId(p), _defaultShardId, 1, ct).ConfigureAwait(false);
        }

        Dictionary<int, (string? OwnerId, long OwnerIncarnation, long OwnerEpoch, DateTimeOffset? LeaseUntil, string Status)> currentByPid = new(partitionCount);
        await using (NpgsqlCommand partsCmd = new("""
            SELECT partition_id, owner_id, owner_incarnation, owner_epoch, lease_until, status
            FROM cluster.partition
            WHERE partition_id >= 0 AND partition_id < @partition_count
            ORDER BY partition_id ASC
            FOR UPDATE;
            """, conn, tx))
        {
            partsCmd.Parameters.AddWithValue("@partition_count", partitionCount);
            await using NpgsqlDataReader reader = await partsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                currentByPid[reader.GetInt32(0)] = (
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.GetInt64(2),
                    reader.GetInt64(3),
                    reader.IsDBNull(4) ? null : reader.GetFieldValue<DateTimeOffset>(4),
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

        DateTimeOffset targetLeaseUntil = dbNow + leaseDuration;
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
                                 cur.LeaseUntil.Value <= dbNow;

            if (needsTransfer)
            {
                await using NpgsqlCommand updCmd = new("""
                    UPDATE cluster.partition
                    SET owner_id = @owner,
                        owner_incarnation = @inc,
                        owner_epoch = owner_epoch + 1,
                        lease_until = @lease_until,
                        status = 'active'
                    WHERE partition_id = @pid
                    RETURNING owner_epoch, lease_until;
                    """, conn, tx);
                updCmd.Parameters.AddWithValue("@owner", target.WorkerId.Value);
                updCmd.Parameters.AddWithValue("@inc", target.Incarnation);
                updCmd.Parameters.Add(new NpgsqlParameter("@lease_until", NpgsqlDbType.TimestampTz) { Value = targetLeaseUntil });
                updCmd.Parameters.AddWithValue("@pid", p);

                await using NpgsqlDataReader reader = await updCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                await reader.ReadAsync(ct).ConfigureAwait(false);
                finalPartitions.Add(new PartitionOwnership(
                    new PartitionId(p),
                    target.WorkerId,
                    new OwnerEpoch(reader.GetInt64(0)),
                    reader.GetFieldValue<DateTimeOffset>(1),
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
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT partition_id, owner_id, owner_epoch, lease_until, status
            FROM cluster.partition
            ORDER BY partition_id ASC;
            """, conn);

        List<PartitionOwnership> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                reader.IsDBNull(3) ? DateTimeOffset.MinValue : reader.GetFieldValue<DateTimeOffset>(3),
                phase));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<PartitionOwnership> GetOrInitializePartitionAsync(
        PartitionId partitionId,
        string shardId,
        long routeVersion,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(shardId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        await EnsurePartitionRowAsync(conn, tx, partitionId, shardId.Trim(), routeVersion, ct).ConfigureAwait(false);

        await using NpgsqlCommand cmd = new("""
            SELECT owner_id, owner_epoch, lease_until, status
            FROM cluster.partition
            WHERE partition_id = @pid;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@pid", partitionId.Value);

        PartitionOwnership ownership;
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            await reader.ReadAsync(ct).ConfigureAwait(false);
            string owner = reader.IsDBNull(0) ? "__unassigned__" : reader.GetString(0);
            ownership = new PartitionOwnership(
                partitionId,
                new WorkerId(owner),
                new OwnerEpoch(reader.GetInt64(1)),
                reader.IsDBNull(2) ? DateTimeOffset.MinValue : reader.GetFieldValue<DateTimeOffset>(2),
                RebalancePhase.Active);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return ownership;
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord> BeginRebalanceAsync(
        RebalanceOperationRecord operation,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(operation);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Global lock order: cluster.worker -> cluster.partition -> cluster.rebalance.
        Dictionary<string, (WorkerState State, long Incarnation)> workers = await LockWorkersForShareAsync(
            conn,
            tx,
            [operation.OldOwner?.Value, operation.NewOwner.Value],
            ct).ConfigureAwait(false);

        if (!workers.TryGetValue(operation.NewOwner.Value, out var newWorker) ||
            newWorker.State != WorkerState.Active ||
            newWorker.Incarnation <= 0 ||
            (operation.TargetIncarnation > 0 && newWorker.Incarnation != operation.TargetIncarnation))
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(
                $"Target worker '{operation.NewOwner.Value}' must exist and be Active in cluster.worker before starting rebalance.");
        }

        await EnsurePartitionRowAsync(conn, tx, operation.PartitionId, _defaultShardId, 1, ct).ConfigureAwait(false);

        string? partOwnerId = null;
        long partOwnerInc = 0;
        await using (NpgsqlCommand lockPartCmd = new("""
            SELECT owner_id, owner_incarnation
            FROM cluster.partition
            WHERE partition_id = @pid
            FOR UPDATE;
            """, conn, tx))
        {
            lockPartCmd.Parameters.AddWithValue("@pid", operation.PartitionId.Value);
            await using NpgsqlDataReader reader = await lockPartCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                partOwnerId = reader.IsDBNull(0) ? null : reader.GetString(0);
                partOwnerInc = reader.GetInt64(1);
            }
        }

        RebalanceOperationRecord? existing = await ReadRebalanceAsync(conn, tx, operation.OperationId, forUpdate: true, ct)
            .ConfigureAwait(false);
        if (existing is not null)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return existing;
        }

        long sourceEpoch = operation.SourceEpoch > 0 ? operation.SourceEpoch : operation.OldEpoch.Value;
        long sourceInc = operation.SourceIncarnation;
        if (sourceInc <= 0 && operation.OldOwner.HasValue)
        {
            if (string.Equals(partOwnerId, operation.OldOwner.Value.Value, StringComparison.Ordinal) && partOwnerInc > 0)
            {
                sourceInc = partOwnerInc;
            }
            else if (workers.TryGetValue(operation.OldOwner.Value.Value, out var oldWorker))
            {
                sourceInc = oldWorker.Incarnation;
            }
        }

        long targetInc = operation.TargetIncarnation > 0 ? operation.TargetIncarnation : newWorker.Incarnation;

        await using (NpgsqlCommand cmd = new("""
            INSERT INTO cluster.rebalance (
                operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch, phase, checkpoint_json, updated_at,
                source_incarnation, source_epoch, target_incarnation)
            VALUES (
                @op_id, @pid, @old_owner, @new_owner, @old_epoch, @new_epoch, @phase, @cp, clock_timestamp(),
                @source_inc, @source_epoch, @target_inc);
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@op_id", operation.OperationId);
            cmd.Parameters.AddWithValue("@pid", operation.PartitionId.Value);
            cmd.Parameters.Add(new NpgsqlParameter("@old_owner", NpgsqlDbType.Text)
            {
                Value = operation.OldOwner.HasValue ? operation.OldOwner.Value.Value : DBNull.Value,
            });
            cmd.Parameters.AddWithValue("@new_owner", operation.NewOwner.Value);
            cmd.Parameters.AddWithValue("@old_epoch", operation.OldEpoch.Value);
            cmd.Parameters.AddWithValue("@new_epoch", operation.NewEpoch.Value);
            cmd.Parameters.AddWithValue("@phase", (int)operation.Phase);
            cmd.Parameters.Add(new NpgsqlParameter("@cp", NpgsqlDbType.Text)
            {
                Value = (object?)operation.CheckpointJson ?? DBNull.Value,
            });
            cmd.Parameters.AddWithValue("@source_inc", sourceInc);
            cmd.Parameters.AddWithValue("@source_epoch", sourceEpoch);
            cmd.Parameters.AddWithValue("@target_inc", targetInc);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        RebalanceOperationRecord inserted = (await ReadRebalanceAsync(conn, tx, operation.OperationId, forUpdate: false, ct)
            .ConfigureAwait(false))!;
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return inserted;
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord> AdvanceRebalanceAsync(
        string operationId,
        RebalancePhase expectedFrom,
        RebalancePhase nextPhase,
        string? checkpointJson,
        WorkerId? committedOwner = null,
        OwnerEpoch? expectedEpoch = null,
        OwnerEpoch? newEpoch = null,
        TimeSpan? leaseDuration = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        string opId = operationId.Trim();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        // Unlocked lookup to obtain worker IDs so the write transaction acquires locks in strict global order:
        // cluster.worker -> cluster.partition -> cluster.rebalance.
        RebalanceOperationRecord initialSnapshot = await ReadRebalanceAsync(conn, tx: null, opId, forUpdate: false, ct)
            .ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Rebalance operation '{operationId}' does not exist.");

        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        Dictionary<string, (WorkerState State, long Incarnation)> workers = await LockWorkersForShareAsync(
            conn,
            tx,
            [initialSnapshot.OldOwner?.Value, initialSnapshot.NewOwner.Value, committedOwner?.Value],
            ct).ConfigureAwait(false);

        string? dbOwnerId = null;
        long dbOwnerIncarnation = 0;
        long dbEpoch = 0;
        string dbStatus = "expired";
        bool dbLeaseUnexpired = false;
        await using (NpgsqlCommand lockPart = new("""
            SELECT owner_id, owner_incarnation, owner_epoch, status,
                   (lease_until IS NOT NULL AND lease_until > clock_timestamp()) AS is_unexpired
            FROM cluster.partition
            WHERE partition_id = @pid
            FOR UPDATE;
            """, conn, tx))
        {
            lockPart.Parameters.AddWithValue("@pid", initialSnapshot.PartitionId.Value);
            await using NpgsqlDataReader reader = await lockPart.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                dbOwnerId = reader.IsDBNull(0) ? null : reader.GetString(0);
                dbOwnerIncarnation = reader.GetInt64(1);
                dbEpoch = reader.GetInt64(2);
                dbStatus = reader.GetString(3);
                dbLeaseUnexpired = !reader.IsDBNull(4) && reader.GetBoolean(4);
            }
        }

        RebalanceOperationRecord current = await ReadRebalanceAsync(conn, tx, opId, forUpdate: true, ct)
            .ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Rebalance operation '{operationId}' does not exist.");

        if (current.Phase == RebalancePhase.Aborted)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException($"Rebalance '{operationId}' was already aborted or superseded.");
        }

        if (committedOwner.HasValue && committedOwner.Value != current.NewOwner)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(
                $"Rebalance '{operationId}' committedOwner '{committedOwner.Value.Value}' does not match journal NewOwner '{current.NewOwner.Value}'.");
        }

        if (newEpoch.HasValue && (newEpoch.Value != current.NewEpoch || newEpoch.Value.Value <= current.OldEpoch.Value))
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(
                $"Rebalance '{operationId}' newEpoch {newEpoch.Value.Value} must match journal NewEpoch {current.NewEpoch.Value} and exceed OldEpoch {current.OldEpoch.Value}.");
        }

        if (current.Phase == nextPhase)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current;
        }

        if (current.Phase != expectedFrom)
        {
            throw new InvalidStateTransitionException(
                $"Rebalance '{operationId}' expected phase {expectedFrom}, but persisted phase is {current.Phase}.");
        }

        RebalanceStateMachine.Transition(current.Phase, nextPhase);

        bool isCutoverTransition = nextPhase is RebalancePhase.OwnerTransferred or RebalancePhase.Fenced;
        bool isPreCutover = expectedFrom is RebalancePhase.Active or RebalancePhase.Draining or RebalancePhase.Checkpointed or RebalancePhase.Expired;
        if (isPreCutover && !isCutoverTransition && (committedOwner.HasValue || newEpoch.HasValue))
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(
                $"Rebalance '{operationId}' cannot pass cutover owner or newEpoch during pre-cutover phase transition {expectedFrom} -> {nextPhase}.");
        }

        WorkerId effectiveNewOwner = committedOwner ?? current.NewOwner;
        OwnerEpoch effectiveNewEpoch = newEpoch ?? current.NewEpoch;
        if (isCutoverTransition &&
            (effectiveNewOwner != current.NewOwner ||
             effectiveNewEpoch != current.NewEpoch ||
             effectiveNewEpoch.Value <= current.OldEpoch.Value))
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(
                $"Rebalance '{operationId}' cutover owner/epoch ({effectiveNewOwner.Value}, {effectiveNewEpoch.Value}) must match journal ({current.NewOwner.Value}, {current.NewEpoch.Value}) and exceed OldEpoch {current.OldEpoch.Value}.");
        }

        long authoritativeSourceEpoch = current.SourceEpoch > 0 ? current.SourceEpoch : current.OldEpoch.Value;
        long resolvedTargetIncarnation = dbOwnerIncarnation;

        async ValueTask AbortAndThrowAsync(string message)
        {
            await using (NpgsqlCommand abortCmd = new("""
                UPDATE cluster.rebalance
                SET phase = @aborted,
                    updated_at = clock_timestamp()
                WHERE operation_id = @op_id;
                """, conn, tx))
            {
                abortCmd.Parameters.AddWithValue("@aborted", (int)RebalancePhase.Aborted);
                abortCmd.Parameters.AddWithValue("@op_id", current.OperationId);
                await abortCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (isPreCutover)
            {
                bool validSourceStillOwns =
                    current.OldOwner.HasValue &&
                    string.Equals(dbOwnerId, current.OldOwner.Value.Value, StringComparison.Ordinal) &&
                    dbEpoch == authoritativeSourceEpoch &&
                    (current.SourceIncarnation <= 0 || dbOwnerIncarnation == current.SourceIncarnation) &&
                    workers.TryGetValue(dbOwnerId!, out var srcW) &&
                    srcW.State == WorkerState.Active &&
                    srcW.Incarnation == dbOwnerIncarnation &&
                    dbLeaseUnexpired;

                if (validSourceStillOwns && dbStatus is "draining" or "checkpointed")
                {
                    await using NpgsqlCommand restoreCmd = new("""
                        UPDATE cluster.partition
                        SET status = 'active'
                        WHERE partition_id = @pid
                          AND owner_id = @owner
                          AND owner_incarnation = @inc
                          AND owner_epoch = @epoch
                          AND status IN ('draining', 'checkpointed');
                        """, conn, tx);
                    restoreCmd.Parameters.AddWithValue("@pid", current.PartitionId.Value);
                    restoreCmd.Parameters.AddWithValue("@owner", dbOwnerId!);
                    restoreCmd.Parameters.AddWithValue("@inc", dbOwnerIncarnation);
                    restoreCmd.Parameters.AddWithValue("@epoch", dbEpoch);
                    await restoreCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
                else if (dbEpoch == authoritativeSourceEpoch &&
                         (dbStatus == "fenced" || (!validSourceStillOwns && dbStatus is "draining" or "checkpointed")))
                {
                    await using NpgsqlCommand expireCmd = new("""
                        UPDATE cluster.partition
                        SET owner_id = NULL,
                            owner_incarnation = 0,
                            owner_epoch = owner_epoch + 1,
                            lease_until = NULL,
                            status = 'expired'
                        WHERE partition_id = @pid
                          AND owner_epoch = @epoch
                          AND status IN ('draining', 'checkpointed', 'fenced');
                        """, conn, tx);
                    expireCmd.Parameters.AddWithValue("@pid", current.PartitionId.Value);
                    expireCmd.Parameters.AddWithValue("@epoch", dbEpoch);
                    await expireCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }
            else if (string.Equals(dbOwnerId, current.NewOwner.Value, StringComparison.Ordinal) &&
                     dbEpoch == current.NewEpoch.Value &&
                     dbStatus is "transferring" or "fenced" or "recovering")
            {
                bool targetStillValid =
                    workers.TryGetValue(current.NewOwner.Value, out var tgtW) &&
                    tgtW.State == WorkerState.Active &&
                    tgtW.Incarnation == dbOwnerIncarnation &&
                    (current.TargetIncarnation <= 0 || dbOwnerIncarnation == current.TargetIncarnation);

                if (!targetStillValid)
                {
                    await using NpgsqlCommand expireCmd = new("""
                        UPDATE cluster.partition
                        SET owner_id = NULL,
                            owner_incarnation = 0,
                            owner_epoch = owner_epoch + 1,
                            lease_until = NULL,
                            status = 'expired'
                        WHERE partition_id = @pid
                          AND owner_id = @owner
                          AND owner_epoch = @epoch
                          AND status IN ('transferring', 'fenced', 'recovering');
                        """, conn, tx);
                    expireCmd.Parameters.AddWithValue("@pid", current.PartitionId.Value);
                    expireCmd.Parameters.AddWithValue("@owner", current.NewOwner.Value);
                    expireCmd.Parameters.AddWithValue("@epoch", dbEpoch);
                    await expireCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            throw new InvalidStateTransitionException(message);
        }

        if (isPreCutover)
        {
            long requiredEpoch = expectedEpoch?.Value ?? authoritativeSourceEpoch;
            if (dbEpoch != requiredEpoch || dbEpoch != authoritativeSourceEpoch)
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} epoch mismatch: expected {requiredEpoch}, authoritative {dbEpoch}.")
                    .ConfigureAwait(false);
            }

            if (!workers.TryGetValue(current.NewOwner.Value, out (WorkerState State, long Incarnation) plannedTarget) ||
                plannedTarget.State != WorkerState.Active ||
                plannedTarget.Incarnation <= 0 ||
                (current.TargetIncarnation > 0 && plannedTarget.Incarnation != current.TargetIncarnation))
            {
                await AbortAndThrowAsync(
                    $"Target worker '{current.NewOwner.Value}' is missing, non-Active, or superseded prior to cutover.")
                    .ConfigureAwait(false);
            }

            bool statusAllowed = nextPhase switch
            {
                RebalancePhase.Draining => dbStatus is "active" or "draining",
                RebalancePhase.Checkpointed => dbStatus is "active" or "draining" or "checkpointed",
                RebalancePhase.OwnerTransferred => dbStatus is "active" or "draining" or "checkpointed",
                RebalancePhase.Expired => dbStatus is "active" or "draining" or "checkpointed" or "expired",
                RebalancePhase.Fenced => dbStatus is "active" or "draining" or "checkpointed" or "expired" or "fenced",
                _ => false,
            };
            if (!statusAllowed)
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} status '{dbStatus}' does not allow transition {expectedFrom} -> {nextPhase}.")
                    .ConfigureAwait(false);
            }

            bool isGracefulPhase = nextPhase is RebalancePhase.Draining or RebalancePhase.Checkpointed or RebalancePhase.OwnerTransferred;
            if (isGracefulPhase)
            {
                if (!current.OldOwner.HasValue || !string.Equals(dbOwnerId, current.OldOwner.Value.Value, StringComparison.Ordinal))
                {
                    await AbortAndThrowAsync(
                        $"Partition {current.PartitionId.Value} owner mismatch: expected '{current.OldOwner?.Value}', authoritative '{dbOwnerId}'.")
                        .ConfigureAwait(false);
                }
            }
            else if (current.OldOwner.HasValue && dbOwnerId is not null &&
                     !string.Equals(dbOwnerId, current.OldOwner.Value.Value, StringComparison.Ordinal))
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} owner mismatch: expected '{current.OldOwner.Value.Value}', authoritative '{dbOwnerId}'.")
                    .ConfigureAwait(false);
            }

            if (current.SourceIncarnation > 0 && dbOwnerId is not null && dbOwnerIncarnation != current.SourceIncarnation)
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} owner incarnation mismatch: expected {current.SourceIncarnation}, authoritative {dbOwnerIncarnation}.")
                    .ConfigureAwait(false);
            }

            if (dbOwnerId is not null)
            {
                if (!workers.TryGetValue(dbOwnerId, out (WorkerState State, long Incarnation) srcWorker) ||
                    srcWorker.Incarnation != dbOwnerIncarnation ||
                    (isGracefulPhase && srcWorker.State is not (WorkerState.Active or WorkerState.Draining)))
                {
                    await AbortAndThrowAsync(
                        $"Partition {current.PartitionId.Value} source worker '{dbOwnerId}' registration/incarnation/state fence rejected.")
                        .ConfigureAwait(false);
                }
            }

            if (isCutoverTransition)
            {
                if (!workers.TryGetValue(effectiveNewOwner.Value, out (WorkerState State, long Incarnation) tgtWorker) ||
                    tgtWorker.State != WorkerState.Active ||
                    tgtWorker.Incarnation <= 0 ||
                    (current.TargetIncarnation > 0 && tgtWorker.Incarnation != current.TargetIncarnation))
                {
                    await AbortAndThrowAsync(
                        $"Target worker '{effectiveNewOwner.Value}' is missing, non-Active, or superseded for cutover.")
                        .ConfigureAwait(false);
                }

                resolvedTargetIncarnation = tgtWorker.Incarnation;
            }
        }
        else
        {
            long requiredEpoch = expectedEpoch?.Value ?? current.NewEpoch.Value;
            if (dbEpoch != requiredEpoch || dbEpoch != current.NewEpoch.Value)
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} post-cutover epoch mismatch: expected {requiredEpoch}, authoritative {dbEpoch}.")
                    .ConfigureAwait(false);
            }

            if (!string.Equals(dbOwnerId, current.NewOwner.Value, StringComparison.Ordinal))
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} post-cutover owner mismatch: expected '{current.NewOwner.Value}', authoritative '{dbOwnerId}'.")
                    .ConfigureAwait(false);
            }

            bool statusAllowed = (expectedFrom, nextPhase) switch
            {
                (RebalancePhase.OwnerTransferred, RebalancePhase.Active) => dbStatus is "transferring" or "active",
                (RebalancePhase.Fenced, RebalancePhase.Recovering) => dbStatus is "fenced" or "recovering",
                (RebalancePhase.Recovering, RebalancePhase.Active) => dbStatus is "fenced" or "recovering" or "active",
                _ => false,
            };
            if (!statusAllowed)
            {
                await AbortAndThrowAsync(
                    $"Partition {current.PartitionId.Value} post-cutover status '{dbStatus}' does not allow {expectedFrom} -> {nextPhase}.")
                    .ConfigureAwait(false);
            }

            if (!workers.TryGetValue(current.NewOwner.Value, out (WorkerState State, long Incarnation) tgtWorker) ||
                tgtWorker.State != WorkerState.Active ||
                tgtWorker.Incarnation <= 0 ||
                tgtWorker.Incarnation != dbOwnerIncarnation ||
                (current.TargetIncarnation > 0 && dbOwnerIncarnation != current.TargetIncarnation))
            {
                await AbortAndThrowAsync(
                    $"Target worker '{current.NewOwner.Value}' failed post-cutover registration/incarnation check.")
                    .ConfigureAwait(false);
            }

            resolvedTargetIncarnation = tgtWorker.Incarnation;
        }

        string nextStatus = nextPhase switch
        {
            RebalancePhase.Draining => "draining",
            RebalancePhase.Checkpointed => "checkpointed",
            RebalancePhase.OwnerTransferred => "transferring",
            RebalancePhase.Expired => "expired",
            RebalancePhase.Fenced => "fenced",
            RebalancePhase.Recovering => "recovering",
            RebalancePhase.Active => "active",
            _ => "active",
        };

        if (isCutoverTransition)
        {
            TimeSpan ttl = leaseDuration ?? TimeSpan.FromSeconds(30);
            await using NpgsqlCommand updPart = new("""
                UPDATE cluster.partition
                SET owner_id = @owner,
                    owner_incarnation = @owner_inc,
                    owner_epoch = @new_epoch,
                    lease_until = clock_timestamp() + @ttl,
                    status = @status
                WHERE partition_id = @pid;
                """, conn, tx);
            updPart.Parameters.AddWithValue("@owner", effectiveNewOwner.Value);
            updPart.Parameters.AddWithValue("@owner_inc", resolvedTargetIncarnation);
            updPart.Parameters.AddWithValue("@new_epoch", effectiveNewEpoch.Value);
            updPart.Parameters.Add(new NpgsqlParameter("@ttl", NpgsqlDbType.Interval) { Value = ttl });
            updPart.Parameters.AddWithValue("@status", nextStatus);
            updPart.Parameters.AddWithValue("@pid", current.PartitionId.Value);
            await updPart.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        else if (!isPreCutover && leaseDuration.HasValue)
        {
            await using NpgsqlCommand updPostCutover = new("""
                UPDATE cluster.partition
                SET lease_until = clock_timestamp() + @ttl,
                    status = @status
                WHERE partition_id = @pid;
                """, conn, tx);
            updPostCutover.Parameters.Add(new NpgsqlParameter("@ttl", NpgsqlDbType.Interval) { Value = leaseDuration.Value });
            updPostCutover.Parameters.AddWithValue("@status", nextStatus);
            updPostCutover.Parameters.AddWithValue("@pid", current.PartitionId.Value);
            await updPostCutover.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        else
        {
            await using NpgsqlCommand updStatus = new("""
                UPDATE cluster.partition
                SET status = @status
                WHERE partition_id = @pid;
                """, conn, tx);
            updStatus.Parameters.AddWithValue("@status", nextStatus);
            updStatus.Parameters.AddWithValue("@pid", current.PartitionId.Value);
            await updStatus.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand updReb = new("""
            UPDATE cluster.rebalance
            SET phase = @phase,
                checkpoint_json = COALESCE(@cp, checkpoint_json),
                updated_at = clock_timestamp()
            WHERE operation_id = @op_id;
            """, conn, tx))
        {
            updReb.Parameters.AddWithValue("@phase", (int)nextPhase);
            updReb.Parameters.Add(new NpgsqlParameter("@cp", NpgsqlDbType.Text)
            {
                Value = (object?)checkpointJson ?? DBNull.Value,
            });
            updReb.Parameters.AddWithValue("@op_id", current.OperationId);
            await updReb.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        RebalanceOperationRecord updated = (await ReadRebalanceAsync(conn, tx, current.OperationId, forUpdate: false, ct)
            .ConfigureAwait(false))!;
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return updated;
    }

    /// <inheritdoc />
    public async ValueTask<RebalanceOperationRecord?> GetRebalanceAsync(string operationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadRebalanceAsync(conn, tx: null, operationId.Trim(), forUpdate: false, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RebalanceOperationRecord>> ListPendingRebalancesAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT r.operation_id, r.partition_id, r.old_owner, r.new_owner, r.old_epoch, r.new_epoch, r.phase, r.checkpoint_json, r.updated_at,
                   r.source_incarnation, r.source_epoch, r.target_incarnation
            FROM cluster.rebalance r
            JOIN cluster.partition p ON p.partition_id = r.partition_id
            WHERE r.phase <> @aborted
              AND (r.phase <> @active OR p.owner_epoch < r.new_epoch)
            ORDER BY r.updated_at ASC, r.operation_id ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@aborted", (int)RebalancePhase.Aborted);
        cmd.Parameters.AddWithValue("@active", (int)RebalancePhase.Active);

        List<RebalanceOperationRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(MapRebalance(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<ShardRouteManifest?> GetRouteManifestAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT route_revision, virtual_bucket_count, manifest_json, updated_at
            FROM cluster.route_manifest
            ORDER BY route_revision DESC
            LIMIT 1;
            """, conn);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        long rev = reader.GetInt64(0);
        int bucketCount = reader.GetInt32(1);
        ShardRouteEntry[] entries = JsonSerializer.Deserialize<ShardRouteEntry[]>(reader.GetString(2), JsonOptions)
            ?? Array.Empty<ShardRouteEntry>();
        Dictionary<int, ShardRouteEntry> map = entries.ToDictionary(static e => e.BucketId);
        return new ShardRouteManifest(rev, bucketCount, map, reader.GetFieldValue<DateTimeOffset>(3));
    }

    /// <inheritdoc />
    public async ValueTask<bool> SaveRouteManifestAsync(
        ShardRouteManifest manifest,
        long expectedPreviousRevision,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(manifest);

        string json = JsonSerializer.Serialize(
            manifest.Buckets.Values.OrderBy(static b => b.BucketId).ToArray(),
            JsonOptions);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        long currentRev = 0;
        await using (NpgsqlCommand curCmd = new("""
            SELECT COALESCE(MAX(route_revision), 0)
            FROM cluster.route_manifest;
            """, conn, tx))
        {
            currentRev = (long)(await curCmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
        }

        if (currentRev != expectedPreviousRevision || manifest.RouteRevision <= currentRev)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return false;
        }

        await using (NpgsqlCommand insCmd = new("""
            INSERT INTO cluster.route_manifest (route_revision, virtual_bucket_count, manifest_json, updated_at)
            VALUES (@rev, @buckets, @json, @updated_at)
            ON CONFLICT (route_revision) DO NOTHING;
            """, conn, tx))
        {
            insCmd.Parameters.AddWithValue("@rev", manifest.RouteRevision);
            insCmd.Parameters.AddWithValue("@buckets", manifest.VirtualBucketCount);
            insCmd.Parameters.AddWithValue("@json", json);
            insCmd.Parameters.AddWithValue("@updated_at", manifest.UpdatedAtUtc.ToUniversalTime());
            int rows = await insCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return rows == 1;
        }
    }

    private static async ValueTask EnsurePartitionRowAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        string shardId,
        long routeVersion,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            INSERT INTO cluster.partition (partition_id, route_version, shard_id, owner_id, owner_epoch, lease_until, status)
            VALUES (@pid, @rev, @shard, NULL, 0, NULL, 'expired')
            ON CONFLICT (partition_id) DO NOTHING;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@pid", partitionId.Value);
        cmd.Parameters.AddWithValue("@rev", routeVersion);
        cmd.Parameters.AddWithValue("@shard", shardId);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<Dictionary<string, (WorkerState State, long Incarnation)>> LockWorkersForShareAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IEnumerable<string?> workerIds,
        CancellationToken ct)
    {
        string[] orderedIds = workerIds
            .Where(static id => !string.IsNullOrWhiteSpace(id))
            .Select(static id => id!)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static id => id, StringComparer.Ordinal)
            .ToArray();

        Dictionary<string, (WorkerState State, long Incarnation)> result = new(StringComparer.Ordinal);
        if (orderedIds.Length == 0)
        {
            return result;
        }

        await using NpgsqlCommand cmd = new("""
            SELECT worker_id, state, incarnation
            FROM cluster.worker
            WHERE worker_id = ANY(@worker_ids)
            ORDER BY worker_id ASC
            FOR SHARE;
            """, conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("@worker_ids", NpgsqlDbType.Array | NpgsqlDbType.Text)
        {
            Value = orderedIds,
        });

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            result[reader.GetString(0)] = ((WorkerState)reader.GetInt32(1), reader.GetInt64(2));
        }

        return result;
    }

    private static async ValueTask<RebalanceOperationRecord?> ReadRebalanceAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        string operationId,
        bool forUpdate,
        CancellationToken ct)
    {
        string sql = """
            SELECT operation_id, partition_id, old_owner, new_owner, old_epoch, new_epoch, phase, checkpoint_json, updated_at,
                   source_incarnation, source_epoch, target_incarnation
            FROM cluster.rebalance
            WHERE operation_id = @op_id
            """ + (forUpdate ? " FOR UPDATE;" : ";");

        await using NpgsqlCommand cmd = new(sql, conn, tx);
        cmd.Parameters.AddWithValue("@op_id", operationId);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapRebalance(reader) : null;
    }

    private static RebalanceOperationRecord MapRebalance(NpgsqlDataReader reader) =>
        new(
            reader.GetString(0),
            new PartitionId(reader.GetInt32(1)),
            reader.IsDBNull(2) ? null : new WorkerId(reader.GetString(2)),
            new WorkerId(reader.GetString(3)),
            new OwnerEpoch(reader.GetInt64(4)),
            new OwnerEpoch(reader.GetInt64(5)),
            (RebalancePhase)reader.GetInt32(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.GetFieldValue<DateTimeOffset>(8),
            reader.GetInt64(9),
            reader.GetInt64(10),
            reader.GetInt64(11));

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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Serialize concurrent multi-coordinator reservations per worker identity using a transactional advisory lock.
        await using (NpgsqlCommand lockCmd = new(
            "SELECT pg_advisory_xact_lock(hashtext('maguire:placement:' || @worker_id || ':' || @inc::text));",
            conn,
            tx))
        {
            lockCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            lockCmd.Parameters.AddWithValue("@inc", worker.Incarnation);
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // Sweep expired unbound reservations for this worker OR for this operation_id (e.g. expired replay on another worker).
        await using (NpgsqlCommand sweepCmd = new("""
            DELETE FROM cluster.placement_reservation
            WHERE is_bound = FALSE
              AND expires_at_utc <= clock_timestamp()
              AND (
                  (worker_id = @worker_id AND worker_incarnation = @inc)
                  OR operation_id = @op_id
              );
            """, conn, tx))
        {
            sweepCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            sweepCmd.Parameters.AddWithValue("@inc", worker.Incarnation);
            sweepCmd.Parameters.AddWithValue("@op_id", opId);
            await sweepCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // Idempotent replay check for the same operation_id.
        await using (NpgsqlCommand existingCmd = new("""
            SELECT reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound
            FROM cluster.placement_reservation
            WHERE operation_id = @op_id
              AND (is_bound = TRUE OR expires_at_utc > clock_timestamp());
            """, conn, tx))
        {
            existingCmd.Parameters.AddWithValue("@op_id", opId);
            await using NpgsqlDataReader reader = await existingCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                PlacementReservation existing = new(
                    reader.GetString(0),
                    new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
                    reader.GetInt32(3),
                    reader.GetFieldValue<DateTimeOffset>(4),
                    reader.GetBoolean(5));
                await reader.CloseAsync().ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing;
            }
        }

        long activeReserved = 0;
        await using (NpgsqlCommand sumCmd = new("""
            SELECT COALESCE(SUM(reserved_slots), 0)
            FROM cluster.placement_reservation
            WHERE worker_id = @worker_id
              AND worker_incarnation = @inc
              AND (is_bound = TRUE OR expires_at_utc > clock_timestamp());
            """, conn, tx))
        {
            sumCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            sumCmd.Parameters.AddWithValue("@inc", worker.Incarnation);
            object? scalar = await sumCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            activeReserved = scalar is long l ? l : Convert.ToInt64(scalar ?? 0L);
        }

        if (workerAvailableSlots - activeReserved < requestedSlots)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return null;
        }

        string reservationId = $"res-{Guid.NewGuid():N}";
        object? expObj;
        await using (NpgsqlCommand insertCmd = new("""
            INSERT INTO cluster.placement_reservation (
                reservation_id, operation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound, updated_at_utc)
            VALUES (
                @res_id, @op_id, @worker_id, @inc, @slots, clock_timestamp() + @ttl, FALSE, clock_timestamp())
            ON CONFLICT (operation_id) DO NOTHING
            RETURNING expires_at_utc;
            """, conn, tx))
        {
            insertCmd.Parameters.AddWithValue("@res_id", reservationId);
            insertCmd.Parameters.AddWithValue("@op_id", opId);
            insertCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
            insertCmd.Parameters.AddWithValue("@inc", worker.Incarnation);
            insertCmd.Parameters.AddWithValue("@slots", requestedSlots);
            insertCmd.Parameters.Add(new NpgsqlParameter("@ttl", NpgsqlDbType.Interval) { Value = reservationTtl });
            expObj = await insertCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        }

        if (expObj is null or DBNull)
        {
            // Concurrent cross-worker reservation won the unique operation_id constraint: return it idempotently.
            PlacementReservation? racedExisting = null;
            await using (NpgsqlCommand reselectCmd = new("""
                SELECT reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound
                FROM cluster.placement_reservation
                WHERE operation_id = @op_id
                  AND (is_bound = TRUE OR expires_at_utc > clock_timestamp());
                """, conn, tx))
            {
                reselectCmd.Parameters.AddWithValue("@op_id", opId);
                await using NpgsqlDataReader reader = await reselectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    racedExisting = new PlacementReservation(
                        reader.GetString(0),
                        new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
                        reader.GetInt32(3),
                        reader.GetFieldValue<DateTimeOffset>(4),
                        reader.GetBoolean(5));
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return racedExisting;
        }

        DateTimeOffset expiresAt = expObj is DateTimeOffset dto ? dto : DateTimeOffset.UtcNow + reservationTtl;
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return new PlacementReservation(reservationId, worker, requestedSlots, expiresAt, IsBound: false);
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> BindReservationAsync(
        string reservationId,
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        string resId = reservationId.Trim();
        string opId = operationId.Trim();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        string? workerId = null;
        long workerIncarnation = 0;
        await using (NpgsqlCommand lookupCmd = new("""
            SELECT worker_id, worker_incarnation
            FROM cluster.placement_reservation
            WHERE reservation_id = @res_id;
            """, conn, tx))
        {
            lookupCmd.Parameters.AddWithValue("@res_id", resId);
            await using NpgsqlDataReader lookupReader = await lookupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await lookupReader.ReadAsync(ct).ConfigureAwait(false))
            {
                workerId = lookupReader.GetString(0);
                workerIncarnation = lookupReader.GetInt64(1);
            }
        }

        if (workerId is null)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return null;
        }

        // Serialize Bind against concurrent TryReserveCapacityAsync on the same worker to close READ COMMITTED TOCTOU.
        await using (NpgsqlCommand lockCmd = new(
            "SELECT pg_advisory_xact_lock(hashtext('maguire:placement:' || @worker_id || ':' || @inc::text));",
            conn,
            tx))
        {
            lockCmd.Parameters.AddWithValue("@worker_id", workerId);
            lockCmd.Parameters.AddWithValue("@inc", workerIncarnation);
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        PlacementReservation? bound = null;
        await using (NpgsqlCommand cmd = new("""
            UPDATE cluster.placement_reservation
            SET is_bound = TRUE,
                updated_at_utc = clock_timestamp()
            WHERE reservation_id = @res_id
              AND operation_id = @op_id
              AND (is_bound = TRUE OR expires_at_utc > clock_timestamp())
            RETURNING reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound;
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@res_id", resId);
            cmd.Parameters.AddWithValue("@op_id", opId);

            await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                bound = new PlacementReservation(
                    reader.GetString(0),
                    new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
                    reader.GetInt32(3),
                    reader.GetFieldValue<DateTimeOffset>(4),
                    reader.GetBoolean(5));
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return bound;
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReleaseReservationAsync(
        string reservationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reservationId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM cluster.placement_reservation
            WHERE reservation_id = @res_id;
            """, conn);
        cmd.Parameters.AddWithValue("@res_id", reservationId.Trim());
        int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepExpiredReservationsAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM cluster.placement_reservation
            WHERE is_bound = FALSE
              AND expires_at_utc <= clock_timestamp();
            """, conn);
        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyDictionary<WorkerIdentity, int>> GetActiveReservedSlotsAsync(
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT worker_id, worker_incarnation, COALESCE(SUM(reserved_slots), 0)
            FROM cluster.placement_reservation
            WHERE is_bound = TRUE OR expires_at_utc > clock_timestamp()
            GROUP BY worker_id, worker_incarnation;
            """, conn);

        Dictionary<WorkerIdentity, int> result = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            WorkerIdentity id = new(new WorkerId(reader.GetString(0)), reader.GetInt64(1));
            result[id] = Convert.ToInt32(reader.GetInt64(2));
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask<PlacementReservation?> GetReservationByOperationIdAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT reservation_id, worker_id, worker_incarnation, reserved_slots, expires_at_utc, is_bound
            FROM cluster.placement_reservation
            WHERE operation_id = @op_id
              AND (is_bound = TRUE OR expires_at_utc > clock_timestamp());
            """, conn);
        cmd.Parameters.AddWithValue("@op_id", operationId.Trim());

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new PlacementReservation(
            reader.GetString(0),
            new WorkerIdentity(new WorkerId(reader.GetString(1)), reader.GetInt64(2)),
            reader.GetInt32(3),
            reader.GetFieldValue<DateTimeOffset>(4),
            reader.GetBoolean(5));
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
