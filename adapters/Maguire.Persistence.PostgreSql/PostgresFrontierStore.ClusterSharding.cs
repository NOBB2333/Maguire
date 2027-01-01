using System.Globalization;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

public sealed partial class PostgresFrontierStore
{
    private static async ValueTask<long> ReadPendingShardTransferCountAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT COUNT(*)
            FROM frontier.shard_transfer
            WHERE run_id = @run_id AND status = 0;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        return (long)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    /// <inheritdoc />
    public async ValueTask EnqueueOutboxTransfersAsync(
        IReadOnlyList<ShardTransferRecord> transfers,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transfers);
        if (transfers.Count == 0)
        {
            return;
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        await InsertShardTransfersAsync(conn, tx, transfers, ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ShardTransferRecord>> ClaimPendingTransfersAsync(
        int maxBatch,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatch);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            WITH due AS (
                SELECT transfer_id
                FROM frontier.shard_transfer
                WHERE status = 0
                  AND (claimed_until IS NULL OR claimed_until <= clock_timestamp())
                ORDER BY transfer_id ASC
                LIMIT @max_batch
                FOR UPDATE SKIP LOCKED
            )
            UPDATE frontier.shard_transfer t
            SET claimed_until = clock_timestamp() + interval '15 seconds'
            FROM due
            WHERE t.transfer_id = due.transfer_id
            RETURNING t.transfer_id, t.run_id, t.source_task_id, t.source_shard_id, t.target_shard_id, t.target_partition_id,
                      t.dedup_scope_json, t.canonical_key, t.fingerprint_hi, t.fingerprint_lo, t.spec_json, t.status, t.created_at, t.acknowledged_at;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@max_batch", maxBatch);

        List<ShardTransferRecord> list = [];
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                DedupScope scope = DecodeDedupScope(reader.GetString(6));
                long fpHi = reader.GetInt64(8);
                long fpLo = reader.GetInt64(9);
                UInt128 fp = ((UInt128)unchecked((ulong)fpHi) << 64) | unchecked((ulong)fpLo);
                DedupKey dedupKey = new(scope, reader.GetFieldValue<byte[]>(7), fp);
                TaskSpec spec = TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(10));

                list.Add(new ShardTransferRecord(
                    reader.GetInt64(0),
                    new RunId(reader.GetInt64(1)),
                    new GlobalTaskId(reader.GetInt64(2)),
                    reader.GetString(3),
                    reader.GetString(4),
                    new PartitionId(reader.GetInt32(5)),
                    spec,
                    dedupKey,
                    (ShardTransferStatus)reader.GetInt32(11),
                    reader.GetFieldValue<DateTimeOffset>(12),
                    reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13)));
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        list.Sort(static (a, b) => a.TransferId.CompareTo(b.TransferId));
        return list;
    }

    /// <inheritdoc />
    public async ValueTask AcknowledgeTransfersAsync(
        IReadOnlyList<long> transferIds,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transferIds);
        if (transferIds.Count == 0)
        {
            return;
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE frontier.shard_transfer
            SET status = 1,
                acknowledged_at = clock_timestamp(),
                claimed_until = NULL
            WHERE transfer_id = ANY(@ids)
              AND status = 0;
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter("@ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
        {
            Value = transferIds.ToArray(),
        });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<TaskSubmissionReceipt> AcceptIncomingTransferAsync(
        ShardTransferRecord transfer,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(transfer);

        PreallocatedIdPool taskIdPool = await PreallocateIdsAsync("task", 1, ct).ConfigureAwait(false);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand ensureRunCmd = new("""
            INSERT INTO runtime.run (
                run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                discovered_count, duplicate_count, created_at, updated_at)
            VALUES (
                @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @state, NULL, 1, 1, FALSE, NULL, 0, 0, clock_timestamp(), clock_timestamp())
            ON CONFLICT (run_id) DO NOTHING;
            """, conn, tx))
        {
            ensureRunCmd.Parameters.AddWithValue("@run_id", transfer.RunId.Value);
            ensureRunCmd.Parameters.AddWithValue("@tenant_id", transfer.Task.TenantId.Value);
            ensureRunCmd.Parameters.AddWithValue("@solution_id", transfer.Task.SolutionId.Value);
            ensureRunCmd.Parameters.AddWithValue("@spider_id", transfer.Task.SpiderId.Value);
            ensureRunCmd.Parameters.AddWithValue("@package_id", transfer.Task.SpiderVersion.PackageId);
            ensureRunCmd.Parameters.AddWithValue("@spider_version", transfer.Task.SpiderVersion.Version);
            ensureRunCmd.Parameters.AddWithValue("@content_hash", transfer.Task.SpiderVersion.ContentHash);
            ensureRunCmd.Parameters.AddWithValue("@state", (int)RunState.Running);
            await ensureRunCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        // Canonical lock order: runtime.run (FOR SHARE) -> frontier.shard_transfer_inbox / runtime.task -> frontier.key_index.
        string? routingPolicyJson;
        await using (NpgsqlCommand lockRunCmd = new("""
            SELECT routing_policy_json
            FROM runtime.run
            WHERE run_id = @run_id
            FOR SHARE;
            """, conn, tx))
        {
            lockRunCmd.Parameters.AddWithValue("@run_id", transfer.RunId.Value);
            object? scalar = await lockRunCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            routingPolicyJson = scalar is string s ? s : null;
        }

        // Atomic inbox fence: INSERT ... ON CONFLICT DO NOTHING serializes concurrent coordinators
        // even when no inbox row exists yet (unlike SELECT ... FOR UPDATE on a missing row).
        int inboxInserted;
        await using (NpgsqlCommand inboxFenceCmd = new("""
            INSERT INTO frontier.shard_transfer_inbox (source_shard_id, transfer_id, target_task_id, accepted_at)
            VALUES (@src_shard, @transfer_id, 0, clock_timestamp())
            ON CONFLICT (source_shard_id, transfer_id) DO NOTHING;
            """, conn, tx))
        {
            inboxFenceCmd.Parameters.AddWithValue("@src_shard", transfer.SourceShardId);
            inboxFenceCmd.Parameters.AddWithValue("@transfer_id", transfer.TransferId);
            inboxInserted = await inboxFenceCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (inboxInserted == 0)
        {
            long existingTaskId = 0;
            await using (NpgsqlCommand readInboxCmd = new("""
                SELECT target_task_id
                FROM frontier.shard_transfer_inbox
                WHERE source_shard_id = @src_shard AND transfer_id = @transfer_id;
                """, conn, tx))
            {
                readInboxCmd.Parameters.AddWithValue("@src_shard", transfer.SourceShardId);
                readInboxCmd.Parameters.AddWithValue("@transfer_id", transfer.TransferId);
                object? scalar = await readInboxCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is long tid)
                {
                    existingTaskId = tid;
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            GlobalTaskId existing = new(existingTaskId);
            return new TaskSubmissionReceipt(
                existing,
                transfer.DedupKey,
                AcceptedAsNew: false,
                ExistingTaskId: existing);
        }

        IReadOnlyList<int>? eligiblePartitions = string.IsNullOrWhiteSpace(routingPolicyJson) || _options.PartitionCount <= 1
            ? null
            : await ResolveEligiblePartitionsInTxAsync(conn, tx, routingPolicyJson, ct).ConfigureAwait(false);

        (List<TaskSubmissionReceipt> receipts, int dupCount) = await InsertTasksWithDedupAsync(
            conn,
            tx,
            transfer.RunId,
            [new TaskSubmissionItem(transfer.Task, transfer.DedupKey)],
            taskIdPool,
            blockIds: null,
            blockOrdinals: null,
            ct,
            advisoryLocksAlreadyHeld: false,
            eligiblePartitions: eligiblePartitions).ConfigureAwait(false);

        int effectivePartition = eligiblePartitions is { Count: > 0 }
            ? eligiblePartitions[(int)((ulong)transfer.DedupKey.Fingerprint % (uint)eligiblePartitions.Count)]
            : transfer.TargetPartitionId.Value;
        int counterBucket = ComputeCounterShard(effectivePartition, receipts[0].TaskId.Value);
        await IncrementRunCountersAsync(conn, tx, transfer.RunId, counterBucket, 1, dupCount, ct).ConfigureAwait(false);

        TaskSubmissionReceipt receipt = receipts[0];
        await using (NpgsqlCommand inboxUpdateCmd = new("""
            UPDATE frontier.shard_transfer_inbox
            SET target_task_id = @target_task_id
            WHERE source_shard_id = @src_shard AND transfer_id = @transfer_id;
            """, conn, tx))
        {
            inboxUpdateCmd.Parameters.AddWithValue("@target_task_id", receipt.TaskId.Value);
            inboxUpdateCmd.Parameters.AddWithValue("@src_shard", transfer.SourceShardId);
            inboxUpdateCmd.Parameters.AddWithValue("@transfer_id", transfer.TransferId);
            await inboxUpdateCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return receipt;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<LeasedTask>> ClaimFencedAsync(
        TaskClaimRequest request,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.MaxBatch);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);

        if (request.Worker.WorkerId != expectedOwner)
        {
            return Array.Empty<LeasedTask>();
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        (bool partitionValid, _, string? workerZone) = await VerifyPartitionOwnershipFenceAsync(
            conn,
            tx,
            request.Partition,
            expectedOwner,
            expectedOwnerEpoch,
            ct,
            expectedOwnerIncarnation: request.Worker.Incarnation).ConfigureAwait(false);

        if (!partitionValid)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return Array.Empty<LeasedTask>();
        }

        List<Action> postCommit = [];
        IReadOnlyList<LeasedTask> claimed = await ClaimCoreAsync(
            conn,
            tx,
            request,
            leaseDuration,
            ct,
            fencedPartitionId: request.Partition,
            fencedOwnerEpoch: expectedOwnerEpoch,
            onCommitted: postCommit,
            workerAlreadyVerified: true,
            verifiedWorkerZone: workerZone).ConfigureAwait(false);
        if (claimed.Count == 0)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return claimed;
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        foreach (Action action in postCommit)
        {
            action();
        }

        return claimed;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchFencedAsync(
        PartitionId partitionId,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        IReadOnlyList<CommitBatchItem> items,
        IReadOnlyList<ShardTransferRecord>? outgoingTransfers = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return Array.Empty<CommitItemResult>();
        }

        int potentialChildCount = CountPotentialChildTasks(items);
        PreallocatedIdPool childIdPool = potentialChildCount > 0
            ? await PreallocateIdsAsync("task", potentialChildCount, ct).ConfigureAwait(false)
            : PreallocatedIdPool.Empty;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        (bool partitionValid, long ownerIncarnation, _) = await VerifyPartitionOwnershipFenceAsync(
            conn,
            tx,
            partitionId,
            expectedOwner,
            expectedOwnerEpoch,
            ct).ConfigureAwait(false);

        if (!partitionValid)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return items.Select(i => new CommitItemResult(
                i.TaskId,
                i.AttemptEpoch,
                Committed: false,
                RejectionReason: $"Partition {partitionId.Value} ownership/epoch fence rejected (owner={expectedOwner.Value}, epoch={expectedOwnerEpoch.Value})."))
                .ToArray();
        }

        Dictionary<long, (RunId RunId, TenantId TenantId, AttemptOutcomeKind OutcomeKind, string? RoutingPolicyJson)> committedParents = [];
        List<PostgresDatasetStore.ExtractedRow> deferredDatasetRows = [];
        IReadOnlyList<CommitItemResult> commitResults = await CommitBatchCoreAsync(
            conn,
            tx,
            items,
            childIdPool,
            ct,
            expectedPartitionId: partitionId,
            expectedLeaseOwner: expectedOwner,
            expectedLeaseOwnerIncarnation: ownerIncarnation > 0 ? ownerIncarnation : null,
            committedParents: committedParents,
            deferredDatasetRows: deferredDatasetRows).ConfigureAwait(false);

        if (commitResults.All(static r => !r.Committed))
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return commitResults;
        }

        if (outgoingTransfers is { Count: > 0 } && committedParents.Count > 0)
        {
            List<ShardTransferRecord> filtered = new(outgoingTransfers.Count);
            Dictionary<long, IReadOnlyList<int>?> eligiblePartitionsByRun = [];
            foreach (ShardTransferRecord transfer in outgoingTransfers)
            {
                if (committedParents.TryGetValue(transfer.SourceTaskId.Value, out var parent) &&
                    parent.OutcomeKind == AttemptOutcomeKind.Succeeded &&
                    transfer.RunId == parent.RunId &&
                    transfer.Task.TenantId == parent.TenantId)
                {
                    ShardTransferRecord effectiveTransfer = transfer;
                    if (_options.PartitionCount > 1 && !string.IsNullOrWhiteSpace(parent.RoutingPolicyJson))
                    {
                        if (!eligiblePartitionsByRun.TryGetValue(parent.RunId.Value, out IReadOnlyList<int>? eligiblePartitions))
                        {
                            eligiblePartitions = await ResolveEligiblePartitionsInTxAsync(conn, tx, parent.RoutingPolicyJson, ct)
                                .ConfigureAwait(false);
                            eligiblePartitionsByRun[parent.RunId.Value] = eligiblePartitions;
                        }

                        if (eligiblePartitions is { Count: > 0 })
                        {
                            int remappedPartitionId = eligiblePartitions[(int)((ulong)transfer.DedupKey.Fingerprint % (uint)eligiblePartitions.Count)];
                            effectiveTransfer = transfer with
                            {
                                TargetPartitionId = new PartitionId(remappedPartitionId),
                                TargetShardId = $"partition-{remappedPartitionId}",
                            };
                        }
                    }

                    filtered.Add(effectiveTransfer);
                }
            }

            if (filtered.Count > 0)
            {
                await InsertShardTransfersAsync(conn, tx, filtered, ct).ConfigureAwait(false);
            }
        }

        if (_options.BeforeCommitHook is not null)
        {
            await _options.BeforeCommitHook("CommitBatchFenced").ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        if (deferredDatasetRows.Count > 0)
        {
            await FlushDeferredDatasetRowsAsync(deferredDatasetRows, ct).ConfigureAwait(false);
        }

        return commitResults;
    }

    private static async ValueTask<(bool Valid, long OwnerIncarnation, string? Zone)> VerifyPartitionOwnershipFenceAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        PartitionId partitionId,
        WorkerId expectedOwner,
        OwnerEpoch expectedOwnerEpoch,
        CancellationToken ct,
        long? expectedOwnerIncarnation = null)
    {
        // Global lock order: cluster.worker -> cluster.partition -> runtime.run -> runtime.task.
        // Require an existing registration row in cluster.worker (unregistered workers MUST be rejected).
        long registeredWorkerIncarnation;
        string? workerZone;
        await using (NpgsqlCommand workerCmd = new("""
            SELECT state, incarnation, zone
            FROM cluster.worker
            WHERE worker_id = @owner
            FOR SHARE;
            """, conn, tx))
        {
            workerCmd.Parameters.AddWithValue("@owner", expectedOwner.Value);
            await using NpgsqlDataReader workerReader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await workerReader.ReadAsync(ct).ConfigureAwait(false))
            {
                return (false, 0, null);
            }

            WorkerState workerState = (WorkerState)workerReader.GetInt32(0);
            registeredWorkerIncarnation = workerReader.GetInt64(1);
            workerZone = workerReader.IsDBNull(2) ? null : workerReader.GetString(2);
            if (registeredWorkerIncarnation <= 0)
            {
                return (false, 0, null);
            }

            if (expectedOwnerIncarnation.HasValue)
            {
                if (workerState != WorkerState.Active || registeredWorkerIncarnation != expectedOwnerIncarnation.Value)
                {
                    return (false, 0, null);
                }
            }
            else if (workerState == WorkerState.Offline)
            {
                return (false, 0, null);
            }
        }

        await using NpgsqlCommand cmd = new("""
            SELECT p.owner_id, p.owner_epoch, p.status, p.lease_until > clock_timestamp(),
                   p.owner_incarnation
            FROM cluster.partition p
            WHERE p.partition_id = @pid
            FOR SHARE OF p;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@pid", partitionId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return (false, 0, null);
        }

        string? ownerId = reader.IsDBNull(0) ? null : reader.GetString(0);
        long epoch = reader.GetInt64(1);
        string status = reader.GetString(2);
        bool unexpired = !reader.IsDBNull(3) && reader.GetBoolean(3);
        long ownerIncarnation = reader.GetInt64(4);

        bool valid = string.Equals(ownerId, expectedOwner.Value, StringComparison.Ordinal)
            && epoch == expectedOwnerEpoch.Value
            && string.Equals(status, "active", StringComparison.OrdinalIgnoreCase)
            && unexpired
            && ownerIncarnation > 0
            && ownerIncarnation == registeredWorkerIncarnation
            && (!expectedOwnerIncarnation.HasValue || ownerIncarnation == expectedOwnerIncarnation.Value);
        return (valid, ownerIncarnation, workerZone);
    }

    private static async ValueTask InsertShardTransfersAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<ShardTransferRecord> transfers,
        CancellationToken ct)
    {
        await using NpgsqlBatch batch = new(conn, tx);
        foreach (ShardTransferRecord t in transfers)
        {
            string scopeJson = TaskSpecJsonCodec.EncodeDedupScope(t.DedupKey.Scope);
            (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(t.DedupKey.Fingerprint);
            byte[] specBytes = TaskSpecJsonCodec.Serialize(t.Task);

            NpgsqlBatchCommand cmd = new("""
                INSERT INTO frontier.shard_transfer (
                    run_id, source_task_id, source_shard_id, target_shard_id, target_partition_id,
                    dedup_scope_json, canonical_key, fingerprint_hi, fingerprint_lo, spec_json, status, created_at)
                VALUES (
                    @run_id, @src_task_id, @src_shard, @tgt_shard, @tgt_pid,
                    @scope_json, @canonical_key, @fp_hi, @fp_lo, @spec_json, 0, clock_timestamp());
                """);
            cmd.Parameters.AddWithValue("@run_id", t.RunId.Value);
            cmd.Parameters.AddWithValue("@src_task_id", t.SourceTaskId.Value);
            cmd.Parameters.AddWithValue("@src_shard", t.SourceShardId);
            cmd.Parameters.AddWithValue("@tgt_shard", t.TargetShardId);
            cmd.Parameters.AddWithValue("@tgt_pid", t.TargetPartitionId.Value);
            cmd.Parameters.AddWithValue("@scope_json", scopeJson);
            cmd.Parameters.AddWithValue("@canonical_key", t.DedupKey.CanonicalKeyBytes.ToArray());
            cmd.Parameters.AddWithValue("@fp_hi", fpHi);
            cmd.Parameters.AddWithValue("@fp_lo", fpLo);
            cmd.Parameters.AddWithValue("@spec_json", specBytes);
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static DedupScope DecodeDedupScope(string scopeJson)
    {
        string[] parts = JsonSerializer.Deserialize<string[]>(scopeJson)
            ?? throw new InvalidOperationException("Corrupted dedup scope JSON.");
        return new DedupScope(
            new TenantId(parts[0]),
            (DedupScopeKind)int.Parse(parts[1], CultureInfo.InvariantCulture),
            parts[2],
            parts[3],
            parts[4],
            parts[5]);
    }
}
