using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;

namespace Maguire.Persistence.PostgreSql;

public sealed partial class PostgresFrontierStore
{
    /// <inheritdoc />
    public async ValueTask<(SegmentManifestRecord Manifest, FrontierBlockRecord Block)> RegisterSegmentAndBlockAsync(
        RegisterBlockRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.EndOrdinalExclusive < request.StartOrdinal)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "EndOrdinalExclusive must be >= StartOrdinal.");
        }

        long totalCount = request.EndOrdinalExclusive - request.StartOrdinal;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand segCmd = new("""
            INSERT INTO frontier.segment_manifest (
                segment_id, partition_id, store_id, object_key, manifest_generation,
                format_version, layout_kind, record_count, byte_length, checksum_sha256,
                status, sealed_at, retiring_at)
            VALUES (
                @segment_id, @partition_id, @store_id, @object_key, 1,
                @format_version, @layout_kind, @record_count, @byte_length, @checksum,
                @status, @sealed_at, NULL)
            ON CONFLICT (segment_id) DO NOTHING;
            """, conn, tx))
        {
            segCmd.Parameters.AddWithValue("@segment_id", request.SegmentId.Value);
            segCmd.Parameters.AddWithValue("@partition_id", request.PartitionId);
            segCmd.Parameters.AddWithValue("@store_id", request.StoreId);
            segCmd.Parameters.AddWithValue("@object_key", request.ObjectKey);
            segCmd.Parameters.AddWithValue("@format_version", request.FormatVersion);
            segCmd.Parameters.AddWithValue("@layout_kind", (int)request.LayoutKind);
            segCmd.Parameters.AddWithValue("@record_count", totalCount);
            segCmd.Parameters.AddWithValue("@byte_length", request.SegmentByteLength);
            segCmd.Parameters.AddWithValue("@checksum", request.BlockDigest.Value);
            segCmd.Parameters.AddWithValue("@status", (int)SegmentLifecycleStatus.Active);
            segCmd.Parameters.AddWithValue("@sealed_at", request.SealedAtUtc.ToUniversalTime());
            await segCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand blkCmd = new("""
            INSERT INTO frontier.block (
                block_id, run_id, partition_id, segment_id, manifest_generation, layout_kind,
                start_ordinal, end_ordinal_exclusive, cursor_ordinal, total_count,
                expanded_count, cancelled_count, priority, due_at, block_digest, created_at, updated_at)
            VALUES (
                @block_id, @run_id, @partition_id, @segment_id, 1, @layout_kind,
                @start_ord, @end_ord, @start_ord, @total_count,
                0, 0, @priority, @due_at, @digest, clock_timestamp(), clock_timestamp())
            ON CONFLICT (block_id) DO NOTHING;
            """, conn, tx))
        {
            blkCmd.Parameters.AddWithValue("@block_id", request.BlockId.Value);
            blkCmd.Parameters.AddWithValue("@run_id", request.RunId.Value);
            blkCmd.Parameters.AddWithValue("@partition_id", request.PartitionId);
            blkCmd.Parameters.AddWithValue("@segment_id", request.SegmentId.Value);
            blkCmd.Parameters.AddWithValue("@layout_kind", (int)request.LayoutKind);
            blkCmd.Parameters.AddWithValue("@start_ord", request.StartOrdinal);
            blkCmd.Parameters.AddWithValue("@end_ord", request.EndOrdinalExclusive);
            blkCmd.Parameters.AddWithValue("@total_count", totalCount);
            blkCmd.Parameters.AddWithValue("@priority", request.Priority);
            blkCmd.Parameters.AddWithValue("@due_at", request.DueAtUtc.HasValue ? request.DueAtUtc.Value.ToUniversalTime() : DBNull.Value);
            blkCmd.Parameters.AddWithValue("@digest", request.BlockDigest.Value);
            await blkCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (_options.BeforeCommitHook is not null)
        {
            await _options.BeforeCommitHook("RegisterSegmentAndBlock").ConfigureAwait(false);
        }

        SegmentManifestRecord manifest = (await ReadSegmentManifestInternalAsync(conn, tx, request.SegmentId, ManifestRowLockMode.None, ct).ConfigureAwait(false))!;
        FrontierBlockRecord block = (await ReadBlockInternalAsync(conn, tx, request.BlockId, forUpdate: false, ct).ConfigureAwait(false))!;

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return (manifest, block);
    }

    /// <inheritdoc />
    public async ValueTask<FrontierBlockRecord?> GetBlockAsync(BlockId blockId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadBlockInternalAsync(conn, tx: null, blockId, forUpdate: false, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<FrontierBlockRecord>> ListUnexpandedBlocksAsync(
        int maxBlocks = 64,
        CancellationToken ct = default)
    {
        int clamped = Math.Clamp(maxBlocks, 1, 500);
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT b.block_id, b.run_id, b.partition_id, b.segment_id, b.manifest_generation, b.layout_kind,
                   b.start_ordinal, b.end_ordinal_exclusive, b.cursor_ordinal, b.total_count,
                   b.expanded_count, b.cancelled_count, b.priority, b.due_at, b.block_digest,
                   b.created_at, b.updated_at
            FROM frontier.block b
            INNER JOIN runtime.run r ON r.run_id = b.run_id
            WHERE r.state = @running
              AND b.cursor_ordinal < b.end_ordinal_exclusive
              AND (b.due_at IS NULL OR b.due_at <= clock_timestamp())
            ORDER BY b.priority DESC, b.block_id ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.AddWithValue("@running", (int)RunState.Running);
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<FrontierBlockRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new FrontierBlockRecord(
                new BlockId(reader.GetInt64(0)),
                new RunId(reader.GetInt64(1)),
                reader.GetInt32(2),
                new SegmentId(reader.GetInt64(3)),
                reader.GetInt64(4),
                (L3TaskLayoutKind)reader.GetInt32(5),
                reader.GetInt64(6),
                reader.GetInt64(7),
                reader.GetInt64(8),
                reader.GetInt64(9),
                reader.GetInt64(10),
                reader.GetInt64(11),
                reader.GetInt32(12),
                reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13),
                new AssetId(reader.GetString(14)),
                reader.GetFieldValue<DateTimeOffset>(15),
                reader.GetFieldValue<DateTimeOffset>(16)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifestRecord?> GetSegmentManifestAsync(SegmentId segmentId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadSegmentManifestInternalAsync(conn, tx: null, segmentId, ManifestRowLockMode.None, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask RecordOrdinalOverrideAsync(
        BlockId blockId,
        long localOrdinal,
        BlockOverrideKind kind,
        int? newPriority = null,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(localOrdinal);
        if (kind == BlockOverrideKind.PriorityOverride && !newPriority.HasValue)
        {
            throw new ArgumentException("PriorityOverride requires a non-null newPriority.", nameof(newPriority));
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        FrontierBlockRecord block = await ReadBlockInternalAsync(conn, tx, blockId, forUpdate: true, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Frontier block '{blockId}' does not exist.");

        if (localOrdinal < block.StartOrdinal || localOrdinal >= block.EndOrdinalExclusive)
        {
            throw new ArgumentOutOfRangeException(
                nameof(localOrdinal),
                $"Ordinal {localOrdinal} is outside block range [{block.StartOrdinal}, {block.EndOrdinalExclusive}).");
        }

        await using (NpgsqlCommand upsertCmd = new("""
            INSERT INTO frontier.block_override (block_id, local_ordinal, override_kind, new_priority, updated_at)
            VALUES (@block_id, @ordinal, @kind, @priority, clock_timestamp())
            ON CONFLICT (block_id, local_ordinal) DO UPDATE SET
                override_kind = EXCLUDED.override_kind,
                new_priority = EXCLUDED.new_priority,
                updated_at = clock_timestamp();
            """, conn, tx))
        {
            upsertCmd.Parameters.AddWithValue("@block_id", blockId.Value);
            upsertCmd.Parameters.AddWithValue("@ordinal", localOrdinal);
            upsertCmd.Parameters.AddWithValue("@kind", (int)kind);
            upsertCmd.Parameters.AddWithValue("@priority", newPriority.HasValue ? newPriority.Value : DBNull.Value);
            await upsertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (kind == BlockOverrideKind.Cancel)
        {
            await using NpgsqlCommand cancelTaskCmd = new("""
                UPDATE runtime.task
                SET state = @cancelled,
                    updated_at = clock_timestamp()
                WHERE block_id = @block_id
                  AND block_ordinal = @ordinal
                  AND state IN (@ready, @retry_wait, @blocked);
                """, conn, tx);
            cancelTaskCmd.Parameters.AddWithValue("@cancelled", (int)TaskState.Cancelled);
            cancelTaskCmd.Parameters.AddWithValue("@block_id", blockId.Value);
            cancelTaskCmd.Parameters.AddWithValue("@ordinal", localOrdinal);
            cancelTaskCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            cancelTaskCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
            cancelTaskCmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
            int affected = await cancelTaskCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

            if (affected > 0)
            {
                await using NpgsqlCommand incCancelCmd = new("""
                    UPDATE frontier.block
                    SET cancelled_count = cancelled_count + @delta,
                        updated_at = clock_timestamp()
                    WHERE block_id = @block_id;
                    """, conn, tx);
                incCancelCmd.Parameters.AddWithValue("@delta", affected);
                incCancelCmd.Parameters.AddWithValue("@block_id", blockId.Value);
                await incCancelCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }
        else if (kind == BlockOverrideKind.PriorityOverride && newPriority.HasValue)
        {
            long? existingTaskId = null;
            byte[]? existingSpecBytes = null;
            await using (NpgsqlCommand readTaskCmd = new("""
                SELECT task_id, spec_json
                FROM runtime.task
                WHERE block_id = @block_id AND block_ordinal = @ordinal;
                """, conn, tx))
            {
                readTaskCmd.Parameters.AddWithValue("@block_id", blockId.Value);
                readTaskCmd.Parameters.AddWithValue("@ordinal", localOrdinal);
                await using NpgsqlDataReader reader = await readTaskCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existingTaskId = reader.GetInt64(0);
                    existingSpecBytes = reader.GetFieldValue<byte[]>(1);
                }

                await reader.CloseAsync().ConfigureAwait(false);
            }

            if (existingTaskId.HasValue && existingSpecBytes is not null)
            {
                TaskSpec updatedSpec = WithPriority(TaskSpecJsonCodec.Deserialize(existingSpecBytes), newPriority.Value);
                byte[] updatedJson = TaskSpecJsonCodec.Serialize(updatedSpec);

                await using NpgsqlCommand updTaskCmd = new("""
                    UPDATE runtime.task
                    SET priority_bucket = @priority,
                        spec_json = @spec_json,
                        updated_at = clock_timestamp()
                    WHERE task_id = @task_id
                      AND state IN (@ready, @retry_wait, @blocked);
                    """, conn, tx);
                updTaskCmd.Parameters.AddWithValue("@priority", newPriority.Value);
                updTaskCmd.Parameters.AddWithValue("@spec_json", updatedJson);
                updTaskCmd.Parameters.AddWithValue("@task_id", existingTaskId.Value);
                updTaskCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                updTaskCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
                updTaskCmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
                await updTaskCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<BlockExpansionBatchResult> ExpandNextBatchAsync(
        RunId runId,
        BlockId blockId,
        int batchSize,
        IL3BlockTaskSource taskSource,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentNullException.ThrowIfNull(taskSource);

        FrontierBlockRecord? snapshotBlock;
        SegmentManifestRecord? manifest;
        await using (NpgsqlConnection readConn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        {
            snapshotBlock = await ReadBlockInternalAsync(readConn, tx: null, blockId, forUpdate: false, ct).ConfigureAwait(false);
            if (snapshotBlock is null)
            {
                throw new InvalidOperationException($"Frontier block '{blockId}' does not exist.");
            }

            if (snapshotBlock.CursorOrdinal >= snapshotBlock.EndOrdinalExclusive)
            {
                return new BlockExpansionBatchResult(blockId, snapshotBlock.CursorOrdinal, snapshotBlock.CursorOrdinal, 0, 0, 0, []);
            }

            manifest = await ReadSegmentManifestInternalAsync(readConn, tx: null, snapshotBlock.SegmentId, ManifestRowLockMode.None, ct).ConfigureAwait(false)
                ?? throw new InvalidOperationException($"Segment manifest '{snapshotBlock.SegmentId}' does not exist.");
        }

        int requestedCount = (int)Math.Min(batchSize, snapshotBlock.EndOrdinalExclusive - snapshotBlock.CursorOrdinal);
        IReadOnlyList<L3MaterializedTask> readItems = await taskSource
            .ReadRangeAsync(runId, manifest, snapshotBlock.CursorOrdinal, requestedCount, ct)
            .ConfigureAwait(false);

        PreallocatedIdPool taskIdPool = await PreallocateIdsAsync("task", batchSize, ct).ConfigureAwait(false);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Canonical lock order: runtime.run FOR SHARE -> frontier.block FOR UPDATE -> runtime.task.
        // Abort cleanly without materializing tasks if the Run is already Cancelled, Cancelling, or terminal!
        RunRecord run = await RequireRunForShareAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new BlockExpansionBatchResult(blockId, snapshotBlock.CursorOrdinal, snapshotBlock.CursorOrdinal, 0, 0, 0, []);
        }

        FrontierBlockRecord authBlock = await ReadBlockInternalAsync(conn, tx, blockId, forUpdate: true, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Frontier block '{blockId}' does not exist.");

        if (authBlock.CursorOrdinal >= authBlock.EndOrdinalExclusive)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new BlockExpansionBatchResult(blockId, authBlock.CursorOrdinal, authBlock.CursorOrdinal, 0, 0, 0, []);
        }

        long batchStart = authBlock.CursorOrdinal;
        long batchEnd = Math.Min(authBlock.EndOrdinalExclusive, batchStart + batchSize);

        // If another concurrent expander advanced authBlock.CursorOrdinal past snapshotBlock.CursorOrdinal, re-read exact range.
        if (batchStart != snapshotBlock.CursorOrdinal)
        {
            int reCount = checked((int)(batchEnd - batchStart));
            readItems = await taskSource.ReadRangeAsync(runId, manifest, batchStart, reCount, ct).ConfigureAwait(false);
        }

        Dictionary<long, (BlockOverrideKind Kind, int? NewPriority)> overrides =
            await ReadBlockOverridesAsync(conn, tx, blockId, batchStart, batchEnd, ct).ConfigureAwait(false);

        List<TaskSubmissionItem> toInsert = [];
        List<long> blockIds = [];
        List<long> blockOrdinals = [];
        int skippedCancelled = 0;
        long actualProcessed = 0;

        foreach (L3MaterializedTask item in readItems)
        {
            if (item.LocalOrdinal < batchStart || item.LocalOrdinal >= batchEnd)
            {
                continue;
            }

            actualProcessed++;
            if (overrides.TryGetValue(item.LocalOrdinal, out var ov))
            {
                if (ov.Kind == BlockOverrideKind.Cancel)
                {
                    skippedCancelled++;
                    continue;
                }

                if (ov.Kind == BlockOverrideKind.PriorityOverride && ov.NewPriority.HasValue)
                {
                    TaskSpec reprioritized = WithPriority(item.Spec, ov.NewPriority.Value);
                    DedupKey dedupKey = item.PrecomputedDedupKey ?? BuildFallbackTaskDedupKey(runId, reprioritized);
                    toInsert.Add(new TaskSubmissionItem(reprioritized, dedupKey));
                    blockIds.Add(blockId.Value);
                    blockOrdinals.Add(item.LocalOrdinal);
                    continue;
                }
            }

            DedupKey key = item.PrecomputedDedupKey ?? BuildFallbackTaskDedupKey(runId, item.Spec);
            toInsert.Add(new TaskSubmissionItem(item.Spec, key));
            blockIds.Add(blockId.Value);
            blockOrdinals.Add(item.LocalOrdinal);
        }

        long newCursor = batchStart + actualProcessed;
        int materializedCount = 0;
        int dedupCount = 0;
        List<GlobalTaskId> materializedIds = [];

        if (toInsert.Count > 0)
        {
            (List<TaskSubmissionReceipt> receipts, int dups) = await InsertTasksWithDedupAsync(
                conn,
                tx,
                runId,
                toInsert,
                taskIdPool,
                blockIds,
                blockOrdinals,
                ct).ConfigureAwait(false);

            dedupCount = dups;
            foreach (TaskSubmissionReceipt receipt in receipts)
            {
                if (receipt.AcceptedAsNew)
                {
                    materializedCount++;
                    materializedIds.Add(receipt.TaskId);
                }
            }

            int counterBucket = ComputeCounterShard(0, blockId.Value);
            await IncrementRunCountersAsync(conn, tx, runId, counterBucket, toInsert.Count, dedupCount, ct).ConfigureAwait(false);
        }

        if (_options.BeforeCommitHook is not null)
        {
            await _options.BeforeCommitHook("ExpandNextBatch").ConfigureAwait(false);
        }

        await using (NpgsqlCommand updBlock = new("""
            UPDATE frontier.block
            SET cursor_ordinal = @cursor,
                expanded_count = expanded_count + @processed,
                cancelled_count = cancelled_count + @cancelled,
                updated_at = clock_timestamp()
            WHERE block_id = @block_id;
            """, conn, tx))
        {
            updBlock.Parameters.AddWithValue("@cursor", newCursor);
            updBlock.Parameters.AddWithValue("@processed", actualProcessed);
            updBlock.Parameters.AddWithValue("@cancelled", skippedCancelled);
            updBlock.Parameters.AddWithValue("@block_id", blockId.Value);
            await updBlock.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new BlockExpansionBatchResult(
            blockId,
            batchStart,
            newCursor,
            materializedCount,
            skippedCancelled,
            dedupCount,
            materializedIds);
    }

    private static readonly TimeSpan DefaultSegmentReadLeaseDuration = TimeSpan.FromMinutes(5);

    private enum ManifestRowLockMode
    {
        None = 0,
        ForShare = 1,
        ForUpdate = 2,
    }

    /// <inheritdoc />
    public ValueTask<SegmentReadLeaseRecord?> AcquireSegmentReadLeaseAsync(
        SegmentId segmentId,
        CancellationToken ct = default) =>
        AcquireSegmentReadLeaseAsync(segmentId, DefaultSegmentReadLeaseDuration, ct);

    /// <inheritdoc />
    public async ValueTask<SegmentReadLeaseRecord?> AcquireSegmentReadLeaseAsync(
        SegmentId segmentId,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), "Segment read lease duration must be positive.");
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Lock frontier.segment_manifest FOR SHARE so concurrent SwitchSegmentManifestAtomicallyAsync (FOR UPDATE)
        // cannot advance manifest_generation between our manifest read and segment_read_lease insert (eliminates TOCTOU!).
        SegmentManifestRecord? manifest = await ReadSegmentManifestInternalAsync(conn, tx, segmentId, ManifestRowLockMode.ForShare, ct)
            .ConfigureAwait(false);
        if (manifest is null || manifest.Status == SegmentLifecycleStatus.Retired)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return null;
        }

        await using NpgsqlCommand cmd = new("""
            INSERT INTO frontier.segment_read_lease (segment_id, manifest_generation, acquired_at, lease_until_utc)
            VALUES (@seg_id, @gen, clock_timestamp(), clock_timestamp() + @lease_ttl)
            RETURNING lease_id, lease_until_utc;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@seg_id", segmentId.Value);
        cmd.Parameters.AddWithValue("@gen", manifest.ManifestGeneration);
        cmd.Parameters.AddWithValue("@lease_ttl", leaseDuration);

        long leaseId;
        DateTimeOffset leaseUntilUtc;
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                throw new InvalidOperationException("Failed to insert frontier.segment_read_lease.");
            }

            leaseId = reader.GetInt64(0);
            leaseUntilUtc = reader.GetFieldValue<DateTimeOffset>(1);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new SegmentReadLeaseRecord(
            leaseId,
            segmentId,
            manifest.ManifestGeneration,
            manifest.StoreId,
            manifest.ObjectKey,
            manifest.ByteLength,
            manifest.Checksum,
            leaseUntilUtc);
    }

    /// <inheritdoc />
    public async ValueTask<bool> RenewSegmentReadLeaseAsync(
        long leaseId,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), "Segment read lease duration must be positive.");
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE frontier.segment_read_lease
            SET lease_until_utc = clock_timestamp() + @lease_ttl
            WHERE lease_id = @lease_id
              AND (lease_until_utc IS NULL OR lease_until_utc > clock_timestamp());
            """, conn);
        cmd.Parameters.AddWithValue("@lease_ttl", leaseDuration);
        cmd.Parameters.AddWithValue("@lease_id", leaseId);
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    /// <inheritdoc />
    public async ValueTask ReleaseSegmentReadLeaseAsync(long leaseId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("DELETE FROM frontier.segment_read_lease WHERE lease_id = @lease_id;", conn);
        cmd.Parameters.AddWithValue("@lease_id", leaseId);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifestRecord?> SwitchSegmentManifestAtomicallyAsync(
        SwitchSegmentManifestRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        SegmentManifestRecord? current = await ReadSegmentManifestInternalAsync(conn, tx, request.SegmentId, ManifestRowLockMode.ForUpdate, ct)
            .ConfigureAwait(false);
        if (current is null || current.ManifestGeneration != request.ExpectedManifestGeneration)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return null;
        }

        await using (NpgsqlCommand retireCmd = new("""
            INSERT INTO frontier.segment_retirement (segment_id, manifest_generation, store_id, object_key, retired_at)
            VALUES (@seg_id, @gen, @store_id, @object_key, clock_timestamp());
            """, conn, tx))
        {
            retireCmd.Parameters.AddWithValue("@seg_id", current.SegmentId.Value);
            retireCmd.Parameters.AddWithValue("@gen", current.ManifestGeneration);
            retireCmd.Parameters.AddWithValue("@store_id", current.StoreId);
            retireCmd.Parameters.AddWithValue("@object_key", current.ObjectKey);
            await retireCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        long nextGen = current.ManifestGeneration + 1;
        await using (NpgsqlCommand updCmd = new("""
            UPDATE frontier.segment_manifest
            SET store_id = @store_id,
                object_key = @object_key,
                manifest_generation = @next_gen,
                record_count = @record_count,
                byte_length = @byte_length,
                checksum_sha256 = @checksum,
                sealed_at = @sealed_at
            WHERE segment_id = @seg_id
              AND manifest_generation = @expected_gen;
            """, conn, tx))
        {
            updCmd.Parameters.AddWithValue("@store_id", request.NewStoreId);
            updCmd.Parameters.AddWithValue("@object_key", request.NewObjectKey);
            updCmd.Parameters.AddWithValue("@next_gen", nextGen);
            updCmd.Parameters.AddWithValue("@record_count", request.NewRecordCount);
            updCmd.Parameters.AddWithValue("@byte_length", request.NewByteLength);
            updCmd.Parameters.AddWithValue("@checksum", request.NewChecksum.Value);
            updCmd.Parameters.AddWithValue("@sealed_at", request.SealedAtUtc.ToUniversalTime());
            updCmd.Parameters.AddWithValue("@seg_id", request.SegmentId.Value);
            updCmd.Parameters.AddWithValue("@expected_gen", request.ExpectedManifestGeneration);
            await updCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand updBlocksCmd = new("""
            UPDATE frontier.block
            SET manifest_generation = @next_gen,
                block_digest = @checksum,
                updated_at = clock_timestamp()
            WHERE segment_id = @seg_id;
            """, conn, tx))
        {
            updBlocksCmd.Parameters.AddWithValue("@next_gen", nextGen);
            updBlocksCmd.Parameters.AddWithValue("@checksum", request.NewChecksum.Value);
            updBlocksCmd.Parameters.AddWithValue("@seg_id", request.SegmentId.Value);
            await updBlocksCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (_options.BeforeCommitHook is not null)
        {
            await _options.BeforeCommitHook("SwitchSegmentManifest").ConfigureAwait(false);
        }

        SegmentManifestRecord updated = (await ReadSegmentManifestInternalAsync(conn, tx, request.SegmentId, ManifestRowLockMode.None, ct).ConfigureAwait(false))!;
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return updated;
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepRetiredSegmentsAsync(
        Func<string, string, CancellationToken, ValueTask<bool>> deleteOldObjectAsync,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(deleteOldObjectAsync);

        List<(long RetirementId, long SegmentId, long ManifestGeneration, string StoreId, string ObjectKey)> drained = [];
        await using (NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false))
        {
            // Clean up expired reader leases so crashed readers never permanently pin retired segments.
            await using (NpgsqlCommand pruneExpired = new("""
                DELETE FROM frontier.segment_read_lease
                WHERE lease_until_utc IS NOT NULL
                  AND lease_until_utc <= clock_timestamp();
                """, conn))
            {
                await pruneExpired.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using NpgsqlCommand queryCmd = new("""
                SELECT r.retirement_id, r.segment_id, r.manifest_generation, r.store_id, r.object_key
                FROM frontier.segment_retirement r
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM frontier.segment_read_lease l
                    WHERE l.segment_id = r.segment_id
                      AND l.manifest_generation = r.manifest_generation
                      AND (l.lease_until_utc IS NULL OR l.lease_until_utc > clock_timestamp())
                )
                ORDER BY r.retirement_id ASC;
                """, conn);

            await using NpgsqlDataReader reader = await queryCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                drained.Add((reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetString(3), reader.GetString(4)));
            }
        }

        int swept = 0;
        foreach ((long retirementId, _, _, string storeId, string objectKey) in drained)
        {
            await deleteOldObjectAsync(storeId, objectKey, ct).ConfigureAwait(false);

            await using NpgsqlConnection delConn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
            await using NpgsqlCommand delCmd = new(
                "DELETE FROM frontier.segment_retirement WHERE retirement_id = @id;",
                delConn);
            delCmd.Parameters.AddWithValue("@id", retirementId);
            await delCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            swept++;
        }

        return swept;
    }

    private static async ValueTask<long> ReadUnexpandedBlockCountAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT COALESCE(SUM(GREATEST(0, total_count - expanded_count)), 0)
            FROM frontier.block
            WHERE run_id = @run_id;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask<FrontierBlockRecord?> ReadBlockInternalAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        BlockId blockId,
        bool forUpdate,
        CancellationToken ct)
    {
        string sql = """
            SELECT block_id, run_id, partition_id, segment_id, manifest_generation, layout_kind,
                   start_ordinal, end_ordinal_exclusive, cursor_ordinal, total_count,
                   expanded_count, cancelled_count, priority, due_at, block_digest, created_at, updated_at
            FROM frontier.block
            WHERE block_id = @block_id
            """ + (forUpdate ? " FOR UPDATE;" : ";");

        await using NpgsqlCommand cmd = new(sql, conn, tx);
        cmd.Parameters.AddWithValue("@block_id", blockId.Value);
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new FrontierBlockRecord(
            new BlockId(reader.GetInt64(0)),
            new RunId(reader.GetInt64(1)),
            reader.GetInt32(2),
            new SegmentId(reader.GetInt64(3)),
            reader.GetInt64(4),
            (L3TaskLayoutKind)reader.GetInt32(5),
            reader.GetInt64(6),
            reader.GetInt64(7),
            reader.GetInt64(8),
            reader.GetInt64(9),
            reader.GetInt64(10),
            reader.GetInt64(11),
            reader.GetInt32(12),
            reader.IsDBNull(13) ? null : reader.GetFieldValue<DateTimeOffset>(13),
            new AssetId(reader.GetString(14)),
            reader.GetFieldValue<DateTimeOffset>(15),
            reader.GetFieldValue<DateTimeOffset>(16));
    }

    private static async ValueTask<SegmentManifestRecord?> ReadSegmentManifestInternalAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        SegmentId segmentId,
        ManifestRowLockMode lockMode,
        CancellationToken ct)
    {
        string lockClause = lockMode switch
        {
            ManifestRowLockMode.ForShare => " FOR SHARE;",
            ManifestRowLockMode.ForUpdate => " FOR UPDATE;",
            _ => ";",
        };
        string sql = """
            SELECT segment_id, partition_id, store_id, object_key, manifest_generation,
                   format_version, layout_kind, record_count, byte_length, checksum_sha256,
                   status, sealed_at, retiring_at
            FROM frontier.segment_manifest
            WHERE segment_id = @segment_id
            """ + lockClause;

        await using NpgsqlCommand cmd = new(sql, conn, tx);
        cmd.Parameters.AddWithValue("@segment_id", segmentId.Value);
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new SegmentManifestRecord(
            new SegmentId(reader.GetInt64(0)),
            reader.GetInt32(1),
            reader.GetString(2),
            reader.GetString(3),
            reader.GetInt64(4),
            reader.GetInt32(5),
            (L3TaskLayoutKind)reader.GetInt32(6),
            reader.GetInt64(7),
            reader.GetInt64(8),
            new AssetId(reader.GetString(9)),
            (SegmentLifecycleStatus)reader.GetInt32(10),
            reader.GetFieldValue<DateTimeOffset>(11),
            reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12));
    }

    private static async ValueTask<Dictionary<long, (BlockOverrideKind Kind, int? NewPriority)>> ReadBlockOverridesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        BlockId blockId,
        long startOrdinal,
        long endOrdinalExclusive,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT local_ordinal, override_kind, new_priority
            FROM frontier.block_override
            WHERE block_id = @block_id
              AND local_ordinal >= @start_ord
              AND local_ordinal < @end_ord;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@block_id", blockId.Value);
        cmd.Parameters.AddWithValue("@start_ord", startOrdinal);
        cmd.Parameters.AddWithValue("@end_ord", endOrdinalExclusive);

        Dictionary<long, (BlockOverrideKind, int?)> map = new();
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            map[reader.GetInt64(0)] = (
                (BlockOverrideKind)reader.GetInt32(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2));
        }

        return map;
    }

    private static TaskSpec WithPriority(TaskSpec spec, int newPriority) =>
        new(
            spec.Kind,
            spec.SpiderId,
            spec.SpiderVersion,
            spec.TargetName,
            spec.SchemaId,
            spec.InputUtf8Json,
            spec.LargeInputRef,
            spec.DeclarativeRequest is null
                ? null
                : new RequestSpec(
                    spec.DeclarativeRequest.Method,
                    spec.DeclarativeRequest.RequestUri,
                    spec.DeclarativeRequest.Target,
                    spec.DeclarativeRequest.Headers,
                    spec.DeclarativeRequest.Body,
                    spec.DeclarativeRequest.ResponseMode,
                    spec.DeclarativeRequest.Idempotency,
                    spec.DeclarativeRequest.Timeout,
                    spec.DeclarativeRequest.RetryPolicy,
                    spec.DeclarativeRequest.DedupPolicy,
                    spec.DeclarativeRequest.HandlerId,
                    spec.DeclarativeRequest.SessionAffinityKey,
                    newPriority,
                    spec.DeclarativeRequest.DueAtUtc,
                    spec.DeclarativeRequest.DeadlineUtc),
            spec.BusinessKey,
            spec.TenantId,
            spec.SolutionId,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.SessionAffinityKey,
            newPriority,
            spec.DueAtUtc,
            spec.DeadlineUtc,
            spec.DedupPolicy,
            spec.RetryPolicy,
            spec.ParentTaskId);

    private static DedupKey BuildFallbackTaskDedupKey(RunId runId, TaskSpec spec) =>
        DedupKeyFingerprint.CreateForTask(runId, spec);
}
