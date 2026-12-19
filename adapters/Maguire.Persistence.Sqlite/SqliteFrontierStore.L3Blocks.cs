using System.Data;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

public sealed partial class SqliteFrontierStore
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            string nowIso = FormatIso(_options.TimeProvider.GetUtcNow());

            await using (SqliteCommand segCmd = conn.CreateCommand())
            {
                segCmd.Transaction = tx;
                segCmd.CommandText = """
                    INSERT OR IGNORE INTO frontier_segment_manifest (
                        segment_id, partition_id, store_id, object_key, manifest_generation,
                        format_version, layout_kind, record_count, byte_length, checksum_sha256,
                        status, sealed_at_utc, retiring_at_utc)
                    VALUES (
                        @segment_id, @partition_id, @store_id, @object_key, 1,
                        @format_version, @layout_kind, @record_count, @byte_length, @checksum,
                        @status, @sealed_at, NULL);
                    """;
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
                segCmd.Parameters.AddWithValue("@sealed_at", FormatIso(request.SealedAtUtc));
                await segCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand blkCmd = conn.CreateCommand())
            {
                blkCmd.Transaction = tx;
                blkCmd.CommandText = """
                    INSERT OR IGNORE INTO frontier_block (
                        block_id, run_id, partition_id, segment_id, manifest_generation, layout_kind,
                        start_ordinal, end_ordinal_exclusive, cursor_ordinal, total_count,
                        expanded_count, cancelled_count, priority, due_at_unix_ms, block_digest, created_at_utc, updated_at_utc)
                    VALUES (
                        @block_id, @run_id, @partition_id, @segment_id, 1, @layout_kind,
                        @start_ord, @end_ord, @start_ord, @total_count,
                        0, 0, @priority, @due_at_ms, @digest, @now, @now);
                    """;
                blkCmd.Parameters.AddWithValue("@block_id", request.BlockId.Value);
                blkCmd.Parameters.AddWithValue("@run_id", request.RunId.Value);
                blkCmd.Parameters.AddWithValue("@partition_id", request.PartitionId);
                blkCmd.Parameters.AddWithValue("@segment_id", request.SegmentId.Value);
                blkCmd.Parameters.AddWithValue("@layout_kind", (int)request.LayoutKind);
                blkCmd.Parameters.AddWithValue("@start_ord", request.StartOrdinal);
                blkCmd.Parameters.AddWithValue("@end_ord", request.EndOrdinalExclusive);
                blkCmd.Parameters.AddWithValue("@total_count", totalCount);
                blkCmd.Parameters.AddWithValue("@priority", request.Priority);
                blkCmd.Parameters.AddWithValue("@due_at_ms", request.DueAtUtc.HasValue ? request.DueAtUtc.Value.ToUnixTimeMilliseconds() : DBNull.Value);
                blkCmd.Parameters.AddWithValue("@digest", request.BlockDigest.Value);
                blkCmd.Parameters.AddWithValue("@now", nowIso);
                await blkCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (_options.BeforeCommitHook is not null)
            {
                await _options.BeforeCommitHook("RegisterSegmentAndBlock").ConfigureAwait(false);
            }

            SegmentManifestRecord manifest = (await ReadSegmentManifestInternalAsync(conn, tx, request.SegmentId, ct).ConfigureAwait(false))!;
            FrontierBlockRecord block = (await ReadBlockInternalAsync(conn, tx, request.BlockId, ct).ConfigureAwait(false))!;

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return (manifest, block);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<FrontierBlockRecord?> GetBlockAsync(BlockId blockId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        return await ReadBlockInternalAsync(conn, tx: null, blockId, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<FrontierBlockRecord>> ListUnexpandedBlocksAsync(
        int maxBlocks = 64,
        CancellationToken ct = default)
    {
        int clamped = Math.Clamp(maxBlocks, 1, 500);
        long nowMs = _options.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds();
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT b.block_id, b.run_id, b.partition_id, b.segment_id, b.manifest_generation, b.layout_kind,
                   b.start_ordinal, b.end_ordinal_exclusive, b.cursor_ordinal, b.total_count,
                   b.expanded_count, b.cancelled_count, b.priority, b.due_at_unix_ms, b.block_digest,
                   b.created_at_utc, b.updated_at_utc
            FROM frontier_block b
            INNER JOIN runtime_run r ON r.run_id = b.run_id
            WHERE r.state = @running
              AND b.cursor_ordinal < b.end_ordinal_exclusive
              AND (b.due_at_unix_ms IS NULL OR b.due_at_unix_ms <= @now_ms)
            ORDER BY b.priority DESC, b.block_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@running", (int)RunState.Running);
        cmd.Parameters.AddWithValue("@now_ms", nowMs);
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<FrontierBlockRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                reader.IsDBNull(13) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(13)),
                new AssetId(reader.GetString(14)),
                DateTimeOffset.Parse(reader.GetString(15), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                DateTimeOffset.Parse(reader.GetString(16), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifestRecord?> GetSegmentManifestAsync(SegmentId segmentId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        return await ReadSegmentManifestInternalAsync(conn, tx: null, segmentId, ct).ConfigureAwait(false);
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            FrontierBlockRecord block = await ReadBlockInternalAsync(conn, tx, blockId, ct).ConfigureAwait(false)
                ?? throw new InvalidOperationException($"Frontier block '{blockId}' does not exist.");

            if (localOrdinal < block.StartOrdinal || localOrdinal >= block.EndOrdinalExclusive)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(localOrdinal),
                    $"Ordinal {localOrdinal} is outside block range [{block.StartOrdinal}, {block.EndOrdinalExclusive}).");
            }

            string nowIso = FormatIso(_options.TimeProvider.GetUtcNow());

            await using (SqliteCommand upsertCmd = conn.CreateCommand())
            {
                upsertCmd.Transaction = tx;
                upsertCmd.CommandText = """
                    INSERT INTO frontier_block_override (block_id, local_ordinal, override_kind, new_priority, updated_at_utc)
                    VALUES (@block_id, @ordinal, @kind, @priority, @now)
                    ON CONFLICT (block_id, local_ordinal) DO UPDATE SET
                        override_kind = excluded.override_kind,
                        new_priority = excluded.new_priority,
                        updated_at_utc = excluded.updated_at_utc;
                    """;
                upsertCmd.Parameters.AddWithValue("@block_id", blockId.Value);
                upsertCmd.Parameters.AddWithValue("@ordinal", localOrdinal);
                upsertCmd.Parameters.AddWithValue("@kind", (int)kind);
                upsertCmd.Parameters.AddWithValue("@priority", newPriority.HasValue ? newPriority.Value : DBNull.Value);
                upsertCmd.Parameters.AddWithValue("@now", nowIso);
                await upsertCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (kind == BlockOverrideKind.Cancel)
            {
                int affected;
                await using (SqliteCommand cancelCmd = conn.CreateCommand())
                {
                    cancelCmd.Transaction = tx;
                    cancelCmd.CommandText = """
                        UPDATE runtime_task
                        SET state = @cancelled,
                            updated_at_utc = @now
                        WHERE block_id = @block_id
                          AND block_ordinal = @ordinal
                          AND state IN (@ready, @retry_wait, @blocked);
                        """;
                    cancelCmd.Parameters.AddWithValue("@cancelled", (int)TaskState.Cancelled);
                    cancelCmd.Parameters.AddWithValue("@now", nowIso);
                    cancelCmd.Parameters.AddWithValue("@block_id", blockId.Value);
                    cancelCmd.Parameters.AddWithValue("@ordinal", localOrdinal);
                    cancelCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                    cancelCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
                    cancelCmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
                    affected = await cancelCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                if (affected > 0)
                {
                    await using SqliteCommand incCancelCmd = conn.CreateCommand();
                    incCancelCmd.Transaction = tx;
                    incCancelCmd.CommandText = """
                        UPDATE frontier_block
                        SET cancelled_count = cancelled_count + @delta,
                            updated_at_utc = @now
                        WHERE block_id = @block_id;
                        """;
                    incCancelCmd.Parameters.AddWithValue("@delta", affected);
                    incCancelCmd.Parameters.AddWithValue("@now", nowIso);
                    incCancelCmd.Parameters.AddWithValue("@block_id", blockId.Value);
                    await incCancelCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }
            else if (kind == BlockOverrideKind.PriorityOverride && newPriority.HasValue)
            {
                long? existingTaskId = null;
                byte[]? existingSpecBytes = null;

                await using (SqliteCommand readCmd = conn.CreateCommand())
                {
                    readCmd.Transaction = tx;
                    readCmd.CommandText = """
                        SELECT task_id, spec_json
                        FROM runtime_task
                        WHERE block_id = @block_id AND block_ordinal = @ordinal;
                        """;
                    readCmd.Parameters.AddWithValue("@block_id", blockId.Value);
                    readCmd.Parameters.AddWithValue("@ordinal", localOrdinal);

                    await using SqliteDataReader reader = await readCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        existingTaskId = reader.GetInt64(0);
                        existingSpecBytes = reader.GetFieldValue<byte[]>(1);
                    }
                }

                if (existingTaskId.HasValue && existingSpecBytes is not null)
                {
                    TaskSpec updatedSpec = WithPriority(TaskSpecJsonCodec.Deserialize(existingSpecBytes), newPriority.Value);
                    byte[] updatedJson = TaskSpecJsonCodec.Serialize(updatedSpec);

                    await using SqliteCommand updCmd = conn.CreateCommand();
                    updCmd.Transaction = tx;
                    updCmd.CommandText = """
                        UPDATE runtime_task
                        SET priority_bucket = @priority,
                            spec_json = @spec_json,
                            updated_at_utc = @now
                        WHERE task_id = @task_id
                          AND state IN (@ready, @retry_wait, @blocked);
                        """;
                    updCmd.Parameters.AddWithValue("@priority", newPriority.Value);
                    updCmd.Parameters.AddWithValue("@spec_json", updatedJson);
                    updCmd.Parameters.AddWithValue("@now", nowIso);
                    updCmd.Parameters.AddWithValue("@task_id", existingTaskId.Value);
                    updCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                    updCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
                    updCmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
                    await updCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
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
        await using (SqliteConnection readConn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false))
        {
            snapshotBlock = await ReadBlockInternalAsync(readConn, tx: null, blockId, ct).ConfigureAwait(false);
            if (snapshotBlock is null)
            {
                throw new InvalidOperationException($"Frontier block '{blockId}' does not exist.");
            }

            if (snapshotBlock.CursorOrdinal >= snapshotBlock.EndOrdinalExclusive)
            {
                return new BlockExpansionBatchResult(blockId, snapshotBlock.CursorOrdinal, snapshotBlock.CursorOrdinal, 0, 0, 0, []);
            }

            manifest = await ReadSegmentManifestInternalAsync(readConn, tx: null, snapshotBlock.SegmentId, ct).ConfigureAwait(false)
                ?? throw new InvalidOperationException($"Segment manifest '{snapshotBlock.SegmentId}' does not exist.");
        }

        int requestedCount = (int)Math.Min(batchSize, snapshotBlock.EndOrdinalExclusive - snapshotBlock.CursorOrdinal);
        IReadOnlyList<L3MaterializedTask> readItems = await taskSource
            .ReadRangeAsync(runId, manifest, snapshotBlock.CursorOrdinal, requestedCount, ct)
            .ConfigureAwait(false);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            // Abort cleanly without materializing tasks if the Run is already Cancelled, Cancelling, or terminal!
            RunRecord? run = await ReadRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
            if (run is null)
            {
                throw new InvalidOperationException($"Run {runId} does not exist.");
            }

            if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new BlockExpansionBatchResult(blockId, snapshotBlock.CursorOrdinal, snapshotBlock.CursorOrdinal, 0, 0, 0, []);
            }

            FrontierBlockRecord authBlock = await ReadBlockInternalAsync(conn, tx, blockId, ct).ConfigureAwait(false)
                ?? throw new InvalidOperationException($"Frontier block '{blockId}' does not exist.");

            if (authBlock.CursorOrdinal >= authBlock.EndOrdinalExclusive)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new BlockExpansionBatchResult(blockId, authBlock.CursorOrdinal, authBlock.CursorOrdinal, 0, 0, 0, []);
            }

            long batchStart = authBlock.CursorOrdinal;
            long batchEnd = Math.Min(authBlock.EndOrdinalExclusive, batchStart + batchSize);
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
                        DedupKey dk = item.PrecomputedDedupKey ?? BuildFallbackTaskDedupKey(runId, reprioritized);
                        toInsert.Add(new TaskSubmissionItem(reprioritized, dk));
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            string nowIso = FormatIso(now);
            long newCursor = batchStart + actualProcessed;
            int materializedCount = 0;
            int dupCount = 0;
            List<GlobalTaskId> materializedIds = [];

            if (toInsert.Count > 0)
            {
                (List<TaskSubmissionReceipt> receipts, int _, int dups) = await InsertTasksWithDedupAsync(
                    conn,
                    tx,
                    runId,
                    toInsert,
                    blockIds,
                    blockOrdinals,
                    now,
                    ct).ConfigureAwait(false);

                dupCount = dups;
                foreach (TaskSubmissionReceipt receipt in receipts)
                {
                    if (receipt.AcceptedAsNew)
                    {
                        materializedCount++;
                        materializedIds.Add(receipt.TaskId);
                    }
                }

                await using SqliteCommand updRun = conn.CreateCommand();
                updRun.Transaction = tx;
                updRun.CommandText = """
                    UPDATE runtime_run
                    SET discovered_count = discovered_count + @discovered,
                        duplicate_count = duplicate_count + @duplicates,
                        updated_at_utc = @now
                    WHERE run_id = @run_id;
                    """;
                updRun.Parameters.AddWithValue("@discovered", toInsert.Count);
                updRun.Parameters.AddWithValue("@duplicates", dupCount);
                updRun.Parameters.AddWithValue("@now", nowIso);
                updRun.Parameters.AddWithValue("@run_id", runId.Value);
                await updRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (_options.BeforeCommitHook is not null)
            {
                await _options.BeforeCommitHook("ExpandNextBatch").ConfigureAwait(false);
            }

            await using (SqliteCommand updBlock = conn.CreateCommand())
            {
                updBlock.Transaction = tx;
                updBlock.CommandText = """
                    UPDATE frontier_block
                    SET cursor_ordinal = @cursor,
                        expanded_count = expanded_count + @processed,
                        cancelled_count = cancelled_count + @cancelled,
                        updated_at_utc = @now
                    WHERE block_id = @block_id;
                    """;
                updBlock.Parameters.AddWithValue("@cursor", newCursor);
                updBlock.Parameters.AddWithValue("@processed", actualProcessed);
                updBlock.Parameters.AddWithValue("@cancelled", skippedCancelled);
                updBlock.Parameters.AddWithValue("@now", nowIso);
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
                dupCount,
                materializedIds);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private static readonly TimeSpan DefaultSegmentReadLeaseDuration = TimeSpan.FromMinutes(5);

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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            SegmentManifestRecord? manifest = await ReadSegmentManifestInternalAsync(conn, tx, segmentId, ct).ConfigureAwait(false);
            if (manifest is null || manifest.Status == SegmentLifecycleStatus.Retired)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            DateTimeOffset leaseUntil = now + leaseDuration;
            string nowIso = FormatIso(now);
            string leaseUntilIso = FormatIso(leaseUntil);

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT INTO frontier_segment_read_lease (segment_id, manifest_generation, acquired_at_utc, lease_until_utc)
                VALUES (@seg_id, @gen, @now, @lease_until);
                SELECT last_insert_rowid();
                """;
            cmd.Parameters.AddWithValue("@seg_id", segmentId.Value);
            cmd.Parameters.AddWithValue("@gen", manifest.ManifestGeneration);
            cmd.Parameters.AddWithValue("@now", nowIso);
            cmd.Parameters.AddWithValue("@lease_until", leaseUntilIso);

            long leaseId = Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return new SegmentReadLeaseRecord(
                leaseId,
                segmentId,
                manifest.ManifestGeneration,
                manifest.StoreId,
                manifest.ObjectKey,
                manifest.ByteLength,
                manifest.Checksum,
                leaseUntil);
        }
        finally
        {
            _writeGate.Release();
        }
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            string nowIso = FormatIso(now);
            string newUntilIso = FormatIso(now + leaseDuration);

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                UPDATE frontier_segment_read_lease
                SET lease_until_utc = @new_until
                WHERE lease_id = @lease_id
                  AND (lease_until_utc IS NULL OR lease_until_utc > @now);
                """;
            cmd.Parameters.AddWithValue("@new_until", newUntilIso);
            cmd.Parameters.AddWithValue("@lease_id", leaseId);
            cmd.Parameters.AddWithValue("@now", nowIso);
            int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return affected > 0;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask ReleaseSegmentReadLeaseAsync(long leaseId, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = "DELETE FROM frontier_segment_read_lease WHERE lease_id = @lease_id;";
            cmd.Parameters.AddWithValue("@lease_id", leaseId);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<SegmentManifestRecord?> SwitchSegmentManifestAtomicallyAsync(
        SwitchSegmentManifestRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            SegmentManifestRecord? current = await ReadSegmentManifestInternalAsync(conn, tx, request.SegmentId, ct).ConfigureAwait(false);
            if (current is null || current.ManifestGeneration != request.ExpectedManifestGeneration)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }

            string nowIso = FormatIso(_options.TimeProvider.GetUtcNow());

            await using (SqliteCommand retireCmd = conn.CreateCommand())
            {
                retireCmd.Transaction = tx;
                retireCmd.CommandText = """
                    INSERT INTO frontier_segment_retirement (segment_id, manifest_generation, store_id, object_key, retired_at_utc)
                    VALUES (@seg_id, @gen, @store_id, @object_key, @now);
                    """;
                retireCmd.Parameters.AddWithValue("@seg_id", current.SegmentId.Value);
                retireCmd.Parameters.AddWithValue("@gen", current.ManifestGeneration);
                retireCmd.Parameters.AddWithValue("@store_id", current.StoreId);
                retireCmd.Parameters.AddWithValue("@object_key", current.ObjectKey);
                retireCmd.Parameters.AddWithValue("@now", nowIso);
                await retireCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            long nextGen = current.ManifestGeneration + 1;
            await using (SqliteCommand updCmd = conn.CreateCommand())
            {
                updCmd.Transaction = tx;
                updCmd.CommandText = """
                    UPDATE frontier_segment_manifest
                    SET store_id = @store_id,
                        object_key = @object_key,
                        manifest_generation = @next_gen,
                        record_count = @record_count,
                        byte_length = @byte_length,
                        checksum_sha256 = @checksum,
                        sealed_at_utc = @sealed_at
                    WHERE segment_id = @seg_id
                      AND manifest_generation = @expected_gen;
                    """;
                updCmd.Parameters.AddWithValue("@store_id", request.NewStoreId);
                updCmd.Parameters.AddWithValue("@object_key", request.NewObjectKey);
                updCmd.Parameters.AddWithValue("@next_gen", nextGen);
                updCmd.Parameters.AddWithValue("@record_count", request.NewRecordCount);
                updCmd.Parameters.AddWithValue("@byte_length", request.NewByteLength);
                updCmd.Parameters.AddWithValue("@checksum", request.NewChecksum.Value);
                updCmd.Parameters.AddWithValue("@sealed_at", FormatIso(request.SealedAtUtc));
                updCmd.Parameters.AddWithValue("@seg_id", request.SegmentId.Value);
                updCmd.Parameters.AddWithValue("@expected_gen", request.ExpectedManifestGeneration);
                await updCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand updBlocksCmd = conn.CreateCommand())
            {
                updBlocksCmd.Transaction = tx;
                updBlocksCmd.CommandText = """
                    UPDATE frontier_block
                    SET manifest_generation = @next_gen,
                        block_digest = @checksum,
                        updated_at_utc = @now
                    WHERE segment_id = @seg_id;
                    """;
                updBlocksCmd.Parameters.AddWithValue("@next_gen", nextGen);
                updBlocksCmd.Parameters.AddWithValue("@checksum", request.NewChecksum.Value);
                updBlocksCmd.Parameters.AddWithValue("@now", nowIso);
                updBlocksCmd.Parameters.AddWithValue("@seg_id", request.SegmentId.Value);
                await updBlocksCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (_options.BeforeCommitHook is not null)
            {
                await _options.BeforeCommitHook("SwitchSegmentManifest").ConfigureAwait(false);
            }

            SegmentManifestRecord updated = (await ReadSegmentManifestInternalAsync(conn, tx, request.SegmentId, ct).ConfigureAwait(false))!;
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return updated;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> SweepRetiredSegmentsAsync(
        Func<string, string, CancellationToken, ValueTask<bool>> deleteOldObjectAsync,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(deleteOldObjectAsync);

        List<(long RetirementId, string StoreId, string ObjectKey)> drained = [];

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            string nowIso = FormatIso(_options.TimeProvider.GetUtcNow());

            await using (SqliteCommand pruneExpired = conn.CreateCommand())
            {
                pruneExpired.Transaction = tx;
                pruneExpired.CommandText = """
                    DELETE FROM frontier_segment_read_lease
                    WHERE lease_until_utc IS NOT NULL
                      AND lease_until_utc <= @now;
                    """;
                pruneExpired.Parameters.AddWithValue("@now", nowIso);
                await pruneExpired.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand queryCmd = conn.CreateCommand())
            {
                queryCmd.Transaction = tx;
                queryCmd.CommandText = """
                    SELECT r.retirement_id, r.store_id, r.object_key
                    FROM frontier_segment_retirement r
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM frontier_segment_read_lease l
                        WHERE l.segment_id = r.segment_id
                          AND l.manifest_generation = r.manifest_generation
                          AND (l.lease_until_utc IS NULL OR l.lease_until_utc > @now)
                    )
                    ORDER BY r.retirement_id ASC;
                    """;
                queryCmd.Parameters.AddWithValue("@now", nowIso);
                await using SqliteDataReader reader = await queryCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    drained.Add((reader.GetInt64(0), reader.GetString(1), reader.GetString(2)));
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }

        int swept = 0;
        foreach ((long retirementId, string storeId, string objectKey) in drained)
        {
            await deleteOldObjectAsync(storeId, objectKey, ct).ConfigureAwait(false);

            await _writeGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await using SqliteConnection delConn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
                await using SqliteCommand delCmd = delConn.CreateCommand();
                delCmd.CommandText = "DELETE FROM frontier_segment_retirement WHERE retirement_id = @id;";
                delCmd.Parameters.AddWithValue("@id", retirementId);
                await delCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                swept++;
            }
            finally
            {
                _writeGate.Release();
            }
        }

        return swept;
    }

    private static async ValueTask<long> ReadUnexpandedBlockCountAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT COALESCE(SUM(MAX(0, total_count - expanded_count)), 0)
            FROM frontier_block
            WHERE run_id = @run_id;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask<FrontierBlockRecord?> ReadBlockInternalAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        BlockId blockId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT block_id, run_id, partition_id, segment_id, manifest_generation, layout_kind,
                   start_ordinal, end_ordinal_exclusive, cursor_ordinal, total_count,
                   expanded_count, cancelled_count, priority, due_at_unix_ms, block_digest, created_at_utc, updated_at_utc
            FROM frontier_block
            WHERE block_id = @block_id;
            """;
        cmd.Parameters.AddWithValue("@block_id", blockId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            reader.IsDBNull(13) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(13)),
            new AssetId(reader.GetString(14)),
            DateTimeOffset.Parse(reader.GetString(15), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
            DateTimeOffset.Parse(reader.GetString(16), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
    }

    private static async ValueTask<SegmentManifestRecord?> ReadSegmentManifestInternalAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        SegmentId segmentId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT segment_id, partition_id, store_id, object_key, manifest_generation,
                   format_version, layout_kind, record_count, byte_length, checksum_sha256,
                   status, sealed_at_utc, retiring_at_utc
            FROM frontier_segment_manifest
            WHERE segment_id = @segment_id;
            """;
        cmd.Parameters.AddWithValue("@segment_id", segmentId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            DateTimeOffset.Parse(reader.GetString(11), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
            reader.IsDBNull(12) ? null : DateTimeOffset.Parse(reader.GetString(12), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
    }

    private static async ValueTask<Dictionary<long, (BlockOverrideKind Kind, int? NewPriority)>> ReadBlockOverridesAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        BlockId blockId,
        long startOrdinal,
        long endOrdinalExclusive,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT local_ordinal, override_kind, new_priority
            FROM frontier_block_override
            WHERE block_id = @block_id
              AND local_ordinal >= @start_ord
              AND local_ordinal < @end_ord;
            """;
        cmd.Parameters.AddWithValue("@block_id", blockId.Value);
        cmd.Parameters.AddWithValue("@start_ord", startOrdinal);
        cmd.Parameters.AddWithValue("@end_ord", endOrdinalExclusive);

        Dictionary<long, (BlockOverrideKind, int?)> map = new();
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
