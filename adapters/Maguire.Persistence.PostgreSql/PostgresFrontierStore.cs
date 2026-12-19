using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Production multi-schema PostgreSQL implementation of <see cref="IFrontierStore"/>, <see cref="IRunStore"/>,
/// and <see cref="IIdBlockStore"/> (<c>TECHNICAL-SPEC.md</c> §5.1–5.2, §6.3, §8.1, §11.3, §13.2).
/// Uses parameterized SQL, <c>FOR UPDATE SKIP LOCKED</c>, advisory-locked exact byte deduplication,
/// <c>clock_timestamp()</c> lease timing, and <c>NpgsqlBinaryImporter</c> <c>COPY</c> staging for large batches.
/// </summary>
public sealed partial class PostgresFrontierStore : IFrontierStore, IRunStore, IIdBlockStore, IL3BlockStore, ICrossShardTransferStore, IPartitionFencedFrontierStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly PostgresFrontierStoreOptions _options;
    private readonly ConcurrentDictionary<string, LocalIdBucket> _idBuckets = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresFrontierStore"/> creating an owned <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresFrontierStore(string connectionString, PostgresFrontierStoreOptions? options = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
        _options = options ?? new PostgresFrontierStoreOptions();
        ValidateOptions(_options);
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresFrontierStore"/> wrapping an externally managed <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresFrontierStore(NpgsqlDataSource dataSource, PostgresFrontierStoreOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
        _options = options ?? new PostgresFrontierStoreOptions();
        ValidateOptions(_options);
    }

    /// <summary>
    /// Applies idempotent multi-schema DDL migrations to the configured PostgreSQL database.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask<IdRange> AllocateBlockAsync(string idNamespace, int blockSize, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idNamespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        string ns = idNamespace.Trim();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.id_allocator (namespace, next_id)
            VALUES (@ns, 1 + @block_size)
            ON CONFLICT (namespace) DO UPDATE
                SET next_id = runtime.id_allocator.next_id + @block_size
            RETURNING next_id - @block_size, next_id;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@ns", ns);
        cmd.Parameters.AddWithValue("@block_size", blockSize);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException($"Failed to allocate Hi/Lo block for namespace '{ns}'.");
        }

        IdRange range = new(reader.GetInt64(0), reader.GetInt64(1));
        await reader.CloseAsync().ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return range;
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.InitialState is not (RunState.Created or RunState.Running))
        {
            throw new ArgumentOutOfRangeException(nameof(request), "InitialState must be Created or Running.");
        }

        string? idem = string.IsNullOrWhiteSpace(request.IdempotencyKey) ? null : request.IdempotencyKey.Trim();
        RunId runId = request.RunId ?? new RunId(await NextIdAsync("run", ct).ConfigureAwait(false));

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        if (idem is not null)
        {
            await using (NpgsqlCommand lockCmd = new(
                "SELECT pg_advisory_xact_lock(hashtext('runtime.run.idem'), hashtext(@idem));",
                conn,
                tx))
            {
                lockCmd.Parameters.AddWithValue("@idem", idem);
                await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            RunRecord? existing = await ReadRunByIdempotencyKeyAsync(conn, tx, idem, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing;
            }
        }

        string? sourceKind = string.IsNullOrWhiteSpace(request.SourceKind) ? null : request.SourceKind.Trim();
        string? planId = string.IsNullOrWhiteSpace(request.PlanId) ? null : request.PlanId.Trim();
        DateTimeOffset txNow = await ReadClockTimestampAsync(conn, tx, ct).ConfigureAwait(false);
        DateTimeOffset? startedAt = request.InitialState == RunState.Running ? txNow : null;

        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.run (
                run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                discovered_count, duplicate_count, created_at, updated_at,
                started_at, terminal_at, source_kind, plan_id)
            VALUES (
                @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @state, NULL, @generation, @command_revision, @is_input_sealed, @idempotency_key,
                0, 0, @now, @now,
                @started_at, NULL, @source_kind, @plan_id);
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
        cmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
        cmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
        cmd.Parameters.AddWithValue("@package_id", request.SpiderVersion.PackageId);
        cmd.Parameters.AddWithValue("@spider_version", request.SpiderVersion.Version);
        cmd.Parameters.AddWithValue("@content_hash", request.SpiderVersion.ContentHash);
        cmd.Parameters.AddWithValue("@state", (int)request.InitialState);
        cmd.Parameters.AddWithValue("@generation", RunGeneration.Initial.Value);
        cmd.Parameters.AddWithValue("@command_revision", 1L);
        cmd.Parameters.AddWithValue("@is_input_sealed", request.IsInputSealed);
        cmd.Parameters.Add(new NpgsqlParameter("@idempotency_key", NpgsqlDbType.Text)
        {
            Value = (object?)idem ?? DBNull.Value,
        });
        cmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = txNow });
        cmd.Parameters.Add(new NpgsqlParameter("@started_at", NpgsqlDbType.TimestampTz) { Value = startedAt.HasValue ? startedAt.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@source_kind", NpgsqlDbType.Text) { Value = (object?)sourceKind ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@plan_id", NpgsqlDbType.Text) { Value = (object?)planId ?? DBNull.Value });

        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        DateTimeOffset createdAt = txNow;
        DateTimeOffset updatedAt = txNow;
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            request.TenantId,
            "run.created",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = request.InitialState.ToString(),
                spiderId = request.SpiderId.Value,
                isInputSealed = request.IsInputSealed,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new RunRecord(
            runId,
            request.TenantId,
            request.SolutionId,
            request.SpiderId,
            request.SpiderVersion,
            request.InitialState,
            PauseMode: null,
            RunGeneration.Initial,
            new CommandRevision(1),
            request.IsInputSealed,
            idem,
            0,
            0,
            createdAt,
            updatedAt,
            startedAt,
            TerminalAtUtc: null,
            sourceKind,
            planId);
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> StartRunAsync(RunId runId, string? idempotencyKey = null, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (current.State == RunState.Running)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current;
        }

        CommandRevision nextRev = current.CommandRevision.Next();
        RunLifecycleSnapshot next = RunStateMachine.ApplyTransition(
            new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, current.PauseMode),
            RunState.Running,
            nextRev);

        (DateTimeOffset updatedAt, DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
            await UpdateRunLifecycleAsync(conn, tx, runId, next, ct).ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.started",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = next.State.ToString(),
                revision = next.CommandRevision.Value,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return current with
        {
            State = next.State,
            PauseMode = next.ActivePauseMode,
            Generation = next.Generation,
            CommandRevision = next.CommandRevision,
            UpdatedAtUtc = updatedAt,
            StartedAtUtc = startedAt,
            TerminalAtUtc = terminalAt,
        };
    }

    /// <inheritdoc />
    public async ValueTask<PauseBarrierResult> RequestPauseAsync(
        RunId runId,
        PauseMode mode,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        long activeLeases = await CountActiveLeasesAsync(conn, tx, runId, ct).ConfigureAwait(false);

        if (current.State is RunState.Pausing or RunState.Paused && current.PauseMode == mode)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new PauseBarrierResult(
                runId,
                current.State,
                mode,
                current.CommandRevision,
                current.State == RunState.Paused,
                activeLeases);
        }

        if (expectedRevision.HasValue && expectedRevision.Value != current.CommandRevision)
        {
            throw new InvalidStateTransitionException(
                $"Expected CommandRevision {expectedRevision.Value.Value}, but authoritative revision is {current.CommandRevision.Value}.");
        }

        CommandRevision nextRev = current.CommandRevision.Next();
        RunLifecycleSnapshot next = RunStateMachine.ApplyTransition(
            new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, current.PauseMode),
            RunState.Pausing,
            nextRev,
            mode);

        await UpdateRunLifecycleAsync(conn, tx, runId, next, ct).ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.pausing",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = next.State.ToString(),
                mode = mode.ToString(),
                revision = next.CommandRevision.Value,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new PauseBarrierResult(runId, next.State, mode, next.CommandRevision, false, activeLeases);
    }

    /// <inheritdoc />
    public async ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(RunId runId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        PauseMode mode = current.PauseMode ?? PauseMode.Drain;

        if (current.State == RunState.Paused)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new PauseBarrierResult(runId, RunState.Paused, mode, current.CommandRevision, true, 0);
        }

        if (current.State != RunState.Pausing)
        {
            throw new InvalidStateTransitionException(
                $"Run {runId} is in state {current.State}, cannot complete pause barrier.");
        }

        if (mode == PauseMode.HardPause)
        {
            await using NpgsqlCommand releaseCmd = new("""
                UPDATE runtime.task
                SET state = @ready,
                    lease_owner = NULL,
                    lease_owner_incarnation = NULL,
                    lease_partition_epoch = 0,
                    lease_epoch = lease_epoch + 1,
                    lease_until = NULL,
                    updated_at = clock_timestamp()
                WHERE run_id = @run_id AND state IN (@leased, @running);
                """, conn, tx);
            releaseCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            releaseCmd.Parameters.AddWithValue("@run_id", runId.Value);
            releaseCmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
            releaseCmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
            await releaseCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        long remaining = await CountActiveLeasesAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (remaining > 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new PauseBarrierResult(runId, RunState.Pausing, mode, current.CommandRevision, false, remaining);
        }

        CommandRevision nextRev = current.CommandRevision.Next();
        RunLifecycleSnapshot next = RunStateMachine.ApplyTransition(
            new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, mode),
            RunState.Paused,
            nextRev,
            mode);

        await UpdateRunLifecycleAsync(conn, tx, runId, next, ct).ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.paused",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = next.State.ToString(),
                mode = mode.ToString(),
                revision = next.CommandRevision.Value,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new PauseBarrierResult(runId, RunState.Paused, mode, next.CommandRevision, true, 0);
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (expectedRevision.HasValue && expectedRevision.Value != current.CommandRevision)
        {
            throw new InvalidStateTransitionException(
                $"Expected CommandRevision {expectedRevision.Value.Value}, but authoritative revision is {current.CommandRevision.Value}.");
        }

        CommandRevision nextRev = current.CommandRevision.Next();
        RunLifecycleSnapshot next = RunStateMachine.ApplyTransition(
            new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, current.PauseMode),
            RunState.Running,
            nextRev);

        (DateTimeOffset updatedAt, DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
            await UpdateRunLifecycleAsync(conn, tx, runId, next, ct).ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.resumed",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = next.State.ToString(),
                generation = next.Generation.Value,
                revision = next.CommandRevision.Value,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return current with
        {
            State = next.State,
            PauseMode = next.ActivePauseMode,
            Generation = next.Generation,
            CommandRevision = next.CommandRevision,
            UpdatedAtUtc = updatedAt,
            StartedAtUtc = startedAt,
            TerminalAtUtc = terminalAt,
        };
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (current.State == RunState.Cancelled)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current;
        }

        if (expectedRevision.HasValue && expectedRevision.Value != current.CommandRevision)
        {
            throw new InvalidStateTransitionException(
                $"Expected CommandRevision {expectedRevision.Value.Value}, but authoritative revision is {current.CommandRevision.Value}.");
        }

        RunLifecycleSnapshot cancelling = current.State == RunState.Cancelling
            ? new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, current.PauseMode)
            : RunStateMachine.ApplyTransition(
                new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, current.PauseMode),
                RunState.Cancelling,
                current.CommandRevision.Next());

        RunLifecycleSnapshot cancelled = RunStateMachine.ApplyTransition(
            cancelling,
            RunState.Cancelled,
            cancelling.CommandRevision.Next());

        await using (NpgsqlCommand cancelTasks = new("""
            UPDATE runtime.task
            SET state = @cancelled,
                lease_owner = NULL,
                lease_owner_incarnation = NULL,
                lease_partition_epoch = 0,
                lease_epoch = lease_epoch + 1,
                lease_until = NULL,
                updated_at = clock_timestamp()
            WHERE run_id = @run_id AND state IN (@blocked, @ready, @leased, @running, @retry_wait);
            """, conn, tx))
        {
            cancelTasks.Parameters.AddWithValue("@cancelled", (int)TaskState.Cancelled);
            cancelTasks.Parameters.AddWithValue("@run_id", runId.Value);
            cancelTasks.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
            cancelTasks.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            cancelTasks.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
            cancelTasks.Parameters.AddWithValue("@running", (int)TaskState.Running);
            cancelTasks.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
            await cancelTasks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        (DateTimeOffset updatedAt, DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
            await UpdateRunLifecycleAsync(conn, tx, runId, cancelled, ct).ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.cancelled",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = cancelled.State.ToString(),
                revision = cancelled.CommandRevision.Value,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return current with
        {
            State = cancelled.State,
            PauseMode = cancelled.ActivePauseMode,
            Generation = cancelled.Generation,
            CommandRevision = cancelled.CommandRevision,
            UpdatedAtUtc = updatedAt,
            StartedAtUtc = startedAt,
            TerminalAtUtc = terminalAt,
        };
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> SealInputAsync(RunId runId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (current.IsInputSealed)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current;
        }

        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.run
            SET is_input_sealed = TRUE,
                updated_at = clock_timestamp()
            WHERE run_id = @run_id
            RETURNING updated_at;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        DateTimeOffset updatedAt = reader.GetFieldValue<DateTimeOffset>(0);
        await reader.CloseAsync().ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.sealed",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = current.State.ToString(),
                isInputSealed = true,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return current with { IsInputSealed = true, UpdatedAtUtc = updatedAt };
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord current = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (current.State is RunState.Succeeded or RunState.CompletedWithErrors)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current;
        }

        if (current.State != RunState.Running || !current.IsInputSealed)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return null;
        }

        // Fast indexed short-circuit: exit before scanning/aggregating completed rows when any active task exists (Q11).
        await using (NpgsqlCommand pendingCmd = new("""
            SELECT EXISTS(
                SELECT 1
                FROM runtime.task
                WHERE run_id = @run_id
                  AND state IN (0, 1, 2, 3, 5)
            );
            """, conn, tx))
        {
            pendingCmd.Parameters.AddWithValue("@run_id", runId.Value);
            object? hasPendingObj = await pendingCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (hasPendingObj is true)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return null;
            }
        }

        TaskStateCounts counts = await ReadTaskStateCountsAsync(conn, tx, runId, ct).ConfigureAwait(false);
        long unexpanded = await ReadUnexpandedBlockCountAsync(conn, tx, runId, ct).ConfigureAwait(false);
        long transferPending = await ReadPendingShardTransferCountAsync(conn, tx, runId, ct).ConfigureAwait(false);

        if (counts.Ready != 0 ||
            counts.Leased != 0 ||
            counts.Running != 0 ||
            counts.RetryWait != 0 ||
            counts.Blocked != 0 ||
            unexpanded != 0 ||
            transferPending != 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return null;
        }

        RunState terminalState = counts.Dead > 0 ? RunState.CompletedWithErrors : RunState.Succeeded;
        CommandRevision nextRev = current.CommandRevision.Next();
        RunLifecycleSnapshot next = RunStateMachine.ApplyTransition(
            new RunLifecycleSnapshot(current.State, current.Generation, current.CommandRevision, current.PauseMode),
            terminalState,
            nextRev);

        (DateTimeOffset updatedAt, DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
            await UpdateRunLifecycleAsync(conn, tx, runId, next, ct).ConfigureAwait(false);
        await InsertRunEventInTxAsync(
            conn,
            tx,
            runId,
            current.TenantId,
            "run.completed",
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                state = next.State.ToString(),
                succeeded = counts.Succeeded,
                dead = counts.Dead,
                cancelled = counts.Cancelled,
            }),
            ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        return current with
        {
            State = next.State,
            PauseMode = null,
            Generation = next.Generation,
            CommandRevision = next.CommandRevision,
            UpdatedAtUtc = updatedAt,
            StartedAtUtc = startedAt,
            TerminalAtUtc = terminalAt,
        };
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadRunAsync(conn, tx: null, runId, forUpdate: false, forShare: false, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(
        RunId runId,
        string? businessKey = null,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT result_id, run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at
            FROM runtime.result
            WHERE run_id = @run_id
              AND (@bk IS NULL OR business_key = @bk)
            ORDER BY result_id ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@bk", NpgsqlDbType.Text)
        {
            Value = string.IsNullOrWhiteSpace(businessKey) ? DBNull.Value : businessKey.Trim(),
        });

        List<CommittedResultRecord> results = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            results.Add(new CommittedResultRecord(
                reader.GetInt64(0),
                new RunId(reader.GetInt64(1)),
                new GlobalTaskId(reader.GetInt64(2)),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetString(5),
                reader.GetFieldValue<byte[]>(6),
                reader.GetFieldValue<DateTimeOffset>(7)));
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT task_id, lease_epoch, run_id, worker_id, worker_incarnation, outcome, error_category, error_message, claimed_at, completed_at
            FROM runtime.attempt
            WHERE task_id = @task_id
            ORDER BY lease_epoch ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        List<TaskAttemptRecord> attempts = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            attempts.Add(new TaskAttemptRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                new AttemptEpoch(reader.GetInt64(1)),
                new RunId(reader.GetInt64(2)),
                new WorkerId(reader.GetString(3)),
                reader.GetInt64(4),
                reader.IsDBNull(5) ? null : (AttemptOutcomeKind)reader.GetInt32(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.GetFieldValue<DateTimeOffset>(8),
                reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9)));
        }

        return attempts;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskSubmissionReceipt>> SubmitAsync(
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return Array.Empty<TaskSubmissionReceipt>();
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        RunRecord run = await RequireRunForUpdateAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (RunStateMachine.IsTerminal(run.State) || run.State == RunState.Cancelling)
        {
            throw new InvalidStateTransitionException(
                $"Run input is sealed or run is terminal; external seed append is forbidden (Run {runId}, state={run.State}).");
        }

        if (run.IsInputSealed)
        {
            throw new InvalidStateTransitionException(
                $"Run input is sealed or run is terminal; external seed append is forbidden (Run {runId}).");
        }

        await EnsurePinnedPluginAllowsExternalSubmitAsync(conn, tx, run.SpiderVersion, ct).ConfigureAwait(false);

        (List<TaskSubmissionReceipt> receipts, int dupCount) =
            await InsertTasksWithDedupAsync(conn, tx, runId, items, ct).ConfigureAwait(false);

        await IncrementRunCountersAsync(conn, tx, runId, items.Count, dupCount, ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return receipts;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<LeasedTask>> ClaimAsync(
        TaskClaimRequest request,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(request.MaxBatch);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        IReadOnlyList<LeasedTask> result = await ClaimCoreAsync(conn, tx, request, leaseDuration, ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);
        return result;
    }

    private async ValueTask<bool> IsClusterAuthorityActiveAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        if (_options.PartitionCount > 1)
        {
            return true;
        }

        await using NpgsqlCommand cmd = new("""
            SELECT EXISTS (SELECT 1 FROM cluster.worker)
                OR EXISTS (SELECT 1 FROM cluster.partition);
            """, conn, tx);
        object? result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is true;
    }

    private async ValueTask<IReadOnlyList<LeasedTask>> ClaimCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        TaskClaimRequest request,
        TimeSpan leaseDuration,
        CancellationToken ct,
        PartitionId? fencedPartitionId = null,
        OwnerEpoch? fencedOwnerEpoch = null)
    {
        if (request.AvailablePluginVersions is { Count: 0 })
        {
            return Array.Empty<LeasedTask>();
        }

        if (fencedPartitionId.HasValue && fencedPartitionId.Value != request.Partition)
        {
            return Array.Empty<LeasedTask>();
        }

        bool clusterAuthority = fencedPartitionId.HasValue ||
            await IsClusterAuthorityActiveAsync(conn, tx, ct).ConfigureAwait(false);

        // Canonical lock order: cluster.worker -> cluster.partition -> runtime.run -> runtime.task.
        // Refuse claiming if this worker is not Active or its incarnation has been superseded in cluster.worker (P0-1A, Q09),
        // and require an existing registration row whenever cluster authority is active (P0-2).
        await using (NpgsqlCommand workerStateCmd = new("""
            SELECT state, incarnation
            FROM cluster.worker
            WHERE worker_id = @worker_id
            FOR SHARE;
            """, conn, tx))
        {
            workerStateCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
            await using NpgsqlDataReader workerReader = await workerStateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await workerReader.ReadAsync(ct).ConfigureAwait(false))
            {
                WorkerState workerState = (WorkerState)workerReader.GetInt32(0);
                long registeredIncarnation = workerReader.GetInt64(1);
                if (workerState != WorkerState.Active || registeredIncarnation != request.Worker.Incarnation)
                {
                    return Array.Empty<LeasedTask>();
                }
            }
            else if (clusterAuthority)
            {
                return Array.Empty<LeasedTask>();
            }
        }

        int[]? ownedPartitionIds = null;
        if (clusterAuthority && !fencedPartitionId.HasValue)
        {
            List<int> ownedList = [];
            await using (NpgsqlCommand ownedCmd = new("""
                SELECT partition_id
                FROM cluster.partition
                WHERE owner_id = @worker_id
                  AND owner_incarnation = @worker_incarnation
                  AND status = 'active'
                  AND lease_until IS NOT NULL
                  AND lease_until > clock_timestamp()
                ORDER BY partition_id ASC
                FOR SHARE;
                """, conn, tx))
            {
                ownedCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
                ownedCmd.Parameters.AddWithValue("@worker_incarnation", request.Worker.Incarnation);
                await using NpgsqlDataReader partReader = await ownedCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await partReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    ownedList.Add(partReader.GetInt32(0));
                }
            }

            if (ownedList.Count == 0 || !ownedList.Contains(request.Partition.Value))
            {
                return Array.Empty<LeasedTask>();
            }

            ownedPartitionIds = ownedList.ToArray();
        }
        else if (fencedPartitionId.HasValue)
        {
            ownedPartitionIds = [fencedPartitionId.Value.Value];
        }

        bool filterPlugins = request.AvailablePluginVersions is not null;
        string[] availPkg = filterPlugins
            ? request.AvailablePluginVersions!.Select(static v => v.PackageId).ToArray()
            : [];
        string[] availVer = filterPlugins
            ? request.AvailablePluginVersions!.Select(static v => v.Version).ToArray()
            : [];
        string[] availHash = filterPlugins
            ? request.AvailablePluginVersions!.Select(static v => v.ContentHash).ToArray()
            : [];

        // Lock active Running runs FOR SHARE first to serialize with RequestPauseAsync (runtime.run -> runtime.task order).
        // Respect authoritative plugin_version lifecycle: Active (5) and Draining (7) may claim; Frozen (6) / Unloading+ stop new claims.
        Dictionary<long, long> activeRunningGenerations = new();
        await using (NpgsqlCommand lockRunsCmd = new("""
            SELECT r.run_id, r.generation
            FROM runtime.run r
            LEFT JOIN runtime.plugin_version pv
              ON pv.package_id = r.package_id
             AND pv.version = r.spider_version
             AND pv.content_hash = r.content_hash
            WHERE r.state = @running
              AND (@filter_run_id IS NULL OR r.run_id = @filter_run_id)
              AND (pv.lifecycle_state IS NULL OR pv.lifecycle_state IN (@plugin_active, @plugin_draining))
              AND (
                    @filter_plugins = FALSE
                    OR EXISTS (
                        SELECT 1
                        FROM unnest(@avail_pkg, @avail_ver, @avail_hash) AS av(pkg, ver, hash)
                        WHERE av.pkg = r.package_id
                          AND av.ver = r.spider_version
                          AND av.hash = r.content_hash
                    )
                  )
            ORDER BY r.run_id ASC
            FOR SHARE OF r;
            """, conn, tx))
        {
            lockRunsCmd.Parameters.AddWithValue("@running", (int)RunState.Running);
            lockRunsCmd.Parameters.Add(new NpgsqlParameter("@filter_run_id", NpgsqlDbType.Bigint)
            {
                Value = request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value,
            });
            lockRunsCmd.Parameters.AddWithValue("@plugin_active", (int)PluginLifecycleState.Active);
            lockRunsCmd.Parameters.AddWithValue("@plugin_draining", (int)PluginLifecycleState.Draining);
            lockRunsCmd.Parameters.AddWithValue("@filter_plugins", filterPlugins);
            lockRunsCmd.Parameters.Add(new NpgsqlParameter("@avail_pkg", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = availPkg });
            lockRunsCmd.Parameters.Add(new NpgsqlParameter("@avail_ver", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = availVer });
            lockRunsCmd.Parameters.Add(new NpgsqlParameter("@avail_hash", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = availHash });
            await using NpgsqlDataReader runReader = await lockRunsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await runReader.ReadAsync(ct).ConfigureAwait(false))
            {
                activeRunningGenerations[runReader.GetInt64(0)] = runReader.GetInt64(1);
            }
        }

        if (activeRunningGenerations.Count == 0)
        {
            return Array.Empty<LeasedTask>();
        }

        long[] activeRunningRunIds = activeRunningGenerations.Keys.ToArray();

        // Promote any due RetryWait tasks in this partition before claiming.
        await using (NpgsqlCommand promoteCmd = new("""
            UPDATE runtime.task
            SET state = @ready,
                updated_at = clock_timestamp()
            WHERE partition_id = @partition_id
              AND (@owned_pids IS NULL OR partition_id = ANY(@owned_pids))
              AND state = @retry_wait
              AND available_at <= clock_timestamp()
              AND (
                  @cluster_authority = FALSE
                  OR EXISTS (
                      SELECT 1
                      FROM cluster.partition cp
                      WHERE cp.partition_id = runtime.task.partition_id
                        AND cp.owner_id = @worker_id
                        AND cp.owner_incarnation = @worker_incarnation
                        AND cp.status = 'active'
                        AND cp.lease_until IS NOT NULL
                        AND cp.lease_until > clock_timestamp()
                        AND (@fenced_owner_epoch IS NULL OR cp.owner_epoch = @fenced_owner_epoch)
                  )
              );
            """, conn, tx))
        {
            promoteCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            promoteCmd.Parameters.AddWithValue("@partition_id", request.Partition.Value);
            promoteCmd.Parameters.Add(new NpgsqlParameter("@owned_pids", NpgsqlDbType.Array | NpgsqlDbType.Integer)
            {
                Value = (object?)ownedPartitionIds ?? DBNull.Value,
            });
            promoteCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
            promoteCmd.Parameters.AddWithValue("@cluster_authority", clusterAuthority);
            promoteCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
            promoteCmd.Parameters.AddWithValue("@worker_incarnation", request.Worker.Incarnation);
            promoteCmd.Parameters.Add(new NpgsqlParameter("@fenced_owner_epoch", NpgsqlDbType.Bigint)
            {
                Value = fencedOwnerEpoch.HasValue ? fencedOwnerEpoch.Value.Value : DBNull.Value,
            });
            await promoteCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        int[]? allowedKinds = request.AllowedKinds is { Count: > 0 }
            ? request.AllowedKinds.Select(static k => (int)k).ToArray()
            : null;

        List<(long TaskId, long RunId, long Epoch, DateTimeOffset LeaseUntil, byte[] SpecJson, string TenantId)> claimed = [];
        await using (NpgsqlCommand claimCmd = new("""
            WITH ranked AS (
                SELECT t.task_id,
                       t.available_at,
                       t.priority_bucket,
                       r.tenant_id,
                       COALESCE(tf.last_claim_seq, 0) AS last_claim_seq,
                       ROW_NUMBER() OVER (
                           PARTITION BY r.tenant_id
                           ORDER BY t.priority_bucket DESC, t.available_at ASC, t.task_id ASC
                       ) AS tenant_rank
                FROM runtime.task t
                INNER JOIN runtime.run r ON r.run_id = t.run_id
                LEFT JOIN runtime.tenant_fairness tf ON tf.tenant_id = r.tenant_id
                WHERE t.partition_id = @partition_id
                  AND (@owned_pids IS NULL OR t.partition_id = ANY(@owned_pids))
                  AND t.run_id = ANY(@run_ids)
                  AND t.state = @ready
                  AND t.available_at <= clock_timestamp()
                  AND (@allowed_kinds IS NULL OR t.task_kind = ANY(@allowed_kinds))
            ),
            picked AS (
                SELECT t.task_id,
                       rk.tenant_id
                FROM runtime.task t
                INNER JOIN ranked rk ON rk.task_id = t.task_id
                WHERE t.state = @ready
                  AND t.available_at <= clock_timestamp()
                ORDER BY rk.tenant_rank ASC,
                         rk.last_claim_seq ASC,
                         rk.tenant_id ASC,
                         rk.priority_bucket DESC,
                         rk.available_at ASC,
                         t.task_id ASC
                LIMIT @max_batch
                FOR UPDATE OF t SKIP LOCKED
            )
            UPDATE runtime.task t
            SET state = @leased,
                lease_owner = @worker_id,
                lease_owner_incarnation = @worker_incarnation,
                lease_partition_epoch = CASE
                    WHEN @cluster_authority THEN COALESCE((
                        SELECT cp.owner_epoch
                        FROM cluster.partition cp
                        WHERE cp.partition_id = t.partition_id
                    ), 0)
                    ELSE 0
                END,
                lease_epoch = t.lease_epoch + 1,
                lease_until = clock_timestamp() + @lease_duration,
                attempt_count = t.attempt_count + 1,
                updated_at = clock_timestamp()
            FROM picked
            WHERE t.task_id = picked.task_id
              AND t.state = @ready
              AND (
                  @cluster_authority = FALSE
                  OR EXISTS (
                      SELECT 1
                      FROM cluster.partition cp
                      WHERE cp.partition_id = t.partition_id
                        AND cp.owner_id = @worker_id
                        AND cp.owner_incarnation = @worker_incarnation
                        AND cp.status = 'active'
                        AND cp.lease_until IS NOT NULL
                        AND cp.lease_until > clock_timestamp()
                        AND (@fenced_owner_epoch IS NULL OR cp.owner_epoch = @fenced_owner_epoch)
                  )
              )
            RETURNING t.task_id, t.run_id, t.lease_epoch, t.lease_until, t.spec_json, picked.tenant_id;
            """, conn, tx))
        {
            claimCmd.Parameters.AddWithValue("@partition_id", request.Partition.Value);
            claimCmd.Parameters.Add(new NpgsqlParameter("@owned_pids", NpgsqlDbType.Array | NpgsqlDbType.Integer)
            {
                Value = (object?)ownedPartitionIds ?? DBNull.Value,
            });
            claimCmd.Parameters.Add(new NpgsqlParameter("@run_ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
            {
                Value = activeRunningRunIds,
            });
            claimCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            claimCmd.Parameters.Add(new NpgsqlParameter("@allowed_kinds", NpgsqlDbType.Array | NpgsqlDbType.Integer)
            {
                Value = (object?)allowedKinds ?? DBNull.Value,
            });
            claimCmd.Parameters.AddWithValue("@max_batch", request.MaxBatch);
            claimCmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
            claimCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
            claimCmd.Parameters.AddWithValue("@worker_incarnation", request.Worker.Incarnation);
            claimCmd.Parameters.AddWithValue("@cluster_authority", clusterAuthority);
            claimCmd.Parameters.Add(new NpgsqlParameter("@fenced_owner_epoch", NpgsqlDbType.Bigint)
            {
                Value = fencedOwnerEpoch.HasValue ? fencedOwnerEpoch.Value.Value : DBNull.Value,
            });
            claimCmd.Parameters.Add(new NpgsqlParameter("@lease_duration", NpgsqlDbType.Interval)
            {
                Value = leaseDuration,
            });

            await using NpgsqlDataReader reader = await claimCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                claimed.Add((
                    reader.GetInt64(0),
                    reader.GetInt64(1),
                    reader.GetInt64(2),
                    reader.GetFieldValue<DateTimeOffset>(3),
                    reader.GetFieldValue<byte[]>(4),
                    reader.GetString(5)));
            }
        }

        if (claimed.Count == 0)
        {
            return Array.Empty<LeasedTask>();
        }

        string[] claimedTenants = claimed
            .Select(static c => c.TenantId)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(static t => t, StringComparer.Ordinal)
            .ToArray();
        await using (NpgsqlCommand fairnessCmd = new("""
            INSERT INTO runtime.tenant_fairness (tenant_id, last_claim_seq)
            SELECT tid, nextval('runtime.tenant_fairness_seq')
            FROM unnest(@tenant_ids) AS u(tid)
            ON CONFLICT (tenant_id) DO UPDATE
                SET last_claim_seq = EXCLUDED.last_claim_seq;
            """, conn, tx))
        {
            fairnessCmd.Parameters.Add(new NpgsqlParameter("@tenant_ids", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = claimedTenants,
            });
            await fairnessCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using NpgsqlBatch attemptBatch = new(conn, tx);
        foreach ((long taskId, long runId, long epoch, _, _, _) in claimed)
        {
            NpgsqlBatchCommand cmd = new("""
                INSERT INTO runtime.attempt (
                    task_id, lease_epoch, run_id, worker_id, worker_incarnation,
                    outcome, error_category, error_message, claimed_at, completed_at)
                VALUES (
                    @task_id, @epoch, @run_id, @worker_id, @worker_incarnation,
                    NULL, NULL, NULL, clock_timestamp(), NULL);
                """);
            cmd.Parameters.AddWithValue("@task_id", taskId);
            cmd.Parameters.AddWithValue("@epoch", epoch);
            cmd.Parameters.AddWithValue("@run_id", runId);
            cmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
            cmd.Parameters.AddWithValue("@worker_incarnation", request.Worker.Incarnation);
            attemptBatch.BatchCommands.Add(cmd);
        }

        await attemptBatch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

        List<LeasedTask> result = new(claimed.Count);
        foreach ((long taskId, long runId, long epoch, DateTimeOffset leaseUntil, byte[] specJson, _) in claimed)
        {
            result.Add(new LeasedTask(
                new GlobalTaskId(taskId),
                new AttemptEpoch(epoch),
                TaskSpecJsonCodec.Deserialize(specJson),
                leaseUntil,
                new RunId(runId),
                new RunGeneration(activeRunningGenerations[runId])));
        }

        return result;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<LeaseRenewResult>> RenewLeasesAsync(
        WorkerIdentity worker,
        IReadOnlyList<LeaseRenewItem> items,
        TimeSpan leaseExtension,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseExtension, TimeSpan.Zero);
        if (items.Count == 0)
        {
            return Array.Empty<LeaseRenewResult>();
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        bool clusterAuthority = await IsClusterAuthorityActiveAsync(conn, tx, ct).ConfigureAwait(false);
        Dictionary<int, (long OwnerEpoch, DateTimeOffset? LeaseUntil)> authorizedPartitions = new();

        if (clusterAuthority)
        {
            bool workerValid = false;
            await using (NpgsqlCommand workerCmd = new("""
                SELECT state, incarnation
                FROM cluster.worker
                WHERE worker_id = @worker_id
                FOR SHARE;
                """, conn, tx))
            {
                workerCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                await using NpgsqlDataReader workerReader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await workerReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    workerValid = (WorkerState)workerReader.GetInt32(0) == WorkerState.Active &&
                        workerReader.GetInt64(1) == worker.Incarnation;
                }
            }

            if (!workerValid)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return items.Select(static i => new LeaseRenewResult(
                    i.TaskId,
                    i.AttemptEpoch,
                    false,
                    "Worker registration, state, or incarnation fence rejected lease renewal.")).ToArray();
            }

            await using (NpgsqlCommand partCmd = new("""
                SELECT partition_id, owner_epoch, lease_until
                FROM cluster.partition
                WHERE owner_id = @worker_id
                  AND owner_incarnation = @worker_incarnation
                  AND status IN ('active', 'draining')
                ORDER BY partition_id ASC
                FOR SHARE;
                """, conn, tx))
            {
                partCmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                partCmd.Parameters.AddWithValue("@worker_incarnation", worker.Incarnation);
                await using NpgsqlDataReader partReader = await partCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await partReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    authorizedPartitions[partReader.GetInt32(0)] = (
                        partReader.GetInt64(1),
                        partReader.IsDBNull(2) ? null : partReader.GetFieldValue<DateTimeOffset>(2));
                }
            }

            if (authorizedPartitions.Count == 0)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return items.Select(static i => new LeaseRenewResult(
                    i.TaskId,
                    i.AttemptEpoch,
                    false,
                    "Partition ownership/lease fence rejected lease renewal.")).ToArray();
            }
        }

        // Canonical lock order: cluster.worker FOR SHARE -> cluster.partition FOR SHARE -> runtime.task FOR UPDATE.
        long[] distinctTaskIds = items.Select(static i => i.TaskId.Value).Distinct().OrderBy(static id => id).ToArray();
        Dictionary<long, (int PartitionId, TaskState State, long LeaseEpoch, string? LeaseOwner, long LeaseOwnerIncarnation, DateTimeOffset? LeaseUntil, long LeasePartitionEpoch, bool IsIncarnationValid)> lockedTasks = new();
        await using (NpgsqlCommand lockTasksCmd = new("""
            SELECT t.task_id, t.partition_id, t.state, t.lease_epoch, t.lease_owner,
                   COALESCE(t.lease_owner_incarnation, 0), t.lease_until, t.lease_partition_epoch,
                   NOT EXISTS (
                       SELECT 1
                       FROM cluster.worker w
                       WHERE w.worker_id = t.lease_owner
                         AND (w.incarnation > COALESCE(t.lease_owner_incarnation, 0) OR w.state = @offline)
                   ) AS is_incarnation_valid
            FROM runtime.task t
            WHERE t.task_id = ANY(@task_ids)
            ORDER BY t.task_id ASC
            FOR UPDATE OF t;
            """, conn, tx))
        {
            lockTasksCmd.Parameters.Add(new NpgsqlParameter("@task_ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
            {
                Value = distinctTaskIds,
            });
            lockTasksCmd.Parameters.AddWithValue("@offline", (int)WorkerState.Offline);

            await using NpgsqlDataReader taskReader = await lockTasksCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await taskReader.ReadAsync(ct).ConfigureAwait(false))
            {
                lockedTasks[taskReader.GetInt64(0)] = (
                    taskReader.GetInt32(1),
                    (TaskState)taskReader.GetInt32(2),
                    taskReader.GetInt64(3),
                    taskReader.IsDBNull(4) ? null : taskReader.GetString(4),
                    taskReader.GetInt64(5),
                    taskReader.IsDBNull(6) ? null : taskReader.GetFieldValue<DateTimeOffset>(6),
                    taskReader.GetInt64(7),
                    !taskReader.IsDBNull(8) && taskReader.GetBoolean(8));
            }
        }

        // Query PostgreSQL's authoritative live clock AFTER all row locks have been acquired.
        DateTimeOffset authoritativeNowAfterLocks = await ReadClockTimestampAsync(conn, tx, ct).ConfigureAwait(false);

        List<LeaseRenewResult> results = new(items.Count);
        foreach (LeaseRenewItem item in items)
        {
            if (!lockedTasks.TryGetValue(item.TaskId.Value, out var task))
            {
                results.Add(new LeaseRenewResult(item.TaskId, item.AttemptEpoch, false, "Task does not exist."));
                continue;
            }

            bool taskLeaseValid =
                task.State is TaskState.Leased or TaskState.Running &&
                task.LeaseEpoch == item.AttemptEpoch.Value &&
                string.Equals(task.LeaseOwner, worker.WorkerId.Value, StringComparison.Ordinal) &&
                task.LeaseOwnerIncarnation == worker.Incarnation &&
                task.IsIncarnationValid &&
                task.LeaseUntil.HasValue &&
                task.LeaseUntil.Value > authoritativeNowAfterLocks;

            bool partitionValid = !clusterAuthority || (
                authorizedPartitions.TryGetValue(task.PartitionId, out var partAuth) &&
                partAuth.LeaseUntil.HasValue &&
                partAuth.LeaseUntil.Value > authoritativeNowAfterLocks &&
                partAuth.OwnerEpoch > 0 &&
                task.LeasePartitionEpoch > 0 &&
                task.LeasePartitionEpoch == partAuth.OwnerEpoch);

            if (!taskLeaseValid || !partitionValid)
            {
                results.Add(new LeaseRenewResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    "Lease expired, released, or fenced by newer AttemptEpoch or expired partition."));
                continue;
            }

            await using NpgsqlCommand cmd = new("""
                UPDATE runtime.task
                SET lease_until = clock_timestamp() + @ext,
                    updated_at = clock_timestamp()
                WHERE task_id = @task_id;
                """, conn, tx);
            cmd.Parameters.Add(new NpgsqlParameter("@ext", NpgsqlDbType.Interval) { Value = leaseExtension });
            cmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);

            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            results.Add(rows == 1
                ? new LeaseRenewResult(item.TaskId, item.AttemptEpoch, true)
                : new LeaseRenewResult(item.TaskId, item.AttemptEpoch, false, "Lease expired, released, or fenced by newer AttemptEpoch."));
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return results;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchAsync(
        IReadOnlyList<CommitBatchItem> items,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count == 0)
        {
            return Array.Empty<CommitItemResult>();
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        IReadOnlyList<CommitItemResult> results = await CommitBatchCoreAsync(conn, tx, items, ct).ConfigureAwait(false);

        if (_options.BeforeCommitHook is not null)
        {
            await _options.BeforeCommitHook("CommitBatch").ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return results;
    }

    private async ValueTask<IReadOnlyList<CommitItemResult>> CommitBatchCoreAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<CommitBatchItem> items,
        CancellationToken ct,
        PartitionId? expectedPartitionId = null,
        WorkerId? expectedLeaseOwner = null,
        long? expectedLeaseOwnerIncarnation = null,
        Dictionary<long, (RunId RunId, TenantId TenantId, AttemptOutcomeKind OutcomeKind)>? committedParents = null)
    {
        long[] distinctTaskIds = items.Select(static i => i.TaskId.Value).Distinct().OrderBy(static id => id).ToArray();

        bool clusterAuthority = expectedPartitionId.HasValue ||
            await IsClusterAuthorityActiveAsync(conn, tx, ct).ConfigureAwait(false);

        // Unlocked lookup first so write locks follow canonical global lock order:
        // cluster.worker -> cluster.partition -> runtime.run -> runtime.task -> frontier.key_index.
        HashSet<long> distinctRunIdSet = [];
        HashSet<int> distinctPartitionIdSet = [];
        HashSet<string> distinctOwnerSet = new(StringComparer.Ordinal);
        if (expectedPartitionId.HasValue)
        {
            distinctPartitionIdSet.Add(expectedPartitionId.Value.Value);
        }

        if (expectedLeaseOwner.HasValue)
        {
            distinctOwnerSet.Add(expectedLeaseOwner.Value.Value);
        }

        await using (NpgsqlCommand lookupCmd = new("""
            SELECT DISTINCT run_id, partition_id, lease_owner
            FROM runtime.task
            WHERE task_id = ANY(@task_ids);
            """, conn, tx))
        {
            lookupCmd.Parameters.Add(new NpgsqlParameter("@task_ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
            {
                Value = distinctTaskIds,
            });
            await using NpgsqlDataReader reader = await lookupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                distinctRunIdSet.Add(reader.GetInt64(0));
                distinctPartitionIdSet.Add(reader.GetInt32(1));
                if (!reader.IsDBNull(2))
                {
                    distinctOwnerSet.Add(reader.GetString(2));
                }
            }
        }

        Dictionary<string, (WorkerState State, long Incarnation)> workersById = new(StringComparer.Ordinal);
        Dictionary<int, (string? OwnerId, long OwnerIncarnation, long OwnerEpoch, string Status, DateTimeOffset? LeaseUntil)> partitionsById = new();

        if (clusterAuthority)
        {
            if (distinctOwnerSet.Count > 0)
            {
                string[] orderedOwners = distinctOwnerSet.OrderBy(static o => o, StringComparer.Ordinal).ToArray();
                await using NpgsqlCommand lockWorkersCmd = new("""
                    SELECT worker_id, state, incarnation
                    FROM cluster.worker
                    WHERE worker_id = ANY(@worker_ids)
                    ORDER BY worker_id ASC
                    FOR SHARE;
                    """, conn, tx);
                lockWorkersCmd.Parameters.Add(new NpgsqlParameter("@worker_ids", NpgsqlDbType.Array | NpgsqlDbType.Text)
                {
                    Value = orderedOwners,
                });
                await using NpgsqlDataReader workerReader = await lockWorkersCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await workerReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    workersById[workerReader.GetString(0)] = ((WorkerState)workerReader.GetInt32(1), workerReader.GetInt64(2));
                }
            }

            if (distinctPartitionIdSet.Count > 0)
            {
                int[] orderedPids = distinctPartitionIdSet.OrderBy(static p => p).ToArray();
                await using NpgsqlCommand lockPartsCmd = new("""
                    SELECT partition_id, owner_id, owner_incarnation, owner_epoch, status, lease_until
                    FROM cluster.partition
                    WHERE partition_id = ANY(@partition_ids)
                    ORDER BY partition_id ASC
                    FOR SHARE;
                    """, conn, tx);
                lockPartsCmd.Parameters.Add(new NpgsqlParameter("@partition_ids", NpgsqlDbType.Array | NpgsqlDbType.Integer)
                {
                    Value = orderedPids,
                });
                await using NpgsqlDataReader partReader = await lockPartsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await partReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    partitionsById[partReader.GetInt32(0)] = (
                        partReader.IsDBNull(1) ? null : partReader.GetString(1),
                        partReader.GetInt64(2),
                        partReader.GetInt64(3),
                        partReader.GetString(4),
                        partReader.IsDBNull(5) ? null : partReader.GetFieldValue<DateTimeOffset>(5));
                }
            }
        }

        long[] distinctRunIds = distinctRunIdSet.OrderBy(static id => id).ToArray();
        Dictionary<long, RunRecord> runsById = new();
        if (distinctRunIds.Length > 0)
        {
            await using NpgsqlCommand lockRunsCmd = new("""
                SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                       state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                       discovered_count, duplicate_count, created_at, updated_at,
                       started_at, terminal_at, source_kind, plan_id
                FROM runtime.run
                WHERE run_id = ANY(@run_ids)
                ORDER BY run_id ASC
                FOR UPDATE;
                """, conn, tx);
            lockRunsCmd.Parameters.Add(new NpgsqlParameter("@run_ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
            {
                Value = distinctRunIds,
            });

            await using NpgsqlDataReader reader = await lockRunsCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                RunRecord r = MapRunRecord(reader);
                runsById[r.RunId.Value] = r;
            }
        }

        Dictionary<long, TaskRow> tasksById = new();
        await using (NpgsqlCommand lockTasksCmd = new("""
            SELECT t.task_id, t.run_id, t.state, t.lease_epoch, t.attempt_count, t.max_attempts, t.spec_json,
                   t.lease_until,
                   t.partition_id, t.lease_owner, COALESCE(t.lease_owner_incarnation, 0),
                   NOT EXISTS (
                       SELECT 1
                       FROM cluster.worker w
                       WHERE w.worker_id = t.lease_owner
                         AND w.incarnation > COALESCE(t.lease_owner_incarnation, 0)
                   ) AS is_incarnation_valid,
                   t.lease_partition_epoch
            FROM runtime.task t
            WHERE t.task_id = ANY(@task_ids)
            ORDER BY t.task_id ASC
            FOR UPDATE OF t;
            """, conn, tx))
        {
            lockTasksCmd.Parameters.Add(new NpgsqlParameter("@task_ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint)
            {
                Value = distinctTaskIds,
            });
            await using NpgsqlDataReader reader = await lockTasksCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                long tid = reader.GetInt64(0);
                tasksById[tid] = new TaskRow(
                    new RunId(reader.GetInt64(1)),
                    (TaskState)reader.GetInt32(2),
                    new AttemptEpoch(reader.GetInt64(3)),
                    reader.GetInt32(4),
                    reader.GetInt32(5),
                    TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(6)),
                    reader.IsDBNull(7) ? null : reader.GetFieldValue<DateTimeOffset>(7),
                    reader.GetInt32(8),
                    reader.IsDBNull(9) ? null : reader.GetString(9),
                    reader.GetInt64(10),
                    !reader.IsDBNull(11) && reader.GetBoolean(11),
                    reader.GetInt64(12));
            }
        }

        // Re-verify PostgreSQL's live clock AFTER ALL FOR SHARE and FOR UPDATE locks have been acquired.
        DateTimeOffset authoritativeNowAfterLocks = await ReadClockTimestampAsync(conn, tx, ct).ConfigureAwait(false);

        List<CommitItemResult> results = new(items.Count);
        Dictionary<long, List<TaskSubmissionItem>> childBatchesByRun = new();
        DateTimeOffset now = authoritativeNowAfterLocks;

        foreach (CommitBatchItem item in items)
        {
            if (!tasksById.TryGetValue(item.TaskId.Value, out TaskRow? task))
            {
                results.Add(new CommitItemResult(item.TaskId, item.AttemptEpoch, false, "Task does not exist."));
                continue;
            }

            if (expectedPartitionId.HasValue && task.PartitionId != expectedPartitionId.Value.Value)
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    $"Task partition mismatch: task belongs to partition {task.PartitionId}, fenced partition is {expectedPartitionId.Value.Value}."));
                continue;
            }

            if (expectedLeaseOwner.HasValue &&
                !string.Equals(task.LeaseOwner, expectedLeaseOwner.Value.Value, StringComparison.Ordinal))
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    $"Task lease owner mismatch: task owner '{task.LeaseOwner ?? "<none>"}' does not match fenced owner '{expectedLeaseOwner.Value.Value}'."));
                continue;
            }

            if (!task.IsOwnerIncarnationValid ||
                (expectedLeaseOwnerIncarnation.HasValue && task.LeaseOwnerIncarnation != expectedLeaseOwnerIncarnation.Value))
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    $"Task worker incarnation fenced: leaseOwnerIncarnation={task.LeaseOwnerIncarnation}, expected={expectedLeaseOwnerIncarnation?.ToString(CultureInfo.InvariantCulture) ?? "latest"}."));
                continue;
            }

            if (clusterAuthority)
            {
                if (string.IsNullOrWhiteSpace(task.LeaseOwner) || task.LeaseOwnerIncarnation <= 0)
                {
                    results.Add(new CommitItemResult(
                        item.TaskId,
                        item.AttemptEpoch,
                        false,
                        "Task lease owner/incarnation is absent under active cluster authority."));
                    continue;
                }

                if (!workersById.TryGetValue(task.LeaseOwner, out var workerAuth) ||
                    workerAuth.State == WorkerState.Offline ||
                    workerAuth.Incarnation != task.LeaseOwnerIncarnation)
                {
                    results.Add(new CommitItemResult(
                        item.TaskId,
                        item.AttemptEpoch,
                        false,
                        $"Worker '{task.LeaseOwner}' is unregistered, Offline, or superseded (leaseInc={task.LeaseOwnerIncarnation})."));
                    continue;
                }

                if (!partitionsById.TryGetValue(task.PartitionId, out var partAuth) ||
                    !partAuth.LeaseUntil.HasValue ||
                    partAuth.LeaseUntil.Value <= authoritativeNowAfterLocks ||
                    !string.Equals(partAuth.OwnerId, task.LeaseOwner, StringComparison.Ordinal) ||
                    partAuth.OwnerIncarnation != task.LeaseOwnerIncarnation)
                {
                    results.Add(new CommitItemResult(
                        item.TaskId,
                        item.AttemptEpoch,
                        false,
                        $"Partition {task.PartitionId} ownership/lease fence rejected worker '{task.LeaseOwner}' (inc={task.LeaseOwnerIncarnation})."));
                    continue;
                }

                if (task.LeasePartitionEpoch <= 0 ||
                    partAuth.OwnerEpoch <= 0 ||
                    task.LeasePartitionEpoch != partAuth.OwnerEpoch)
                {
                    results.Add(new CommitItemResult(
                        item.TaskId,
                        item.AttemptEpoch,
                        false,
                        $"Partition {task.PartitionId} epoch fence rejected pre-handoff task lease (leasePartitionEpoch={task.LeasePartitionEpoch}, ownerEpoch={partAuth.OwnerEpoch})."));
                    continue;
                }

                bool statusValid = expectedPartitionId.HasValue
                    ? string.Equals(partAuth.Status, "active", StringComparison.OrdinalIgnoreCase)
                    : string.Equals(partAuth.Status, "active", StringComparison.OrdinalIgnoreCase) ||
                      string.Equals(partAuth.Status, "draining", StringComparison.OrdinalIgnoreCase);
                if (!statusValid)
                {
                    results.Add(new CommitItemResult(
                        item.TaskId,
                        item.AttemptEpoch,
                        false,
                        $"Partition {task.PartitionId} status '{partAuth.Status}' rejects commit for worker '{task.LeaseOwner}'."));
                    continue;
                }
            }

            if (!TaskStateMachine.CanCommit(task.State, task.LeaseEpoch, item.AttemptEpoch))
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    $"Task state/epoch fence failed: state={task.State}, authoritativeEpoch={task.LeaseEpoch.Value}, commitEpoch={item.AttemptEpoch.Value}."));
                continue;
            }

            if (!task.LeaseUntil.HasValue || task.LeaseUntil.Value <= authoritativeNowAfterLocks)
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    "Task lease expired prior to commit."));
                continue;
            }

            RunRecord run = runsById[task.RunId.Value];
            if (run.Generation != item.ExpectedRunGeneration)
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    $"Stale RunGeneration: expected={item.ExpectedRunGeneration.Value}, authoritative={run.Generation.Value}."));
                continue;
            }

            bool runAllowsCommit = run.State == RunState.Running
                || (run.State == RunState.Pausing && run.PauseMode == PauseMode.Drain);
            if (!runAllowsCommit)
            {
                results.Add(new CommitItemResult(
                    item.TaskId,
                    item.AttemptEpoch,
                    false,
                    $"Run state '{run.State}' (pauseMode={run.PauseMode}) rejects commits."));
                continue;
            }

            AttemptOutcome outcome = item.Outcome;
            TaskState committedNextState;
            if (outcome.Kind == AttemptOutcomeKind.Succeeded)
            {
                for (int i = 0; i < outcome.Effects.Results.Count; i++)
                {
                    ResultEffect r = outcome.Effects.Results[i];
                    string resultIdem = string.IsNullOrWhiteSpace(r.IdempotencyKey)
                        ? $"task:{item.TaskId.Value}:result:{i.ToString(CultureInfo.InvariantCulture)}"
                        : r.IdempotencyKey.Trim();

                    await using NpgsqlCommand resCmd = new("""
                        INSERT INTO runtime.result (run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at)
                        VALUES (@run_id, @task_id, @idem, @bk, @schema_id, @payload, clock_timestamp())
                        ON CONFLICT (run_id, idempotency_key) DO NOTHING;
                        """, conn, tx);
                    resCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                    resCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                    resCmd.Parameters.AddWithValue("@idem", resultIdem);
                    resCmd.Parameters.Add(new NpgsqlParameter("@bk", NpgsqlDbType.Text) { Value = (object?)r.BusinessKey ?? DBNull.Value });
                    resCmd.Parameters.AddWithValue("@schema_id", r.SchemaId);
                    resCmd.Parameters.AddWithValue("@payload", r.PayloadUtf8Json.ToArray());
                    await resCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                foreach (StagedAssetCommitRecord staged in outcome.Effects.StagedAssets)
                {
                    await using (NpgsqlCommand objCmd = new("""
                        INSERT INTO assets.object (
                            tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at)
                        VALUES (
                            @tenant_id, @digest, @store_id, @bucket, @object_key, @length_bytes, @content_type, clock_timestamp())
                        ON CONFLICT (tenant_id, sha256_digest) DO NOTHING;
                        """, conn, tx))
                    {
                        objCmd.Parameters.AddWithValue("@tenant_id", staged.TenantId.Value);
                        objCmd.Parameters.AddWithValue("@digest", staged.ContentSha256);
                        objCmd.Parameters.AddWithValue("@store_id", staged.StoreId);
                        objCmd.Parameters.AddWithValue("@bucket", staged.Bucket);
                        objCmd.Parameters.AddWithValue("@object_key", staged.StorageKey);
                        objCmd.Parameters.AddWithValue("@length_bytes", staged.SizeBytes);
                        objCmd.Parameters.Add(new NpgsqlParameter("@content_type", NpgsqlDbType.Text) { Value = (object?)staged.ContentType ?? DBNull.Value });
                        await objCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }

                    string sourceUri = !string.IsNullOrWhiteSpace(staged.SourceUri)
                        ? staged.SourceUri
                        : task.Spec.DeclarativeRequest is not null
                            ? task.Spec.DeclarativeRequest.RequestUri.ToString()
                            : $"cas://{staged.StorageKey}";

                    string authScope = !string.IsNullOrWhiteSpace(staged.AuthorizationScope)
                        ? staged.AuthorizationScope
                        : task.Spec.AuthorizationScope;

                    await using (NpgsqlCommand refCmd = new("""
                        INSERT INTO assets.reference (
                            tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope,
                            etag, business_key, file_name, idempotency_key, created_at)
                        VALUES (
                            @tenant_id, @run_id, @task_id, @digest, @source_uri, @auth_scope,
                            @etag, @business_key, @file_name, @idem_key, clock_timestamp())
                        ON CONFLICT (tenant_id, run_id, idempotency_key)
                            WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL DO NOTHING;
                        """, conn, tx))
                    {
                        refCmd.Parameters.AddWithValue("@tenant_id", staged.TenantId.Value);
                        refCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                        refCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                        refCmd.Parameters.AddWithValue("@digest", staged.ContentSha256);
                        refCmd.Parameters.AddWithValue("@source_uri", sourceUri);
                        refCmd.Parameters.AddWithValue("@auth_scope", authScope);
                        refCmd.Parameters.Add(new NpgsqlParameter("@etag", NpgsqlDbType.Text) { Value = (object?)staged.ETag ?? DBNull.Value });
                        refCmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)staged.BusinessKey ?? DBNull.Value });
                        refCmd.Parameters.Add(new NpgsqlParameter("@file_name", NpgsqlDbType.Text) { Value = (object?)staged.FileName ?? DBNull.Value });
                        refCmd.Parameters.Add(new NpgsqlParameter("@idem_key", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(staged.IdempotencyKey) ? DBNull.Value : staged.IdempotencyKey.Trim() });
                        await refCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }

                if (outcome.Effects.ChildTasks.Count > 0 || outcome.Effects.RemoteAssets.Count > 0)
                {
                    if (!childBatchesByRun.TryGetValue(task.RunId.Value, out List<TaskSubmissionItem>? list))
                    {
                        list = [];
                        childBatchesByRun[task.RunId.Value] = list;
                    }

                    foreach (ChildTaskEffect child in outcome.Effects.ChildTasks)
                    {
                        TaskSpec childSpec = child.Task.ParentTaskId.HasValue
                            ? child.Task
                            : WithParentTaskId(child.Task, item.TaskId);
                        DedupKey key = child.ExplicitDedupKey ?? ComputeDedupKey(task.RunId, childSpec);
                        list.Add(new TaskSubmissionItem(childSpec, key));
                    }

                    foreach (RemoteAssetEffect remote in outcome.Effects.RemoteAssets)
                    {
                        byte[] remoteMetaJson = System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
                        {
                            logicalName = remote.LogicalName,
                            expectedSha256 = remote.ExpectedSha256,
                        });
                        TaskSpec assetTaskSpec = new(
                            TaskKind.AssetDownload,
                            task.Spec.SpiderId,
                            task.Spec.SpiderVersion,
                            "asset.download",
                            "maguire.asset.remote.v1",
                            remoteMetaJson,
                            largeInputRef: null,
                            declarativeRequest: remote.Request,
                            businessKey: remote.BusinessKey ?? remote.LogicalName,
                            tenantId: task.Spec.TenantId,
                            solutionId: task.Spec.SolutionId,
                            sourceId: task.Spec.SourceId,
                            authorizationScope: task.Spec.AuthorizationScope,
                            dedupPolicy: remote.Request.DedupPolicy,
                            retryPolicy: remote.Request.RetryPolicy,
                            parentTaskId: item.TaskId);
                        DedupKey key = ComputeDedupKey(task.RunId, assetTaskSpec);
                        list.Add(new TaskSubmissionItem(assetTaskSpec, key));
                    }
                }

                foreach (CheckpointEffect cp in outcome.Effects.Checkpoints)
                {
                    await using NpgsqlCommand cpCmd = new("""
                        INSERT INTO runtime.checkpoint (run_id, task_id, cursor_name, sequence_number, state_json, updated_at)
                        VALUES (@run_id, @task_id, @cursor, @seq, @state, clock_timestamp())
                        ON CONFLICT (run_id, cursor_name) DO UPDATE SET
                            task_id = EXCLUDED.task_id,
                            sequence_number = EXCLUDED.sequence_number,
                            state_json = EXCLUDED.state_json,
                            updated_at = clock_timestamp()
                        WHERE EXCLUDED.sequence_number >= runtime.checkpoint.sequence_number;
                        """, conn, tx);
                    cpCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                    cpCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                    cpCmd.Parameters.AddWithValue("@cursor", cp.CursorName);
                    cpCmd.Parameters.AddWithValue("@seq", cp.SequenceNumber);
                    cpCmd.Parameters.AddWithValue("@state", cp.CursorStateUtf8Json.ToArray());
                    await cpCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                foreach (DomainEventEffect ev in outcome.Effects.DomainEvents)
                {
                    await using NpgsqlCommand evCmd = new("""
                        INSERT INTO events.outbox (event_id, run_id, task_id, tenant_id, event_type, payload_json, delivery_state, attempts, available_at, created_at)
                        VALUES (@event_id, @run_id, @task_id, @tenant_id, @event_type, @payload, 0, 0, clock_timestamp(), clock_timestamp())
                        ON CONFLICT (event_id) DO NOTHING;
                        """, conn, tx);
                    evCmd.Parameters.AddWithValue("@event_id", ev.EventId.Value);
                    evCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                    evCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                    evCmd.Parameters.AddWithValue("@tenant_id", task.Spec.TenantId.Value);
                    evCmd.Parameters.AddWithValue("@event_type", ev.EventType);
                    evCmd.Parameters.AddWithValue("@payload", ev.PayloadUtf8Json.ToArray());
                    await evCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await UpdateTaskTerminalOrRetryAsync(
                    conn,
                    tx,
                    item.TaskId,
                    TaskState.Succeeded,
                    now,
                    errorCategory: null,
                    errorMessage: null,
                    ct).ConfigureAwait(false);
                committedNextState = TaskState.Succeeded;
            }
            else
            {
                TaskState nextState;
                DateTimeOffset nextAvailable = now;
                switch (outcome.Kind)
                {
                    case AttemptOutcomeKind.RetryableFailure when task.AttemptCount < task.MaxAttempts:
                        nextState = TaskState.RetryWait;
                        nextAvailable = now + ComputeRetryDelay(task.Spec, task.AttemptCount, outcome.RetryAfter);
                        break;
                    case AttemptOutcomeKind.LeaseLost when task.AttemptCount < task.MaxAttempts:
                        nextState = TaskState.Ready;
                        break;
                    case AttemptOutcomeKind.LeaseLost:
                    case AttemptOutcomeKind.RetryableFailure:
                    case AttemptOutcomeKind.PermanentFailure:
                        nextState = TaskState.Dead;
                        break;
                    case AttemptOutcomeKind.Cancelled:
                        nextState = TaskState.Cancelled;
                        break;
                    default:
                        nextState = task.AttemptCount < task.MaxAttempts ? TaskState.Ready : TaskState.Dead;
                        break;
                }

                await UpdateTaskTerminalOrRetryAsync(
                    conn,
                    tx,
                    item.TaskId,
                    nextState,
                    nextAvailable,
                    outcome.ErrorCategory,
                    outcome.ErrorMessage,
                    ct).ConfigureAwait(false);
                committedNextState = nextState;

                if (outcome.Kind is AttemptOutcomeKind.RetryableFailure or AttemptOutcomeKind.PermanentFailure)
                {
                    await InsertTaskFailureEventInTxAsync(
                        conn,
                        tx,
                        run.TenantId.Value,
                        task.RunId.Value,
                        run.SpiderId.Value,
                        run.SpiderVersion.Version,
                        item.TaskId.Value,
                        item.AttemptEpoch.Value,
                        "AttemptFailed",
                        task.LeaseOwner,
                        task.LeaseOwnerIncarnation > 0 ? task.LeaseOwnerIncarnation : null,
                        task.Spec.BusinessKey,
                        outcome.ErrorCategory,
                        outcome.ErrorMessage,
                        now,
                        ct).ConfigureAwait(false);
                }

                if (nextState == TaskState.Dead)
                {
                    await InsertTaskFailureEventInTxAsync(
                        conn,
                        tx,
                        run.TenantId.Value,
                        task.RunId.Value,
                        run.SpiderId.Value,
                        run.SpiderVersion.Version,
                        item.TaskId.Value,
                        item.AttemptEpoch.Value,
                        "EnteredDead",
                        task.LeaseOwner,
                        task.LeaseOwnerIncarnation > 0 ? task.LeaseOwnerIncarnation : null,
                        task.Spec.BusinessKey,
                        outcome.ErrorCategory,
                        outcome.ErrorMessage,
                        now,
                        ct).ConfigureAwait(false);
                }
            }

            await UpdateAttemptOutcomeAsync(conn, tx, item.TaskId, item.AttemptEpoch, outcome, ct).ConfigureAwait(false);
            string taskEventType = outcome.Kind switch
            {
                AttemptOutcomeKind.Succeeded => "task.succeeded",
                AttemptOutcomeKind.RetryableFailure => task.AttemptCount < task.MaxAttempts ? "task.retry_wait" : "task.dead",
                AttemptOutcomeKind.LeaseLost => task.AttemptCount < task.MaxAttempts ? "task.lease_lost" : "task.dead",
                AttemptOutcomeKind.PermanentFailure => "task.dead",
                AttemptOutcomeKind.Cancelled => "task.cancelled",
                _ => "task.updated",
            };
            await InsertRunEventInTxAsync(
                conn,
                tx,
                task.RunId,
                run.TenantId,
                taskEventType,
                System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
                {
                    runId = task.RunId.Value.ToString(CultureInfo.InvariantCulture),
                    taskId = item.TaskId.Value.ToString(CultureInfo.InvariantCulture),
                    attemptEpoch = item.AttemptEpoch.Value,
                    outcome = outcome.Kind.ToString(),
                    resultCount = outcome.Effects.Results.Count,
                    childCount = outcome.Effects.ChildTasks.Count + outcome.Effects.RemoteAssets.Count,
                    assetCount = outcome.Effects.StagedAssets.Count,
                }),
                ct).ConfigureAwait(false);
            // Update cached task state in case duplicate task_id appears later in same batch.
            tasksById[item.TaskId.Value] = task with { State = committedNextState };
            if (committedParents is not null)
            {
                committedParents[item.TaskId.Value] = (task.RunId, run.TenantId, outcome.Kind);
            }

            results.Add(new CommitItemResult(item.TaskId, item.AttemptEpoch, true));
        }

        foreach ((long childRunId, List<TaskSubmissionItem> children) in childBatchesByRun)
        {
            (_, int dupCount) = await InsertTasksWithDedupAsync(conn, tx, new RunId(childRunId), children, ct)
                .ConfigureAwait(false);
            await IncrementRunCountersAsync(conn, tx, new RunId(childRunId), children.Count, dupCount, ct)
                .ConfigureAwait(false);
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReleaseOrFailAsync(
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        AttemptOutcome outcome,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(outcome);
        if (outcome.Kind is not (AttemptOutcomeKind.LeaseLost
            or AttemptOutcomeKind.RetryableFailure
            or AttemptOutcomeKind.PermanentFailure
            or AttemptOutcomeKind.Cancelled))
        {
            throw new ArgumentException(
                $"Outcome '{outcome.Kind}' cannot bypass CommitBatchAsync via ReleaseOrFailAsync.",
                nameof(outcome));
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        bool clusterAuthority = await IsClusterAuthorityActiveAsync(conn, tx, ct).ConfigureAwait(false);
        string? unlockedOwner = null;
        (WorkerState State, long Incarnation) workerAuth = default;
        (string? OwnerId, long OwnerIncarnation, long OwnerEpoch, string Status, DateTimeOffset? LeaseUntil) partAuth = default;

        if (clusterAuthority)
        {
            int unlockedPartitionId = 0;
            bool taskExists = false;
            await using (NpgsqlCommand lookupCmd = new("""
                SELECT partition_id, lease_owner
                FROM runtime.task
                WHERE task_id = @task_id;
                """, conn, tx))
            {
                lookupCmd.Parameters.AddWithValue("@task_id", taskId.Value);
                await using NpgsqlDataReader reader = await lookupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    taskExists = true;
                    unlockedPartitionId = reader.GetInt32(0);
                    unlockedOwner = reader.IsDBNull(1) ? null : reader.GetString(1);
                }
            }

            if (!taskExists || string.IsNullOrWhiteSpace(unlockedOwner))
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            // Canonical lock order: cluster.worker -> cluster.partition -> runtime.task.
            bool workerFoundAndValid = false;
            await using (NpgsqlCommand workerCmd = new("""
                SELECT state, incarnation
                FROM cluster.worker
                WHERE worker_id = @worker_id
                FOR SHARE;
                """, conn, tx))
            {
                workerCmd.Parameters.AddWithValue("@worker_id", unlockedOwner);
                await using NpgsqlDataReader reader = await workerCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    workerAuth = ((WorkerState)reader.GetInt32(0), reader.GetInt64(1));
                    workerFoundAndValid = workerAuth.State != WorkerState.Offline && workerAuth.Incarnation > 0;
                }
            }

            if (!workerFoundAndValid)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            bool partFoundAndValid = false;
            await using (NpgsqlCommand partCmd = new("""
                SELECT owner_id, owner_incarnation, owner_epoch, status, lease_until
                FROM cluster.partition
                WHERE partition_id = @pid
                FOR SHARE;
                """, conn, tx))
            {
                partCmd.Parameters.AddWithValue("@pid", unlockedPartitionId);
                await using NpgsqlDataReader reader = await partCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    partAuth = (
                        reader.IsDBNull(0) ? null : reader.GetString(0),
                        reader.GetInt64(1),
                        reader.GetInt64(2),
                        reader.GetString(3),
                        reader.IsDBNull(4) ? null : reader.GetFieldValue<DateTimeOffset>(4));

                    bool statusOk = string.Equals(partAuth.Status, "active", StringComparison.OrdinalIgnoreCase) ||
                        string.Equals(partAuth.Status, "draining", StringComparison.OrdinalIgnoreCase);
                    partFoundAndValid = statusOk &&
                        partAuth.OwnerEpoch > 0 &&
                        string.Equals(partAuth.OwnerId, unlockedOwner, StringComparison.Ordinal) &&
                        partAuth.OwnerIncarnation == workerAuth.Incarnation;
                }
            }

            if (!partFoundAndValid)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }
        }

        await using NpgsqlCommand lockCmd = new("""
            SELECT t.run_id, t.state, t.lease_epoch, t.attempt_count, t.max_attempts, t.spec_json,
                   t.lease_until,
                   t.partition_id, t.lease_owner, COALESCE(t.lease_owner_incarnation, 0),
                   NOT EXISTS (
                       SELECT 1
                       FROM cluster.worker w
                       WHERE w.worker_id = t.lease_owner
                         AND w.incarnation > COALESCE(t.lease_owner_incarnation, 0)
                   ) AS is_incarnation_valid,
                   t.lease_partition_epoch,
                   r.tenant_id, r.spider_id, r.spider_version
            FROM runtime.task t
            INNER JOIN runtime.run r ON r.run_id = t.run_id
            WHERE t.task_id = @task_id
            FOR UPDATE OF t;
            """, conn, tx);
        lockCmd.Parameters.AddWithValue("@task_id", taskId.Value);

        TaskRow? task = null;
        string releaseTenantId = string.Empty;
        string releaseSpiderId = string.Empty;
        string releaseSpiderVersion = string.Empty;
        await using (NpgsqlDataReader reader = await lockCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                task = new TaskRow(
                    new RunId(reader.GetInt64(0)),
                    (TaskState)reader.GetInt32(1),
                    new AttemptEpoch(reader.GetInt64(2)),
                    reader.GetInt32(3),
                    reader.GetInt32(4),
                    TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(5)),
                    reader.IsDBNull(6) ? null : reader.GetFieldValue<DateTimeOffset>(6),
                    reader.GetInt32(7),
                    reader.IsDBNull(8) ? null : reader.GetString(8),
                    reader.GetInt64(9),
                    !reader.IsDBNull(10) && reader.GetBoolean(10),
                    reader.GetInt64(11));
                releaseTenantId = reader.GetString(12);
                releaseSpiderId = reader.GetString(13);
                releaseSpiderVersion = reader.GetString(14);
            }
        }

        // Query PostgreSQL's live clock AFTER worker, partition, and task locks have ALL been acquired.
        DateTimeOffset authoritativeNowAfterLocks = await ReadClockTimestampAsync(conn, tx, ct).ConfigureAwait(false);

        if (task is null ||
            !TaskStateMachine.CanCommit(task.State, task.LeaseEpoch, epoch) ||
            !task.LeaseUntil.HasValue ||
            task.LeaseUntil.Value <= authoritativeNowAfterLocks ||
            !task.IsOwnerIncarnationValid ||
            (clusterAuthority && (!partAuth.LeaseUntil.HasValue ||
                                  partAuth.LeaseUntil.Value <= authoritativeNowAfterLocks ||
                                  task.LeasePartitionEpoch <= 0 ||
                                  task.LeasePartitionEpoch != partAuth.OwnerEpoch ||
                                  !string.Equals(task.LeaseOwner, unlockedOwner, StringComparison.Ordinal) ||
                                  task.LeaseOwnerIncarnation != workerAuth.Incarnation)))
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return false;
        }

        DateTimeOffset now = authoritativeNowAfterLocks;
        TaskState nextState;
        DateTimeOffset nextAvailable = now;
        switch (outcome.Kind)
        {
            case AttemptOutcomeKind.LeaseLost when task.AttemptCount < task.MaxAttempts:
                nextState = TaskState.Ready;
                break;
            case AttemptOutcomeKind.RetryableFailure when task.AttemptCount < task.MaxAttempts:
                nextState = TaskState.RetryWait;
                nextAvailable = now + ComputeRetryDelay(task.Spec, task.AttemptCount, outcome.RetryAfter);
                break;
            case AttemptOutcomeKind.LeaseLost:
            case AttemptOutcomeKind.RetryableFailure:
            case AttemptOutcomeKind.PermanentFailure:
                nextState = TaskState.Dead;
                break;
            case AttemptOutcomeKind.Cancelled:
                nextState = TaskState.Cancelled;
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(outcome), $"Unsupported ReleaseOrFailAsync outcome '{outcome.Kind}'.");
        }

        await UpdateTaskTerminalOrRetryAsync(conn, tx, taskId, nextState, nextAvailable, outcome.ErrorCategory, outcome.ErrorMessage, ct)
            .ConfigureAwait(false);
        await UpdateAttemptOutcomeAsync(conn, tx, taskId, epoch, outcome, ct).ConfigureAwait(false);
        if (outcome.Kind is AttemptOutcomeKind.RetryableFailure or AttemptOutcomeKind.PermanentFailure)
        {
            await InsertTaskFailureEventInTxAsync(
                conn,
                tx,
                releaseTenantId,
                task.RunId.Value,
                releaseSpiderId,
                releaseSpiderVersion,
                taskId.Value,
                epoch.Value,
                "AttemptFailed",
                task.LeaseOwner,
                task.LeaseOwnerIncarnation > 0 ? task.LeaseOwnerIncarnation : null,
                task.Spec.BusinessKey,
                outcome.ErrorCategory,
                outcome.ErrorMessage,
                now,
                ct).ConfigureAwait(false);
        }

        if (nextState == TaskState.Dead)
        {
            await InsertTaskFailureEventInTxAsync(
                conn,
                tx,
                releaseTenantId,
                task.RunId.Value,
                releaseSpiderId,
                releaseSpiderVersion,
                taskId.Value,
                epoch.Value,
                "EnteredDead",
                task.LeaseOwner,
                task.LeaseOwnerIncarnation > 0 ? task.LeaseOwnerIncarnation : null,
                task.Spec.BusinessKey,
                outcome.ErrorCategory,
                outcome.ErrorMessage,
                now,
                ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int maxBatch, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatch);
        DateTimeOffset cutoff = utcNow.ToUniversalTime();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand promoteCmd = new("""
            UPDATE runtime.task
            SET state = @ready,
                updated_at = clock_timestamp()
            WHERE state = @retry_wait
              AND available_at <= LEAST(@cutoff, clock_timestamp());
            """, conn, tx))
        {
            promoteCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            promoteCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
            promoteCmd.Parameters.Add(new NpgsqlParameter("@cutoff", NpgsqlDbType.TimestampTz) { Value = cutoff });
            await promoteCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        List<(long TaskId, long Epoch, bool Exhausted, string TenantId, long RunId, string SpiderId, string SpiderVersion, string? WorkerId, long? WorkerIncarnation, string? BusinessKey, DateTimeOffset OccurredAt)> recovered = [];
        await using (NpgsqlCommand recCmd = new("""
            WITH expired AS (
                SELECT t.task_id, t.run_id, t.lease_epoch, t.lease_owner, t.lease_owner_incarnation,
                       t.business_key, (t.attempt_count >= t.max_attempts) AS exhausted
                FROM runtime.task t
                WHERE t.state IN (@leased, @running)
                  AND t.lease_until IS NOT NULL
                  AND t.lease_until <= LEAST(@cutoff, clock_timestamp())
                ORDER BY t.lease_until ASC
                LIMIT @max_batch
                FOR UPDATE OF t SKIP LOCKED
            )
            UPDATE runtime.task t
            SET state = CASE WHEN expired.exhausted THEN @dead ELSE @ready END,
                lease_owner = NULL,
                lease_owner_incarnation = NULL,
                lease_partition_epoch = 0,
                lease_until = NULL,
                last_error_category = 'LeaseExpired',
                last_error_message = CASE WHEN expired.exhausted THEN 'MaxAttempts exhausted on lease expiry.' ELSE NULL END,
                updated_at = clock_timestamp()
            FROM expired
            INNER JOIN runtime.run r ON r.run_id = expired.run_id
            WHERE t.task_id = expired.task_id
              AND t.state IN (@leased, @running)
              AND t.lease_until IS NOT NULL
              AND t.lease_until <= LEAST(@cutoff, clock_timestamp())
            RETURNING t.task_id, expired.lease_epoch, expired.exhausted,
                      r.tenant_id, t.run_id, r.spider_id, r.spider_version,
                      expired.lease_owner, expired.lease_owner_incarnation, expired.business_key, t.updated_at;
            """, conn, tx))
        {
            recCmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
            recCmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
            recCmd.Parameters.Add(new NpgsqlParameter("@cutoff", NpgsqlDbType.TimestampTz) { Value = cutoff });
            recCmd.Parameters.AddWithValue("@max_batch", maxBatch);
            recCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            recCmd.Parameters.AddWithValue("@dead", (int)TaskState.Dead);

            await using NpgsqlDataReader reader = await recCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                recovered.Add((
                    reader.GetInt64(0),
                    reader.GetInt64(1),
                    reader.GetBoolean(2),
                    reader.GetString(3),
                    reader.GetInt64(4),
                    reader.GetString(5),
                    reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.IsDBNull(8) ? null : reader.GetInt64(8),
                    reader.IsDBNull(9) ? null : reader.GetString(9),
                    reader.GetFieldValue<DateTimeOffset>(10).ToUniversalTime()));
            }
        }

        if (recovered.Count > 0)
        {
            await using NpgsqlBatch attBatch = new(conn, tx);
            foreach (var r in recovered)
            {
                NpgsqlBatchCommand cmd = new("""
                    UPDATE runtime.attempt
                    SET outcome = @lease_lost,
                        error_category = 'LeaseExpired',
                        error_message = @err_msg,
                        completed_at = clock_timestamp()
                    WHERE task_id = @task_id AND lease_epoch = @epoch AND outcome IS NULL;
                    """);
                cmd.Parameters.AddWithValue("@lease_lost", (int)AttemptOutcomeKind.LeaseLost);
                cmd.Parameters.Add(new NpgsqlParameter("@err_msg", NpgsqlDbType.Text)
                {
                    Value = r.Exhausted ? "MaxAttempts exhausted on lease expiry." : DBNull.Value,
                });
                cmd.Parameters.AddWithValue("@task_id", r.TaskId);
                cmd.Parameters.AddWithValue("@epoch", r.Epoch);
                attBatch.BatchCommands.Add(cmd);

                attBatch.BatchCommands.Add(BuildTaskFailureEventBatchCommand(
                    r.TenantId, r.RunId, r.SpiderId, r.SpiderVersion, r.TaskId, r.Epoch,
                    "AttemptFailed", r.WorkerId, r.WorkerIncarnation, r.BusinessKey,
                    "LeaseExpired", r.Exhausted ? "MaxAttempts exhausted on lease expiry." : "Lease expired.",
                    r.OccurredAt));

                if (r.Exhausted)
                {
                    attBatch.BatchCommands.Add(BuildTaskFailureEventBatchCommand(
                        r.TenantId, r.RunId, r.SpiderId, r.SpiderVersion, r.TaskId, r.Epoch,
                        "EnteredDead", r.WorkerId, r.WorkerIncarnation, r.BusinessKey,
                        "LeaseExpired", "MaxAttempts exhausted on lease expiry.",
                        r.OccurredAt));
                }
            }

            await attBatch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return recovered.Count;
    }

    /// <inheritdoc />
    public async ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT task_id, run_id, state, lease_epoch, spec_json, created_at, updated_at
            FROM runtime.task
            WHERE task_id = @task_id;
            """, conn);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new TaskQueryRecord(
            new GlobalTaskId(reader.GetInt64(0)),
            new RunId(reader.GetInt64(1)),
            (TaskState)reader.GetInt32(2),
            new AttemptEpoch(reader.GetInt64(3)),
            TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(4)),
            reader.GetFieldValue<DateTimeOffset>(5),
            reader.GetFieldValue<DateTimeOffset>(6));
    }

    /// <inheritdoc />
    public async ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        RunRecord? run = await ReadRunAsync(conn, tx: null, runId, forUpdate: false, forShare: false, ct).ConfigureAwait(false);
        if (run is null)
        {
            return null;
        }

        TaskStateCounts counts = await ReadTaskStateCountsAsync(conn, tx: null, runId, ct).ConfigureAwait(false);
        long unexpanded = await ReadUnexpandedBlockCountAsync(conn, tx: null, runId, ct).ConfigureAwait(false);
        long transferPending = await ReadPendingShardTransferCountAsync(conn, tx: null, runId, ct).ConfigureAwait(false);
        TimeSpan? oldestWaiting = null;
        if (counts.Ready > 0 && counts.MinReadyAvailableAt.HasValue)
        {
            TimeSpan age = DateTimeOffset.UtcNow - counts.MinReadyAvailableAt.Value;
            oldestWaiting = age < TimeSpan.Zero ? TimeSpan.Zero : age;
        }

        return new RunProgressSnapshot(
            runId,
            run.State,
            run.DiscoveredCount,
            counts.Total,
            run.DuplicateCount,
            counts.Ready,
            counts.Leased,
            counts.Running,
            counts.RetryWait,
            counts.Succeeded,
            counts.Dead,
            counts.Cancelled,
            Unexpanded: unexpanded,
            TransferPending: transferPending,
            run.IsInputSealed,
            oldestWaiting);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        foreach (LocalIdBucket bucket in _idBuckets.Values)
        {
            bucket.Dispose();
        }

        if (_ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static void ValidateOptions(PostgresFrontierStoreOptions options)
    {
        if (options.PartitionCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "PartitionCount must be positive.");
        }

        if (options.HiLoBlockSize <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "HiLoBlockSize must be positive.");
        }

        if (options.CopyThreshold <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "CopyThreshold must be positive.");
        }
    }

    private ValueTask<long> NextIdAsync(string idNamespace, CancellationToken ct)
    {
        LocalIdBucket bucket = _idBuckets.GetOrAdd(idNamespace, static ns => new LocalIdBucket(ns));
        return bucket.TryTakeFast(out long fastId)
            ? ValueTask.FromResult(fastId)
            : bucket.RefillAndTakeAsync(this, _options.HiLoBlockSize, ct);
    }

    private ValueTask<(List<TaskSubmissionReceipt> Receipts, int DupCount)> InsertTasksWithDedupAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        CancellationToken ct) =>
        InsertTasksWithDedupAsync(conn, tx, runId, items, blockIds: null, blockOrdinals: null, ct);

    private async ValueTask<(List<TaskSubmissionReceipt> Receipts, int DupCount)> InsertTasksWithDedupAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        IReadOnlyList<long>? blockIds,
        IReadOnlyList<long>? blockOrdinals,
        CancellationToken ct)
    {
        // Acquire advisory locks in deterministic sorted order to prevent AB-BA deadlocks across concurrent batches.
        List<(string ScopeKey, long FpHi, long FpLo)> distinctLockKeys = [];
        HashSet<(string ScopeKey, long FpHi, long FpLo)> seenLockKeys = [];

        for (int idx = 0; idx < items.Count; idx++)
        {
            TaskSubmissionItem item = items[idx];
            long? blockId = blockIds is not null ? blockIds[idx] : null;
            long? blockOrdinal = blockOrdinals is not null ? blockOrdinals[idx] : null;
            if (!item.Task.DedupPolicy.Enabled)
            {
                continue;
            }

            string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(item.DedupKey.Scope);
            (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(item.DedupKey.Fingerprint);
            (string ScopeKey, long FpHi, long FpLo) lk = (scopeKey, fpHi, fpLo);
            if (seenLockKeys.Add(lk))
            {
                distinctLockKeys.Add(lk);
            }
        }

        if (distinctLockKeys.Count > 0)
        {
            distinctLockKeys.Sort(static (a, b) =>
            {
                int cmp = StringComparer.Ordinal.Compare(a.ScopeKey, b.ScopeKey);
                if (cmp != 0)
                {
                    return cmp;
                }

                cmp = a.FpHi.CompareTo(b.FpHi);
                return cmp != 0 ? cmp : a.FpLo.CompareTo(b.FpLo);
            });

            await using NpgsqlBatch lockBatch = new(conn, tx);
            foreach ((string scopeKey, _, long fpLo) in distinctLockKeys)
            {
                NpgsqlBatchCommand lockCmd = new("SELECT pg_advisory_xact_lock(hashtext(@scope), @fp_lo_int);");
                lockCmd.Parameters.AddWithValue("@scope", scopeKey);
                lockCmd.Parameters.AddWithValue("@fp_lo_int", unchecked((int)fpLo));
                lockBatch.BatchCommands.Add(lockCmd);
            }

            await lockBatch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        List<TaskSubmissionReceipt> receipts = new(items.Count);
        List<PendingTaskInsert> toInsert = [];
        List<PendingKeyInsert> keysToInsert = [];
        Dictionary<(string ScopeKey, long FpHi, long FpLo), List<(byte[] Bytes, GlobalTaskId TaskId, int Ordinal)>> cachedBuckets = new();
        int dupCount = 0;

        for (int idx = 0; idx < items.Count; idx++)
        {
            TaskSubmissionItem item = items[idx];
            long? blockId = blockIds is not null ? blockIds[idx] : null;
            long? blockOrdinal = blockOrdinals is not null ? blockOrdinals[idx] : null;
            if (item.Task.DedupPolicy.Enabled)
            {
                string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(item.DedupKey.Scope);
                (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(item.DedupKey.Fingerprint);
                (string ScopeKey, long FpHi, long FpLo) bucketKey = (scopeKey, fpHi, fpLo);

                if (!cachedBuckets.TryGetValue(bucketKey, out List<(byte[] Bytes, GlobalTaskId TaskId, int Ordinal)>? entries))
                {
                    entries = await ReadKeyBucketAsync(conn, tx, scopeKey, fpHi, fpLo, ct).ConfigureAwait(false);
                    cachedBuckets[bucketKey] = entries;
                }

                ReadOnlySpan<byte> canonicalSpan = item.DedupKey.CanonicalKeyBytes.Span;
                GlobalTaskId? existing = null;
                int maxOrdinal = -1;
                foreach ((byte[] existingBytes, GlobalTaskId existingId, int ordinal) in entries)
                {
                    if (ordinal > maxOrdinal)
                    {
                        maxOrdinal = ordinal;
                    }

                    if (existingBytes.AsSpan().SequenceEqual(canonicalSpan))
                    {
                        existing = existingId;
                        break;
                    }
                }

                if (existing.HasValue)
                {
                    dupCount++;
                    receipts.Add(new TaskSubmissionReceipt(existing.Value, item.DedupKey, AcceptedAsNew: false, ExistingTaskId: existing.Value));
                    continue;
                }

                GlobalTaskId newTaskId = new(await NextIdAsync("task", ct).ConfigureAwait(false));
                byte[] canonicalCopy = item.DedupKey.CanonicalKeyBytes.ToArray();
                int nextOrdinal = maxOrdinal + 1;
                entries.Add((canonicalCopy, newTaskId, nextOrdinal));
                keysToInsert.Add(new PendingKeyInsert(scopeKey, fpHi, fpLo, nextOrdinal, canonicalCopy, newTaskId.Value));
                toInsert.Add(BuildPendingTask(runId, newTaskId, item.Task, item.DedupKey.Fingerprint, blockId, blockOrdinal));
                receipts.Add(new TaskSubmissionReceipt(newTaskId, item.DedupKey, AcceptedAsNew: true));
            }
            else
            {
                GlobalTaskId newTaskId = new(await NextIdAsync("task", ct).ConfigureAwait(false));
                toInsert.Add(BuildPendingTask(runId, newTaskId, item.Task, item.DedupKey.Fingerprint, blockId, blockOrdinal));
                receipts.Add(new TaskSubmissionReceipt(newTaskId, item.DedupKey, AcceptedAsNew: true));
            }
        }

        if (keysToInsert.Count > 0)
        {
            await InsertKeyIndexRowsAsync(conn, tx, keysToInsert, ct).ConfigureAwait(false);
        }

        if (toInsert.Count > 0)
        {
            if (toInsert.Count >= _options.CopyThreshold)
            {
                await BulkCopyInsertTasksAsync(conn, tx, toInsert, ct).ConfigureAwait(false);
            }
            else
            {
                await BatchInsertTasksAsync(conn, tx, toInsert, ct).ConfigureAwait(false);
            }
        }

        return (receipts, dupCount);
    }

    private PendingTaskInsert BuildPendingTask(
        RunId runId,
        GlobalTaskId taskId,
        TaskSpec spec,
        UInt128 fingerprint,
        long? blockId = null,
        long? blockOrdinal = null)
    {
        int partitionId = _options.PartitionCount == 1
            ? 0
            : (int)((ulong)fingerprint % (uint)_options.PartitionCount);

        DateTimeOffset availableAt = (spec.DueAtUtc ?? DateTimeOffset.UtcNow).ToUniversalTime();
        DateTimeOffset? deadlineAt = spec.DeadlineUtc?.ToUniversalTime();
        byte[] specJson = TaskSpecJsonCodec.Serialize(spec);

        return new PendingTaskInsert(
            taskId.Value,
            partitionId,
            runId.Value,
            spec.ParentTaskId?.Value,
            (int)spec.Kind,
            (int)TaskState.Ready,
            spec.Priority,
            availableAt,
            deadlineAt,
            Math.Max(1, spec.RetryPolicy.MaxAttempts),
            spec.BusinessKey,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.SessionAffinityKey,
            spec.TargetName,
            spec.SchemaId,
            specJson,
            blockId,
            blockOrdinal);
    }

    private static async ValueTask<List<(byte[] Bytes, GlobalTaskId TaskId, int Ordinal)>> ReadKeyBucketAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string scopeKey,
        long fpHi,
        long fpLo,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT canonical_key, task_id, collision_ordinal
            FROM frontier.key_index
            WHERE scope_key = @scope
              AND fingerprint_hi = @hi
              AND fingerprint_lo = @lo
            ORDER BY collision_ordinal ASC;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@scope", scopeKey);
        cmd.Parameters.AddWithValue("@hi", fpHi);
        cmd.Parameters.AddWithValue("@lo", fpLo);

        List<(byte[], GlobalTaskId, int)> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add((
                reader.GetFieldValue<byte[]>(0),
                new GlobalTaskId(reader.GetInt64(1)),
                reader.GetInt32(2)));
        }

        return list;
    }

    private static async ValueTask InsertKeyIndexRowsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<PendingKeyInsert> rows,
        CancellationToken ct)
    {
        await using NpgsqlBatch batch = new(conn, tx);
        foreach (PendingKeyInsert row in rows)
        {
            NpgsqlBatchCommand cmd = new("""
                INSERT INTO frontier.key_index (
                    scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at)
                VALUES (@scope, @hi, @lo, @ord, @key, @task_id, clock_timestamp());
                """);
            cmd.Parameters.AddWithValue("@scope", row.ScopeKey);
            cmd.Parameters.AddWithValue("@hi", row.FpHi);
            cmd.Parameters.AddWithValue("@lo", row.FpLo);
            cmd.Parameters.AddWithValue("@ord", row.Ordinal);
            cmd.Parameters.AddWithValue("@key", row.CanonicalKey);
            cmd.Parameters.AddWithValue("@task_id", row.TaskId);
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask BatchInsertTasksAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<PendingTaskInsert> rows,
        CancellationToken ct)
    {
        await using NpgsqlBatch batch = new(conn, tx);
        foreach (PendingTaskInsert row in rows)
        {
            NpgsqlBatchCommand cmd = new("""
                INSERT INTO runtime.task (
                    task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                    available_at, deadline_at, lease_owner, lease_owner_incarnation,
                    lease_epoch, lease_until, attempt_count, max_attempts, business_key,
                    source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                    spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at, updated_at)
                VALUES (
                    @task_id, @partition_id, @run_id, @parent_task_id, @task_kind, @state, @priority_bucket,
                    @available_at, @deadline_at, NULL, NULL,
                    0, NULL, 0, @max_attempts, @business_key,
                    @source_id, @auth_scope, @session_key, @target_name, @schema_id,
                    @spec_json, @block_id, @block_ordinal, NULL, NULL, clock_timestamp(), clock_timestamp());
                """);
            cmd.Parameters.AddWithValue("@task_id", row.TaskId);
            cmd.Parameters.AddWithValue("@partition_id", row.PartitionId);
            cmd.Parameters.AddWithValue("@run_id", row.RunId);
            cmd.Parameters.Add(new NpgsqlParameter("@parent_task_id", NpgsqlDbType.Bigint) { Value = (object?)row.ParentTaskId ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@task_kind", row.TaskKind);
            cmd.Parameters.AddWithValue("@state", row.State);
            cmd.Parameters.AddWithValue("@priority_bucket", row.PriorityBucket);
            cmd.Parameters.Add(new NpgsqlParameter("@available_at", NpgsqlDbType.TimestampTz) { Value = row.AvailableAtUtc });
            cmd.Parameters.Add(new NpgsqlParameter("@deadline_at", NpgsqlDbType.TimestampTz) { Value = (object?)row.DeadlineAtUtc ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@max_attempts", row.MaxAttempts);
            cmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)row.BusinessKey ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@source_id", row.SourceId);
            cmd.Parameters.AddWithValue("@auth_scope", row.AuthorizationScope);
            cmd.Parameters.Add(new NpgsqlParameter("@session_key", NpgsqlDbType.Text) { Value = (object?)row.SessionAffinityKey ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@target_name", row.TargetName);
            cmd.Parameters.AddWithValue("@schema_id", row.SchemaId);
            cmd.Parameters.AddWithValue("@spec_json", row.SpecJson);
            cmd.Parameters.Add(new NpgsqlParameter("@block_id", NpgsqlDbType.Bigint) { Value = (object?)row.BlockId ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@block_ordinal", NpgsqlDbType.Bigint) { Value = (object?)row.BlockOrdinal ?? DBNull.Value });
            batch.BatchCommands.Add(cmd);
        }

        await batch.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask BulkCopyInsertTasksAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        IReadOnlyList<PendingTaskInsert> rows,
        CancellationToken ct)
    {
        await using (NpgsqlCommand createStage = new("""
            CREATE TEMP TABLE IF NOT EXISTS pg_temp.stage_task (
                task_id BIGINT NOT NULL,
                partition_id INT NOT NULL,
                run_id BIGINT NOT NULL,
                parent_task_id BIGINT NULL,
                task_kind INT NOT NULL,
                state INT NOT NULL,
                priority_bucket INT NOT NULL,
                available_at TIMESTAMPTZ NOT NULL,
                deadline_at TIMESTAMPTZ NULL,
                max_attempts INT NOT NULL,
                business_key TEXT NULL,
                source_id TEXT NOT NULL,
                authorization_scope TEXT NOT NULL,
                session_affinity_key TEXT NULL,
                target_name TEXT NOT NULL,
                schema_id TEXT NOT NULL,
                spec_json BYTEA NOT NULL,
                block_id BIGINT NULL,
                block_ordinal BIGINT NULL
            ) ON COMMIT DELETE ROWS;
            TRUNCATE pg_temp.stage_task;
            """, conn, tx))
        {
            await createStage.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlBinaryImporter importer = await conn.BeginBinaryImportAsync("""
            COPY pg_temp.stage_task (
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at, deadline_at, max_attempts, business_key, source_id,
                authorization_scope, session_affinity_key, target_name, schema_id, spec_json,
                block_id, block_ordinal)
            FROM STDIN (FORMAT BINARY)
            """, ct).ConfigureAwait(false))
        {
            foreach (PendingTaskInsert row in rows)
            {
                await importer.StartRowAsync(ct).ConfigureAwait(false);
                await importer.WriteAsync(row.TaskId, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.PartitionId, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.RunId, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                if (row.ParentTaskId.HasValue)
                {
                    await importer.WriteAsync(row.ParentTaskId.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                }
                else
                {
                    await importer.WriteNullAsync(ct).ConfigureAwait(false);
                }

                await importer.WriteAsync(row.TaskKind, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.State, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.PriorityBucket, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.AvailableAtUtc, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);
                if (row.DeadlineAtUtc.HasValue)
                {
                    await importer.WriteAsync(row.DeadlineAtUtc.Value, NpgsqlDbType.TimestampTz, ct).ConfigureAwait(false);
                }
                else
                {
                    await importer.WriteNullAsync(ct).ConfigureAwait(false);
                }

                await importer.WriteAsync(row.MaxAttempts, NpgsqlDbType.Integer, ct).ConfigureAwait(false);
                if (row.BusinessKey is not null)
                {
                    await importer.WriteAsync(row.BusinessKey, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                }
                else
                {
                    await importer.WriteNullAsync(ct).ConfigureAwait(false);
                }

                await importer.WriteAsync(row.SourceId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.AuthorizationScope, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                if (row.SessionAffinityKey is not null)
                {
                    await importer.WriteAsync(row.SessionAffinityKey, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                }
                else
                {
                    await importer.WriteNullAsync(ct).ConfigureAwait(false);
                }

                await importer.WriteAsync(row.TargetName, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.SchemaId, NpgsqlDbType.Text, ct).ConfigureAwait(false);
                await importer.WriteAsync(row.SpecJson, NpgsqlDbType.Bytea, ct).ConfigureAwait(false);
                if (row.BlockId.HasValue)
                {
                    await importer.WriteAsync(row.BlockId.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                }
                else
                {
                    await importer.WriteNullAsync(ct).ConfigureAwait(false);
                }

                if (row.BlockOrdinal.HasValue)
                {
                    await importer.WriteAsync(row.BlockOrdinal.Value, NpgsqlDbType.Bigint, ct).ConfigureAwait(false);
                }
                else
                {
                    await importer.WriteNullAsync(ct).ConfigureAwait(false);
                }
            }

            await importer.CompleteAsync(ct).ConfigureAwait(false);
        }

        await using NpgsqlCommand mergeCmd = new("""
            INSERT INTO runtime.task (
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at, deadline_at, lease_owner, lease_owner_incarnation,
                lease_epoch, lease_until, attempt_count, max_attempts, business_key,
                source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at, updated_at)
            SELECT
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at, deadline_at, NULL, NULL,
                0, NULL, 0, max_attempts, business_key,
                source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                spec_json, block_id, block_ordinal, NULL, NULL, clock_timestamp(), clock_timestamp()
            FROM pg_temp.stage_task
            ON CONFLICT (task_id) DO NOTHING;
            """, conn, tx);
        await mergeCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdateTaskTerminalOrRetryAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        GlobalTaskId taskId,
        TaskState nextState,
        DateTimeOffset availableAtUtc,
        string? errorCategory,
        string? errorMessage,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.task
            SET state = @state,
                available_at = @available_at,
                lease_owner = NULL,
                lease_owner_incarnation = NULL,
                lease_partition_epoch = 0,
                lease_until = NULL,
                last_error_category = @err_cat,
                last_error_message = @err_msg,
                updated_at = clock_timestamp()
            WHERE task_id = @task_id;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@state", (int)nextState);
        cmd.Parameters.Add(new NpgsqlParameter("@available_at", NpgsqlDbType.TimestampTz) { Value = availableAtUtc.ToUniversalTime() });
        cmd.Parameters.Add(new NpgsqlParameter("@err_cat", NpgsqlDbType.Text) { Value = (object?)errorCategory ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@err_msg", NpgsqlDbType.Text) { Value = (object?)errorMessage ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdateAttemptOutcomeAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        AttemptOutcome outcome,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.attempt
            SET outcome = @outcome,
                error_category = @err_cat,
                error_message = @err_msg,
                completed_at = clock_timestamp()
            WHERE task_id = @task_id AND lease_epoch = @epoch;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@outcome", (int)outcome.Kind);
        cmd.Parameters.Add(new NpgsqlParameter("@err_cat", NpgsqlDbType.Text) { Value = (object?)outcome.ErrorCategory ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@err_msg", NpgsqlDbType.Text) { Value = (object?)outcome.ErrorMessage ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        cmd.Parameters.AddWithValue("@epoch", epoch.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask IncrementRunCountersAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        int discoveredDelta,
        int duplicateDelta,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.run
            SET discovered_count = discovered_count + @disc,
                duplicate_count = duplicate_count + @dup,
                updated_at = clock_timestamp()
            WHERE run_id = @run_id;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@disc", (long)discoveredDelta);
        cmd.Parameters.AddWithValue("@dup", (long)duplicateDelta);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertTaskFailureEventInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string tenantId,
        long runId,
        string spiderId,
        string spiderVersion,
        long taskId,
        long attemptEpoch,
        string eventKind,
        string? workerId,
        long? workerIncarnation,
        string? businessKey,
        string? errorCategory,
        string? errorMessage,
        DateTimeOffset occurredAtUtc,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.task_failure_event (
                tenant_id, run_id, spider_id, spider_version, task_id, attempt_epoch,
                event_kind, worker_id, worker_incarnation, business_key,
                error_category, error_message, occurred_at)
            VALUES (
                @tenant_id, @run_id, @spider_id, @spider_version, @task_id, @attempt_epoch,
                @event_kind, @worker_id, @worker_incarnation, @business_key,
                @error_category, @error_message, @occurred_at);
            """, conn, tx);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId);
        cmd.Parameters.AddWithValue("@run_id", runId);
        cmd.Parameters.AddWithValue("@spider_id", spiderId);
        cmd.Parameters.AddWithValue("@spider_version", spiderVersion);
        cmd.Parameters.AddWithValue("@task_id", taskId);
        cmd.Parameters.AddWithValue("@attempt_epoch", attemptEpoch);
        cmd.Parameters.AddWithValue("@event_kind", eventKind);
        cmd.Parameters.Add(new NpgsqlParameter("@worker_id", NpgsqlDbType.Text) { Value = (object?)workerId ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@worker_incarnation", NpgsqlDbType.Bigint) { Value = workerIncarnation.HasValue ? workerIncarnation.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)businessKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@error_category", NpgsqlDbType.Text) { Value = (object?)errorCategory ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@error_message", NpgsqlDbType.Text) { Value = (object?)errorMessage ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@occurred_at", NpgsqlDbType.TimestampTz) { Value = occurredAtUtc.ToUniversalTime() });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static NpgsqlBatchCommand BuildTaskFailureEventBatchCommand(
        string tenantId,
        long runId,
        string spiderId,
        string spiderVersion,
        long taskId,
        long attemptEpoch,
        string eventKind,
        string? workerId,
        long? workerIncarnation,
        string? businessKey,
        string? errorCategory,
        string? errorMessage,
        DateTimeOffset occurredAtUtc)
    {
        NpgsqlBatchCommand cmd = new("""
            INSERT INTO runtime.task_failure_event (
                tenant_id, run_id, spider_id, spider_version, task_id, attempt_epoch,
                event_kind, worker_id, worker_incarnation, business_key,
                error_category, error_message, occurred_at)
            VALUES (
                @tenant_id, @run_id, @spider_id, @spider_version, @task_id, @attempt_epoch,
                @event_kind, @worker_id, @worker_incarnation, @business_key,
                @error_category, @error_message, @occurred_at);
            """);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId);
        cmd.Parameters.AddWithValue("@run_id", runId);
        cmd.Parameters.AddWithValue("@spider_id", spiderId);
        cmd.Parameters.AddWithValue("@spider_version", spiderVersion);
        cmd.Parameters.AddWithValue("@task_id", taskId);
        cmd.Parameters.AddWithValue("@attempt_epoch", attemptEpoch);
        cmd.Parameters.AddWithValue("@event_kind", eventKind);
        cmd.Parameters.Add(new NpgsqlParameter("@worker_id", NpgsqlDbType.Text) { Value = (object?)workerId ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@worker_incarnation", NpgsqlDbType.Bigint) { Value = workerIncarnation.HasValue ? workerIncarnation.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)businessKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@error_category", NpgsqlDbType.Text) { Value = (object?)errorCategory ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@error_message", NpgsqlDbType.Text) { Value = (object?)errorMessage ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@occurred_at", NpgsqlDbType.TimestampTz) { Value = occurredAtUtc.ToUniversalTime() });
        return cmd;
    }

    private static async ValueTask<(DateTimeOffset UpdatedAt, DateTimeOffset? StartedAt, DateTimeOffset? TerminalAt)> UpdateRunLifecycleAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        RunLifecycleSnapshot snapshot,
        CancellationToken ct)
    {
        DateTimeOffset txNow = await ReadClockTimestampAsync(conn, tx, ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.run
            SET state = @state,
                pause_mode = @pause_mode,
                generation = @generation,
                command_revision = @revision,
                started_at = CASE WHEN @state = 1 THEN COALESCE(started_at, @now) ELSE started_at END,
                terminal_at = CASE WHEN @state IN (5, 6, 7, 8) THEN COALESCE(terminal_at, @now) ELSE terminal_at END,
                updated_at = @now
            WHERE run_id = @run_id
            RETURNING updated_at, started_at, terminal_at;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@state", (int)snapshot.State);
        cmd.Parameters.Add(new NpgsqlParameter("@pause_mode", NpgsqlDbType.Integer)
        {
            Value = snapshot.ActivePauseMode.HasValue ? (int)snapshot.ActivePauseMode.Value : DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@generation", snapshot.Generation.Value);
        cmd.Parameters.AddWithValue("@revision", snapshot.CommandRevision.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = txNow });
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        return (
            reader.GetFieldValue<DateTimeOffset>(0),
            reader.IsDBNull(1) ? null : reader.GetFieldValue<DateTimeOffset>(1),
            reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2));
    }

    private static async ValueTask InsertRunEventInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        TenantId tenantId,
        string eventType,
        byte[] payloadUtf8Json,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.run_event (run_id, tenant_id, event_type, payload_json, occurred_at)
            VALUES (@run_id, @tenant_id, @event_type, @payload, clock_timestamp());
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@event_type", eventType);
        cmd.Parameters.AddWithValue("@payload", payloadUtf8Json);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<bool> HasRunSealedEventAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT EXISTS(
                SELECT 1
                FROM runtime.run_event
                WHERE run_id = @run_id
                  AND event_type = 'run.sealed'
            );
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        return (bool)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    private static async ValueTask EnsurePinnedPluginAllowsExternalSubmitAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SpiderVersionId versionId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT lifecycle_state
            FROM runtime.plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
            FOR SHARE;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        if (scalar is int stateInt && (PluginLifecycleState)stateInt != PluginLifecycleState.Active)
        {
            throw new InvalidStateTransitionException(
                $"Plugin version '{versionId}' is in state '{(PluginLifecycleState)stateInt}'; external seed append is forbidden.");
        }
    }

    private static async ValueTask<RunRecord> RequireRunForUpdateAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        CancellationToken ct) =>
        await ReadRunAsync(conn, tx, runId, forUpdate: true, forShare: false, ct).ConfigureAwait(false)
        ?? throw new InvalidOperationException($"Run {runId} does not exist.");

    private static async ValueTask<RunRecord?> ReadRunAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        bool forUpdate,
        bool forShare,
        CancellationToken ct)
    {
        string lockClause = forUpdate ? "FOR UPDATE" : forShare ? "FOR SHARE" : string.Empty;
        await using NpgsqlCommand cmd = new($"""
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at, updated_at,
                   started_at, terminal_at, source_kind, plan_id
            FROM runtime.run
            WHERE run_id = @run_id
            {lockClause};
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapRunRecord(reader) : null;
    }

    private static async ValueTask<RunRecord?> ReadRunByIdempotencyKeyAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at, updated_at,
                   started_at, terminal_at, source_kind, plan_id
            FROM runtime.run
            WHERE idempotency_key = @idem;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@idem", idempotencyKey);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapRunRecord(reader) : null;
    }

    private static RunRecord MapRunRecord(NpgsqlDataReader reader) =>
        new(
            new RunId(reader.GetInt64(0)),
            new TenantId(reader.GetString(1)),
            new SolutionId(reader.GetString(2)),
            new SpiderId(reader.GetString(3)),
            new SpiderVersionId(reader.GetString(4), reader.GetString(5), reader.GetString(6)),
            (RunState)reader.GetInt32(7),
            reader.IsDBNull(8) ? null : (PauseMode)reader.GetInt32(8),
            new RunGeneration(reader.GetInt64(9)),
            new CommandRevision(reader.GetInt64(10)),
            reader.GetBoolean(11),
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.GetInt64(13),
            reader.GetInt64(14),
            reader.GetFieldValue<DateTimeOffset>(15),
            reader.GetFieldValue<DateTimeOffset>(16),
            reader.IsDBNull(17) ? null : reader.GetFieldValue<DateTimeOffset>(17),
            reader.IsDBNull(18) ? null : reader.GetFieldValue<DateTimeOffset>(18),
            reader.IsDBNull(19) ? null : reader.GetString(19),
            reader.IsDBNull(20) ? null : reader.GetString(20));

    private static async ValueTask<long> CountActiveLeasesAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT COUNT(*)
            FROM runtime.task
            WHERE run_id = @run_id AND state IN (@leased, @running);
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
        cmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
        return (long)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    private static async ValueTask<TaskStateCounts> ReadTaskStateCountsAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT state, COUNT(*), MIN(available_at)
            FROM runtime.task
            WHERE run_id = @run_id
            GROUP BY state;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        TaskStateCounts counts = new();
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            TaskState state = (TaskState)reader.GetInt32(0);
            long count = reader.GetInt64(1);
            switch (state)
            {
                case TaskState.Blocked:
                    counts.Blocked = count;
                    break;
                case TaskState.Ready:
                    counts.Ready = count;
                    counts.MinReadyAvailableAt = reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2);
                    break;
                case TaskState.Leased:
                    counts.Leased = count;
                    break;
                case TaskState.Running:
                    counts.Running = count;
                    break;
                case TaskState.Succeeded:
                    counts.Succeeded = count;
                    break;
                case TaskState.RetryWait:
                    counts.RetryWait = count;
                    break;
                case TaskState.Dead:
                    counts.Dead = count;
                    break;
                case TaskState.Cancelled:
                    counts.Cancelled = count;
                    break;
            }
        }

        return counts;
    }

    private static TaskSpec WithParentTaskId(TaskSpec spec, GlobalTaskId parentTaskId) =>
        new(
            spec.Kind,
            spec.SpiderId,
            spec.SpiderVersion,
            spec.TargetName,
            spec.SchemaId,
            spec.InputUtf8Json,
            spec.LargeInputRef,
            spec.DeclarativeRequest,
            spec.BusinessKey,
            spec.TenantId,
            spec.SolutionId,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.SessionAffinityKey,
            spec.Priority,
            spec.DueAtUtc,
            spec.DeadlineUtc,
            spec.DedupPolicy,
            spec.RetryPolicy,
            parentTaskId);

    private static DedupKey ComputeDedupKey(RunId runId, TaskSpec spec)
    {
        string scopeId = spec.DedupPolicy.ScopeKind switch
        {
            DedupScopeKind.Run => runId.Value.ToString(CultureInfo.InvariantCulture),
            DedupScopeKind.Spider => spec.SpiderId.Value,
            DedupScopeKind.CrossRun => spec.DedupPolicy.CustomScopeId ?? spec.SpiderId.Value,
            _ => runId.Value.ToString(CultureInfo.InvariantCulture),
        };

        DedupScope scope = new(
            spec.TenantId,
            spec.DedupPolicy.ScopeKind,
            scopeId,
            spec.SourceId,
            spec.AuthorizationScope,
            spec.TargetName);

        // Exclude ParentTaskId from canonical dedup bytes so identical child tasks spawned from different parents deduplicate.
        TaskSpec canonicalSpec = spec.ParentTaskId.HasValue
            ? new TaskSpec(
                spec.Kind,
                spec.SpiderId,
                spec.SpiderVersion,
                spec.TargetName,
                spec.SchemaId,
                spec.InputUtf8Json,
                spec.LargeInputRef,
                spec.DeclarativeRequest,
                spec.BusinessKey,
                spec.TenantId,
                spec.SolutionId,
                spec.SourceId,
                spec.AuthorizationScope,
                spec.SessionAffinityKey,
                spec.Priority,
                spec.DueAtUtc,
                spec.DeadlineUtc,
                spec.DedupPolicy,
                spec.RetryPolicy,
                parentTaskId: null)
            : spec;

        byte[] specBytes = TaskSpecJsonCodec.Serialize(canonicalSpec);
        Span<byte> sha = stackalloc byte[32];
        SHA256.HashData(specBytes, sha);
        UInt128 fp = new(
            BitConverter.ToUInt64(sha[..8]),
            BitConverter.ToUInt64(sha[8..16]));
        return new DedupKey(scope, specBytes, fp);
    }

    private static TimeSpan ComputeRetryDelay(TaskSpec spec, int attemptCount, TimeSpan? retryAfter)
    {
        if (spec.RetryPolicy.RespectRetryAfter && retryAfter.HasValue)
        {
            return retryAfter.Value < TimeSpan.Zero ? TimeSpan.Zero : retryAfter.Value;
        }

        double rawMs = spec.RetryPolicy.InitialDelay.TotalMilliseconds *
            Math.Pow(Math.Max(1.0, spec.RetryPolicy.BackoffMultiplier), Math.Max(0, attemptCount - 1));
        double cappedMs = Math.Min(rawMs, spec.RetryPolicy.MaxDelay.TotalMilliseconds);
        return cappedMs <= 0 ? TimeSpan.Zero : TimeSpan.FromMilliseconds(cappedMs);
    }

    private sealed class LocalIdBucket(string ns) : IDisposable
    {
        private readonly string _ns = ns;
        private readonly Lock _lock = new();
        private readonly SemaphoreSlim _refill = new(1, 1);
        private long _next;
        private long _endExclusive;

        public bool TryTakeFast(out long id)
        {
            using (_lock.EnterScope())
            {
                if (_next < _endExclusive)
                {
                    id = _next++;
                    return true;
                }
            }

            id = 0;
            return false;
        }

        public async ValueTask<long> RefillAndTakeAsync(PostgresFrontierStore store, int blockSize, CancellationToken ct)
        {
            await _refill.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (TryTakeFast(out long existing))
                {
                    return existing;
                }

                IdRange range = await store.AllocateBlockAsync(_ns, blockSize, ct).ConfigureAwait(false);
                using (_lock.EnterScope())
                {
                    long id = range.StartInclusive;
                    _next = checked(range.StartInclusive + 1);
                    _endExclusive = range.EndExclusive;
                    return id;
                }
            }
            finally
            {
                _refill.Release();
            }
        }

        public void Dispose() => _refill.Dispose();
    }

    private sealed record PendingKeyInsert(
        string ScopeKey,
        long FpHi,
        long FpLo,
        int Ordinal,
        byte[] CanonicalKey,
        long TaskId);

    private sealed record PendingTaskInsert(
        long TaskId,
        int PartitionId,
        long RunId,
        long? ParentTaskId,
        int TaskKind,
        int State,
        int PriorityBucket,
        DateTimeOffset AvailableAtUtc,
        DateTimeOffset? DeadlineAtUtc,
        int MaxAttempts,
        string? BusinessKey,
        string SourceId,
        string AuthorizationScope,
        string? SessionAffinityKey,
        string TargetName,
        string SchemaId,
        byte[] SpecJson,
        long? BlockId = null,
        long? BlockOrdinal = null);

    private static async ValueTask<DateTimeOffset> ReadClockTimestampAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        CancellationToken ct)
    {
        await using NpgsqlCommand clockCmd = new("SELECT clock_timestamp();", conn, tx);
        await using NpgsqlDataReader clockReader = await clockCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await clockReader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException("Failed to read PostgreSQL clock_timestamp().");
        }

        return clockReader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime();
    }

    private sealed record TaskRow(
        RunId RunId,
        TaskState State,
        AttemptEpoch LeaseEpoch,
        int AttemptCount,
        int MaxAttempts,
        TaskSpec Spec,
        DateTimeOffset? LeaseUntil,
        int PartitionId,
        string? LeaseOwner,
        long LeaseOwnerIncarnation,
        bool IsOwnerIncarnationValid,
        long LeasePartitionEpoch);

    private sealed class TaskStateCounts
    {
        public long Blocked { get; set; }
        public long Ready { get; set; }
        public long Leased { get; set; }
        public long Running { get; set; }
        public long Succeeded { get; set; }
        public long RetryWait { get; set; }
        public long Dead { get; set; }
        public long Cancelled { get; set; }
        public DateTimeOffset? MinReadyAvailableAt { get; set; }
        public long Total => Blocked + Ready + Leased + Running + Succeeded + RetryWait + Dead + Cancelled;
    }
}
