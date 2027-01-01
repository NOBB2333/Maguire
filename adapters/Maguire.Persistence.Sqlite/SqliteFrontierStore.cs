using System.Data;
using System.Globalization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Embedded single-writer WAL implementation of <see cref="IFrontierStore"/>, <see cref="IRunStore"/>,
/// and <see cref="IIdBlockStore"/> backed by <c>Microsoft.Data.Sqlite</c> (<c>TECHNICAL-SPEC.md</c> §11.3).
/// Serializes writes inside the process via <see cref="SemaphoreSlim"/> while permitting concurrent WAL readers.
/// </summary>
public sealed partial class SqliteFrontierStore : IFrontierStore, IRunStore, IIdBlockStore, IL3BlockStore, IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SqliteFrontierStoreOptions _options;
    private readonly SqliteDatasetStore _datasetStore;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteFrontierStore"/>.
    /// </summary>
    /// <param name="connectionString">SQLite connection string (e.g. <c>Data Source=...;Mode=ReadWriteCreate;Cache=Shared</c>).</param>
    /// <param name="options">Optional store configuration.</param>
    /// <param name="datasetStore">Optional shared <see cref="SqliteDatasetStore"/> instance whose schema/column cache is kept synchronized.</param>
    public SqliteFrontierStore(string connectionString, SqliteFrontierStoreOptions? options = null, SqliteDatasetStore? datasetStore = null)
    {
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
        _options = options ?? new SqliteFrontierStoreOptions();
        _datasetStore = datasetStore ?? new SqliteDatasetStore(_connectionString);
        if (_options.PartitionCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "PartitionCount must be positive.");
        }
    }

    /// <summary>
    /// Opens a connection, configures WAL + FULL synchronous pragmas, and applies schema migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask<IdRange> AllocateBlockAsync(string idNamespace, int blockSize, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idNamespace);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(blockSize);
        string ns = idNamespace.Trim();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            IdRange range = await AllocateBlockInTxAsync(conn, tx, ns, blockSize, ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return range;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> CreateRunAsync(CreateRunRequest request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.InitialState is not (RunState.Created or RunState.Running))
        {
            throw new ArgumentOutOfRangeException(nameof(request), "InitialState must be Created or Running.");
        }

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            if (!string.IsNullOrWhiteSpace(request.IdempotencyKey))
            {
                RunRecord? existing = await ReadRunByIdempotencyKeyAsync(conn, tx, request.IdempotencyKey.Trim(), ct).ConfigureAwait(false);
                if (existing is not null)
                {
                    await tx.CommitAsync(ct).ConfigureAwait(false);
                    return existing;
                }
            }

            RunId runId = request.RunId ?? new RunId((await AllocateBlockInTxAsync(conn, tx, "run", 1, ct).ConfigureAwait(false)).StartInclusive);
            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            string nowIso = FormatIso(now);
            string? idem = string.IsNullOrWhiteSpace(request.IdempotencyKey) ? null : request.IdempotencyKey.Trim();
            string? sourceKind = string.IsNullOrWhiteSpace(request.SourceKind) ? null : request.SourceKind.Trim();
            string? planId = string.IsNullOrWhiteSpace(request.PlanId) ? null : request.PlanId.Trim();
            string? routingPolicyJson = string.IsNullOrWhiteSpace(request.RoutingPolicyJson)
                ? null
                : RunRoutingPolicy.Normalize(RunRoutingPolicy.TryParse(request.RoutingPolicyJson)).SerializeOrNull();
            DateTimeOffset? startedAt = request.InitialState == RunState.Running ? now : null;

            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    INSERT INTO runtime_run (
                        run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                        state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                        discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                        started_at, terminal_at, source_kind, plan_id, routing_policy_json)
                    VALUES (
                        @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                        @state, NULL, @generation, @command_revision, @is_input_sealed, @idempotency_key,
                        0, 0, @now, @now,
                        @started_at, NULL, @source_kind, @plan_id, @routing_policy_json);
                    """;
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
                cmd.Parameters.AddWithValue("@is_input_sealed", request.IsInputSealed ? 1 : 0);
                cmd.Parameters.AddWithValue("@idempotency_key", (object?)idem ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@now", nowIso);
                cmd.Parameters.AddWithValue("@started_at", startedAt.HasValue ? nowIso : DBNull.Value);
                cmd.Parameters.AddWithValue("@source_kind", (object?)sourceKind ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@plan_id", (object?)planId ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@routing_policy_json", (object?)routingPolicyJson ?? DBNull.Value);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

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
                nowIso,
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
                now,
                now,
                startedAt,
                TerminalAtUtc: null,
                sourceKind,
                planId,
                routingPolicyJson);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> StartRunAsync(RunId runId, string? idempotencyKey = null, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            (DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
                await UpdateRunLifecycleAsync(conn, tx, runId, next, now, ct).ConfigureAwait(false);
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
                FormatIso(now),
                ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return current with
            {
                State = next.State,
                PauseMode = next.ActivePauseMode,
                Generation = next.Generation,
                CommandRevision = next.CommandRevision,
                UpdatedAtUtc = now,
                StartedAtUtc = startedAt,
                TerminalAtUtc = terminalAt,
            };
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PauseBarrierResult> RequestPauseAsync(
        RunId runId,
        PauseMode mode,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            await UpdateRunLifecycleAsync(conn, tx, runId, next, now, ct).ConfigureAwait(false);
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
                FormatIso(now),
                ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return new PauseBarrierResult(
                runId,
                next.State,
                mode,
                next.CommandRevision,
                IsBarrierCompleted: false,
                activeLeases);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PauseBarrierResult> CompletePauseIfDrainedAsync(RunId runId, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            string nowIso = FormatIso(now);

            if (mode == PauseMode.HardPause)
            {
                await using SqliteCommand releaseCmd = conn.CreateCommand();
                releaseCmd.Transaction = tx;
                releaseCmd.CommandText = """
                    UPDATE runtime_task
                    SET state = @ready,
                        lease_owner = NULL,
                        lease_owner_incarnation = NULL,
                        lease_epoch = lease_epoch + 1,
                        lease_until_unix_ms = NULL,
                        updated_at_utc = @now
                    WHERE run_id = @run_id AND state IN (@leased, @running);
                    """;
                releaseCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                releaseCmd.Parameters.AddWithValue("@now", nowIso);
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

            await UpdateRunLifecycleAsync(conn, tx, runId, next, now, ct).ConfigureAwait(false);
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
                nowIso,
                ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return new PauseBarrierResult(runId, RunState.Paused, mode, next.CommandRevision, true, 0);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> ResumeRunAsync(
        RunId runId,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            (DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
                await UpdateRunLifecycleAsync(conn, tx, runId, next, now, ct).ConfigureAwait(false);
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
                FormatIso(now),
                ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return current with
            {
                State = next.State,
                PauseMode = next.ActivePauseMode,
                Generation = next.Generation,
                CommandRevision = next.CommandRevision,
                UpdatedAtUtc = now,
                StartedAtUtc = startedAt,
                TerminalAtUtc = terminalAt,
            };
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> CancelRunAsync(
        RunId runId,
        CommandRevision? expectedRevision = null,
        string? idempotencyKey = null,
        CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            string nowIso = FormatIso(now);

            // O(active) cancel: immediately fence and cancel Leased/Running tasks; queued/retry rows
            // are fenced out by runtime_run.state = Cancelled and lazily swept via SweepCancelledTasksAsync.
            await using (SqliteCommand cancelTasks = conn.CreateCommand())
            {
                cancelTasks.Transaction = tx;
                cancelTasks.CommandText = """
                    UPDATE runtime_task
                    SET state = @cancelled,
                        lease_owner = NULL,
                        lease_owner_incarnation = NULL,
                        lease_epoch = lease_epoch + 1,
                        lease_until_unix_ms = NULL,
                        updated_at_utc = @now
                    WHERE run_id = @run_id AND state IN (@leased, @running);
                    """;
                cancelTasks.Parameters.AddWithValue("@cancelled", (int)TaskState.Cancelled);
                cancelTasks.Parameters.AddWithValue("@now", nowIso);
                cancelTasks.Parameters.AddWithValue("@run_id", runId.Value);
                cancelTasks.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
                cancelTasks.Parameters.AddWithValue("@running", (int)TaskState.Running);
                await cancelTasks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            (DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
                await UpdateRunLifecycleAsync(conn, tx, runId, cancelled, now, ct).ConfigureAwait(false);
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
                nowIso,
                ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return current with
            {
                State = cancelled.State,
                PauseMode = cancelled.ActivePauseMode,
                Generation = cancelled.Generation,
                CommandRevision = cancelled.CommandRevision,
                UpdatedAtUtc = now,
                StartedAtUtc = startedAt,
                TerminalAtUtc = terminalAt,
            };
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <summary>
    /// Lazily sweeps up to <paramref name="maxBatch"/> unswept queued/blocked/retry tasks belonging to a
    /// <see cref="RunState.Cancelled"/> run into <see cref="TaskState.Cancelled"/> in bounded O(batch) chunks.
    /// </summary>
    public async ValueTask<int> SweepCancelledTasksAsync(RunId runId, int maxBatch = 1000, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatch);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            string nowIso = FormatIso(_options.TimeProvider.GetUtcNow());

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                UPDATE runtime_task
                SET state = @task_cancelled,
                    lease_owner = NULL,
                    lease_owner_incarnation = NULL,
                    lease_until_unix_ms = NULL,
                    updated_at_utc = @now
                WHERE task_id IN (
                    SELECT t.task_id
                    FROM runtime_task t
                    INNER JOIN runtime_run r ON r.run_id = t.run_id
                    WHERE t.run_id = @run_id
                      AND r.state = @run_cancelled
                      AND t.state IN (@blocked, @ready, @retry_wait)
                    ORDER BY t.task_id ASC
                    LIMIT @max_batch
                );
                """;
            cmd.Parameters.AddWithValue("@task_cancelled", (int)TaskState.Cancelled);
            cmd.Parameters.AddWithValue("@now", nowIso);
            cmd.Parameters.AddWithValue("@run_id", runId.Value);
            cmd.Parameters.AddWithValue("@run_cancelled", (int)RunState.Cancelled);
            cmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
            cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            cmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
            cmd.Parameters.AddWithValue("@max_batch", maxBatch);

            int swept = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return swept;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord> SealInputAsync(RunId runId, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
            if (current.IsInputSealed)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return current;
            }

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                UPDATE runtime_run
                SET is_input_sealed = 1,
                    updated_at_utc = @now
                WHERE run_id = @run_id;
                """;
            cmd.Parameters.AddWithValue("@now", FormatIso(now));
            cmd.Parameters.AddWithValue("@run_id", runId.Value);
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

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
                FormatIso(now),
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return current with { IsInputSealed = true, UpdatedAtUtc = now };
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> TryFinalizeRunAsync(RunId runId, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord current = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            // Fast indexed short-circuit: exit before aggregating completed rows when any active task exists (Q11).
            await using (SqliteCommand pendingCmd = conn.CreateCommand())
            {
                pendingCmd.Transaction = tx;
                pendingCmd.CommandText = """
                    SELECT EXISTS(
                        SELECT 1
                        FROM runtime_task
                        WHERE run_id = @run_id
                          AND state IN (0, 1, 2, 3, 5)
                    );
                    """;
                pendingCmd.Parameters.AddWithValue("@run_id", runId.Value);
                object? hasPendingObj = await pendingCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (hasPendingObj is long l && l != 0)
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            (DateTimeOffset? startedAt, DateTimeOffset? terminalAt) =
                await UpdateRunLifecycleAsync(conn, tx, runId, next, now, ct).ConfigureAwait(false);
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
                FormatIso(now),
                ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            return current with
            {
                State = next.State,
                PauseMode = null,
                Generation = next.Generation,
                CommandRevision = next.CommandRevision,
                UpdatedAtUtc = now,
                StartedAtUtc = startedAt,
                TerminalAtUtc = terminalAt,
            };
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> GetRunAsync(RunId runId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        return await ReadRunAsync(conn, tx: null, runId, ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<CommittedResultRecord>> QueryResultsAsync(
        RunId runId,
        string? businessKey = null,
        CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT result_id, run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at_utc
            FROM runtime_result
            WHERE run_id = @run_id
              AND (@bk IS NULL OR business_key = @bk)
            ORDER BY result_id ASC;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@bk", string.IsNullOrWhiteSpace(businessKey) ? DBNull.Value : businessKey.Trim());

        List<CommittedResultRecord> results = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                ParseIso(reader.GetString(7))));
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TaskAttemptRecord>> QueryAttemptsAsync(
        GlobalTaskId taskId,
        CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT task_id, lease_epoch, run_id, worker_id, worker_incarnation, outcome, error_category, error_message, claimed_at_utc, completed_at_utc,
                   queue_wait_ms, quota_wait_ms, http_ms, playwright_ms, download_ms, parse_ms, commit_ms, http_status_code, response_bytes
            FROM runtime_attempt
            WHERE task_id = @task_id
            ORDER BY lease_epoch ASC;
            """;
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        List<TaskAttemptRecord> attempts = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                ParseIso(reader.GetString(8)),
                reader.IsDBNull(9) ? null : ParseIso(reader.GetString(9)),
                reader.IsDBNull(10) ? null : reader.GetDouble(10),
                reader.IsDBNull(11) ? null : reader.GetDouble(11),
                reader.IsDBNull(12) ? null : reader.GetDouble(12),
                reader.IsDBNull(13) ? null : reader.GetDouble(13),
                reader.IsDBNull(14) ? null : reader.GetDouble(14),
                reader.IsDBNull(15) ? null : reader.GetDouble(15),
                reader.IsDBNull(16) ? null : reader.GetDouble(16),
                reader.IsDBNull(17) ? null : reader.GetInt32(17),
                reader.IsDBNull(18) ? null : reader.GetInt64(18)));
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            RunRecord run = await RequireRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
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

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            IReadOnlyList<int>? eligiblePartitions = string.IsNullOrWhiteSpace(run.RoutingPolicyJson) || _options.PartitionCount <= 1
                ? null
                : await ResolveEligiblePartitionsInTxAsync(conn, tx, run.RoutingPolicyJson, now, ct).ConfigureAwait(false);
            (List<TaskSubmissionReceipt> receipts, int newCount, int dupCount) =
                await InsertTasksWithDedupAsync(conn, tx, runId, items, blockIds: null, blockOrdinals: null, now, ct, eligiblePartitions).ConfigureAwait(false);

            await IncrementRunCountersAsync(conn, tx, runId, items.Count, dupCount, now, ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);

            _ = newCount;
            return receipts;
        }
        finally
        {
            _writeGate.Release();
        }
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

        if (request.AvailablePluginVersions is { Count: 0 })
        {
            return Array.Empty<LeasedTask>();
        }

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            // Refuse claiming if this worker is not Active or its incarnation has been superseded in cluster_worker (P0-1A, Q09).
            string? workerZone = null;
            await using (SqliteCommand workerStateCmd = conn.CreateCommand())
            {
                workerStateCmd.Transaction = tx;
                workerStateCmd.CommandText = "SELECT state, incarnation, zone FROM cluster_worker WHERE worker_id = @worker_id;";
                workerStateCmd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
                await using SqliteDataReader workerReader = await workerStateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await workerReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    WorkerState workerState = (WorkerState)workerReader.GetInt32(0);
                    long registeredIncarnation = workerReader.GetInt64(1);
                    workerZone = workerReader.IsDBNull(2) ? null : workerReader.GetString(2);
                    if (workerState != WorkerState.Active || registeredIncarnation != request.Worker.Incarnation)
                    {
                        await workerReader.CloseAsync().ConfigureAwait(false);
                        await tx.RollbackAsync(ct).ConfigureAwait(false);
                        return Array.Empty<LeasedTask>();
                    }
                }
            }

            // Filter out Running runs whose routing policy excludes this worker/zone.
            List<long> excludedRunIds = [];
            await using (SqliteCommand routingCmd = conn.CreateCommand())
            {
                routingCmd.Transaction = tx;
                routingCmd.CommandText = """
                    SELECT run_id, routing_policy_json
                    FROM runtime_run
                    WHERE state = @run_running
                      AND routing_policy_json IS NOT NULL
                      AND (@filter_run_id IS NULL OR run_id = @filter_run_id);
                    """;
                routingCmd.Parameters.AddWithValue("@run_running", (int)RunState.Running);
                routingCmd.Parameters.AddWithValue("@filter_run_id", request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value);
                await using SqliteDataReader routingReader = await routingCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await routingReader.ReadAsync(ct).ConfigureAwait(false))
                {
                    long rid = routingReader.GetInt64(0);
                    string policyJson = routingReader.GetString(1);
                    if (!RunRoutingPolicy.IsWorkerEligible(policyJson, request.Worker.WorkerId.Value, workerZone))
                    {
                        excludedRunIds.Add(rid);
                    }
                }
            }

            string? excludedRunClause = excludedRunIds.Count > 0
                ? $"AND t.run_id NOT IN ({string.Join(',', excludedRunIds.Select(static id => id.ToString(CultureInfo.InvariantCulture)))})"
                : null;

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            long nowMs = now.ToUnixTimeMilliseconds();
            DateTimeOffset leaseUntil = now + leaseDuration;
            long leaseUntilMs = leaseUntil.ToUnixTimeMilliseconds();
            string nowIso = FormatIso(now);

            // Promote any due RetryWait tasks first according to TaskStateMachine (RetryWait -> Ready).
            await PromoteDueRetryWaitAsync(conn, tx, nowMs, nowIso, ct).ConfigureAwait(false);

            string? kindFilterClause = null;
            if (request.AllowedKinds is { Count: > 0 })
            {
                kindFilterClause = $"AND t.task_kind IN ({string.Join(',', request.AllowedKinds.Select(static k => ((int)k).ToString(CultureInfo.InvariantCulture)))})";
            }

            string? pluginFilterClause = null;
            if (request.AvailablePluginVersions is { Count: > 0 } availVersions)
            {
                List<string> orParts = new(availVersions.Count);
                for (int i = 0; i < availVersions.Count; i++)
                {
                    string idx = i.ToString(CultureInfo.InvariantCulture);
                    orParts.Add($"(r.package_id = @av_pkg_{idx} AND r.spider_version = @av_ver_{idx} AND r.content_hash = @av_hash_{idx})");
                }

                pluginFilterClause = $"AND ({string.Join(" OR ", orParts)})";
            }

            List<(long TaskId, long RunId, long RunGeneration, long NextEpoch, byte[] SpecJson, string TenantId, long AvailableAtUnixMs)> picked = [];
            await using (SqliteCommand pickCmd = conn.CreateCommand())
            {
                pickCmd.Transaction = tx;
                pickCmd.CommandText = $"""
                    WITH ranked AS (
                        SELECT t.task_id, t.run_id, r.generation, t.lease_epoch + 1 AS next_epoch, t.spec_json,
                               t.available_at_unix_ms, t.priority_bucket,
                               r.tenant_id,
                               COALESCE(tf.last_claim_seq, 0) AS last_claim_seq,
                               ROW_NUMBER() OVER (
                                   PARTITION BY r.tenant_id
                                   ORDER BY t.priority_bucket DESC, t.available_at_unix_ms ASC, t.task_id ASC
                               ) AS tenant_rank
                        FROM runtime_task t
                        INNER JOIN runtime_run r ON r.run_id = t.run_id
                        LEFT JOIN runtime_tenant_fairness tf ON tf.tenant_id = r.tenant_id
                        LEFT JOIN runtime_plugin_version pv
                          ON pv.package_id = r.package_id
                         AND pv.version = r.spider_version
                         AND pv.content_hash = r.content_hash
                        WHERE t.partition_id = @partition_id
                          AND t.state = @ready_state
                          AND t.available_at_unix_ms <= @now_ms
                          AND r.state = @run_running
                          AND (@filter_run_id IS NULL OR t.run_id = @filter_run_id)
                          AND (pv.lifecycle_state IS NULL OR pv.lifecycle_state IN (@plugin_active, @plugin_draining))
                          {excludedRunClause}
                          {kindFilterClause}
                          {pluginFilterClause}
                    )
                    SELECT task_id, run_id, generation, next_epoch, spec_json, tenant_id, available_at_unix_ms
                    FROM ranked
                    ORDER BY tenant_rank ASC, last_claim_seq ASC, tenant_id ASC, priority_bucket DESC, available_at_unix_ms ASC, task_id ASC
                    LIMIT @max_batch;
                    """;
                pickCmd.Parameters.AddWithValue("@partition_id", request.Partition.Value);
                pickCmd.Parameters.AddWithValue("@ready_state", (int)TaskState.Ready);
                pickCmd.Parameters.AddWithValue("@now_ms", nowMs);
                pickCmd.Parameters.AddWithValue("@run_running", (int)RunState.Running);
                pickCmd.Parameters.AddWithValue("@filter_run_id", request.RunId.HasValue ? request.RunId.Value.Value : DBNull.Value);
                pickCmd.Parameters.AddWithValue("@plugin_active", (int)PluginLifecycleState.Active);
                pickCmd.Parameters.AddWithValue("@plugin_draining", (int)PluginLifecycleState.Draining);
                pickCmd.Parameters.AddWithValue("@max_batch", request.MaxBatch);

                if (request.AvailablePluginVersions is { Count: > 0 } availVersionsForParams)
                {
                    for (int i = 0; i < availVersionsForParams.Count; i++)
                    {
                        string idx = i.ToString(CultureInfo.InvariantCulture);
                        SpiderVersionId v = availVersionsForParams[i];
                        pickCmd.Parameters.AddWithValue($"@av_pkg_{idx}", v.PackageId);
                        pickCmd.Parameters.AddWithValue($"@av_ver_{idx}", v.Version);
                        pickCmd.Parameters.AddWithValue($"@av_hash_{idx}", v.ContentHash);
                    }
                }

                await using SqliteDataReader reader = await pickCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    picked.Add((
                        reader.GetInt64(0),
                        reader.GetInt64(1),
                        reader.GetInt64(2),
                        reader.GetInt64(3),
                        reader.GetFieldValue<byte[]>(4),
                        reader.GetString(5),
                        reader.GetInt64(6)));
                }
            }

            if (picked.Count == 0)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return Array.Empty<LeasedTask>();
            }

            string[] claimedTenants = picked
                .Select(static p => p.TenantId)
                .Distinct(StringComparer.Ordinal)
                .OrderBy(static t => t, StringComparer.Ordinal)
                .ToArray();
            IdRange seqRange = await AllocateBlockInTxAsync(conn, tx, "tenant_fairness", claimedTenants.Length, ct)
                .ConfigureAwait(false);
            for (int ti = 0; ti < claimedTenants.Length; ti++)
            {
                await using SqliteCommand fairCmd = conn.CreateCommand();
                fairCmd.Transaction = tx;
                fairCmd.CommandText = """
                    INSERT INTO runtime_tenant_fairness (tenant_id, last_claim_seq)
                    VALUES (@tenant_id, @seq)
                    ON CONFLICT (tenant_id) DO UPDATE
                        SET last_claim_seq = excluded.last_claim_seq;
                    """;
                fairCmd.Parameters.AddWithValue("@tenant_id", claimedTenants[ti]);
                fairCmd.Parameters.AddWithValue("@seq", seqRange.StartInclusive + ti);
                await fairCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            List<LeasedTask> leased = new(picked.Count);
            foreach ((long taskId, long runId, long runGeneration, long nextEpoch, byte[] specJson, _, long availableAtUnixMs) in picked)
            {
                double queueWaitMs = Math.Max(0.0, nowMs - availableAtUnixMs);
                await using (SqliteCommand upd = conn.CreateCommand())
                {
                    upd.Transaction = tx;
                    upd.CommandText = """
                        UPDATE runtime_task
                        SET state = @leased_state,
                            lease_owner = @worker_id,
                            lease_owner_incarnation = @worker_incarnation,
                            lease_epoch = @next_epoch,
                            lease_until_unix_ms = @lease_until_ms,
                            attempt_count = attempt_count + 1,
                            updated_at_utc = @now
                        WHERE task_id = @task_id;
                        """;
                    upd.Parameters.AddWithValue("@leased_state", (int)TaskState.Leased);
                    upd.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
                    upd.Parameters.AddWithValue("@worker_incarnation", request.Worker.Incarnation);
                    upd.Parameters.AddWithValue("@next_epoch", nextEpoch);
                    upd.Parameters.AddWithValue("@lease_until_ms", leaseUntilMs);
                    upd.Parameters.AddWithValue("@now", nowIso);
                    upd.Parameters.AddWithValue("@task_id", taskId);
                    await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await using (SqliteCommand att = conn.CreateCommand())
                {
                    att.Transaction = tx;
                    att.CommandText = """
                        INSERT INTO runtime_attempt (
                            task_id, lease_epoch, run_id, worker_id, worker_incarnation,
                            outcome, error_category, error_message, claimed_at_utc, completed_at_utc, queue_wait_ms)
                        VALUES (
                            @task_id, @lease_epoch, @run_id, @worker_id, @worker_incarnation,
                            NULL, NULL, NULL, @now, NULL, @queue_wait_ms);
                        """;
                    att.Parameters.AddWithValue("@task_id", taskId);
                    att.Parameters.AddWithValue("@lease_epoch", nextEpoch);
                    att.Parameters.AddWithValue("@run_id", runId);
                    att.Parameters.AddWithValue("@worker_id", request.Worker.WorkerId.Value);
                    att.Parameters.AddWithValue("@worker_incarnation", request.Worker.Incarnation);
                    att.Parameters.AddWithValue("@now", nowIso);
                    att.Parameters.AddWithValue("@queue_wait_ms", queueWaitMs);
                    await att.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                leased.Add(new LeasedTask(
                    new GlobalTaskId(taskId),
                    new AttemptEpoch(nextEpoch),
                    TaskSpecJsonCodec.Deserialize(specJson),
                    leaseUntil,
                    new RunId(runId),
                    new RunGeneration(runGeneration)));
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return leased;
        }
        finally
        {
            _writeGate.Release();
        }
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            long nowMs = now.ToUnixTimeMilliseconds();
            long newUntilMs = (now + leaseExtension).ToUnixTimeMilliseconds();
            string nowIso = FormatIso(now);

            List<LeaseRenewResult> results = new(items.Count);
            foreach (LeaseRenewItem item in items)
            {
                await using SqliteCommand cmd = conn.CreateCommand();
                cmd.Transaction = tx;
                cmd.CommandText = """
                    UPDATE runtime_task
                    SET lease_until_unix_ms = @new_until_ms,
                        updated_at_utc = @now
                    WHERE task_id = @task_id
                      AND state IN (@leased, @running)
                      AND lease_epoch = @epoch
                      AND lease_owner = @worker_id
                      AND lease_owner_incarnation = @worker_incarnation
                      AND lease_until_unix_ms IS NOT NULL
                      AND lease_until_unix_ms > @now_ms
                      AND NOT EXISTS (
                          SELECT 1
                          FROM cluster_worker w
                          WHERE w.worker_id = @worker_id
                            AND w.incarnation > @worker_incarnation
                      );
                    """;
                cmd.Parameters.AddWithValue("@new_until_ms", newUntilMs);
                cmd.Parameters.AddWithValue("@now", nowIso);
                cmd.Parameters.AddWithValue("@now_ms", nowMs);
                cmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                cmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
                cmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
                cmd.Parameters.AddWithValue("@epoch", item.AttemptEpoch.Value);
                cmd.Parameters.AddWithValue("@worker_id", worker.WorkerId.Value);
                cmd.Parameters.AddWithValue("@worker_incarnation", worker.Incarnation);

                int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                results.Add(rows == 1
                    ? new LeaseRenewResult(item.TaskId, item.AttemptEpoch, true)
                    : new LeaseRenewResult(item.TaskId, item.AttemptEpoch, false, "Lease expired, released, or fenced by newer AttemptEpoch."));
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return results;
        }
        finally
        {
            _writeGate.Release();
        }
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            string nowIso = FormatIso(now);
            List<CommitItemResult> results = new(items.Count);
            List<Action> postCommit = [];

            foreach (CommitBatchItem item in items)
            {
                CommitItemResult result = await CommitSingleItemInTxAsync(conn, tx, item, now, nowIso, ct, postCommit).ConfigureAwait(false);
                results.Add(result);
            }

            if (_options.BeforeCommitHook is not null)
            {
                await _options.BeforeCommitHook("CommitBatch").ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            foreach (Action action in postCommit)
            {
                action();
            }

            return results;
        }
        finally
        {
            _writeGate.Release();
        }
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            DateTimeOffset now = _options.TimeProvider.GetUtcNow();
            long nowMs = now.ToUnixTimeMilliseconds();
            TaskRow? task = await ReadTaskRowAsync(conn, tx, taskId, ct).ConfigureAwait(false);
            if (task is null ||
                !TaskStateMachine.CanCommit(task.State, task.LeaseEpoch, epoch) ||
                !task.LeaseUntilUnixMs.HasValue ||
                task.LeaseUntilUnixMs.Value <= nowMs ||
                !task.IsOwnerIncarnationValid)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            string nowIso = FormatIso(now);

            TaskState nextState;
            long availableAtMs = now.ToUnixTimeMilliseconds();
            switch (outcome.Kind)
            {
                case AttemptOutcomeKind.LeaseLost when task.AttemptCount < task.MaxAttempts:
                    nextState = TaskState.Ready;
                    break;
                case AttemptOutcomeKind.RetryableFailure when task.AttemptCount < task.MaxAttempts:
                    nextState = TaskState.RetryWait;
                    availableAtMs = (now + ComputeRetryDelay(task.Spec, task.AttemptCount, outcome.RetryAfter)).ToUnixTimeMilliseconds();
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

            await UpdateTaskTerminalOrRetryAsync(
                conn,
                tx,
                taskId,
                nextState,
                availableAtMs,
                outcome.ErrorCategory,
                outcome.ErrorMessage,
                nowIso,
                ct).ConfigureAwait(false);

            await UpdateAttemptOutcomeAsync(conn, tx, taskId, epoch, outcome, nowIso, ct).ConfigureAwait(false);
            if (outcome.Kind is AttemptOutcomeKind.RetryableFailure or AttemptOutcomeKind.PermanentFailure)
            {
                await InsertTaskFailureEventInTxAsync(
                    conn,
                    tx,
                    task.TenantId,
                    task.RunId.Value,
                    task.SpiderId,
                    task.SpiderVersion,
                    taskId.Value,
                    epoch.Value,
                    "AttemptFailed",
                    task.LeaseOwner,
                    task.LeaseOwnerIncarnation,
                    task.Spec.BusinessKey,
                    outcome.ErrorCategory,
                    outcome.ErrorMessage,
                    nowIso,
                    ct).ConfigureAwait(false);
            }

            if (nextState == TaskState.Dead)
            {
                await InsertTaskFailureEventInTxAsync(
                    conn,
                    tx,
                    task.TenantId,
                    task.RunId.Value,
                    task.SpiderId,
                    task.SpiderVersion,
                    taskId.Value,
                    epoch.Value,
                    "EnteredDead",
                    task.LeaseOwner,
                    task.LeaseOwnerIncarnation,
                    task.Spec.BusinessKey,
                    outcome.ErrorCategory,
                    outcome.ErrorMessage,
                    nowIso,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return true;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<int> RecoverExpiredLeasesAsync(DateTimeOffset utcNow, int maxBatch, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatch);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            DateTimeOffset authoritativeNow = _options.TimeProvider.GetUtcNow();
            DateTimeOffset requestedCutoff = utcNow.ToUniversalTime();
            DateTimeOffset effectiveCutoff = requestedCutoff <= authoritativeNow ? requestedCutoff : authoritativeNow;
            long cutoffMs = effectiveCutoff.ToUnixTimeMilliseconds();
            string nowIso = FormatIso(authoritativeNow);

            await PromoteDueRetryWaitAsync(conn, tx, cutoffMs, nowIso, ct).ConfigureAwait(false);

            List<(long TaskId, long Epoch, bool Exhausted, string TenantId, long RunId, string SpiderId, string SpiderVersion, string? WorkerId, long? WorkerIncarnation, string? BusinessKey)> expired = [];
            await using (SqliteCommand selectCmd = conn.CreateCommand())
            {
                selectCmd.Transaction = tx;
                selectCmd.CommandText = """
                    SELECT t.task_id, t.lease_epoch, (t.attempt_count >= t.max_attempts) AS exhausted,
                           r.tenant_id, t.run_id, r.spider_id, r.spider_version,
                           t.lease_owner, t.lease_owner_incarnation, t.business_key
                    FROM runtime_task t
                    INNER JOIN runtime_run r ON r.run_id = t.run_id
                    WHERE t.state IN (@leased, @running)
                      AND t.lease_until_unix_ms IS NOT NULL
                      AND t.lease_until_unix_ms <= @cutoff_ms
                    ORDER BY t.lease_until_unix_ms ASC
                    LIMIT @max_batch;
                    """;
                selectCmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
                selectCmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
                selectCmd.Parameters.AddWithValue("@cutoff_ms", cutoffMs);
                selectCmd.Parameters.AddWithValue("@max_batch", maxBatch);

                await using SqliteDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    expired.Add((
                        reader.GetInt64(0),
                        reader.GetInt64(1),
                        reader.GetInt64(2) != 0,
                        reader.GetString(3),
                        reader.GetInt64(4),
                        reader.GetString(5),
                        reader.GetString(6),
                        reader.IsDBNull(7) ? null : reader.GetString(7),
                        reader.IsDBNull(8) ? null : reader.GetInt64(8),
                        reader.IsDBNull(9) ? null : reader.GetString(9)));
                }
            }

            foreach (var r in expired)
            {
                await using SqliteCommand upd = conn.CreateCommand();
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE runtime_task
                    SET state = @next_state,
                        lease_owner = NULL,
                        lease_owner_incarnation = NULL,
                        lease_until_unix_ms = NULL,
                        last_error_category = 'LeaseExpired',
                        last_error_message = @err_msg,
                        updated_at_utc = @now
                    WHERE task_id = @task_id;
                    """;
                upd.Parameters.AddWithValue("@next_state", (int)(r.Exhausted ? TaskState.Dead : TaskState.Ready));
                upd.Parameters.AddWithValue("@err_msg", r.Exhausted ? "MaxAttempts exhausted on lease expiry." : DBNull.Value);
                upd.Parameters.AddWithValue("@now", nowIso);
                upd.Parameters.AddWithValue("@task_id", r.TaskId);
                await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                await using SqliteCommand att = conn.CreateCommand();
                att.Transaction = tx;
                att.CommandText = """
                    UPDATE runtime_attempt
                    SET outcome = @lease_lost,
                        error_category = 'LeaseExpired',
                        error_message = @err_msg,
                        completed_at_utc = @now
                    WHERE task_id = @task_id AND lease_epoch = @epoch AND outcome IS NULL;
                    """;
                att.Parameters.AddWithValue("@lease_lost", (int)AttemptOutcomeKind.LeaseLost);
                att.Parameters.AddWithValue("@err_msg", r.Exhausted ? "MaxAttempts exhausted on lease expiry." : DBNull.Value);
                att.Parameters.AddWithValue("@now", nowIso);
                att.Parameters.AddWithValue("@task_id", r.TaskId);
                att.Parameters.AddWithValue("@epoch", r.Epoch);
                await att.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                await InsertTaskFailureEventInTxAsync(
                    conn,
                    tx,
                    r.TenantId,
                    r.RunId,
                    r.SpiderId,
                    r.SpiderVersion,
                    r.TaskId,
                    r.Epoch,
                    "AttemptFailed",
                    r.WorkerId,
                    r.WorkerIncarnation,
                    r.BusinessKey,
                    "LeaseExpired",
                    r.Exhausted ? "MaxAttempts exhausted on lease expiry." : "Lease expired.",
                    nowIso,
                    ct).ConfigureAwait(false);

                if (r.Exhausted)
                {
                    await InsertTaskFailureEventInTxAsync(
                        conn,
                        tx,
                        r.TenantId,
                        r.RunId,
                        r.SpiderId,
                        r.SpiderVersion,
                        r.TaskId,
                        r.Epoch,
                        "EnteredDead",
                        r.WorkerId,
                        r.WorkerIncarnation,
                        r.BusinessKey,
                        "LeaseExpired",
                        "MaxAttempts exhausted on lease expiry.",
                        nowIso,
                        ct).ConfigureAwait(false);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return expired.Count;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<TaskQueryRecord?> QueryTaskAsync(GlobalTaskId taskId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT t.task_id, t.run_id, t.state, t.lease_epoch, t.spec_json, t.created_at_utc, t.updated_at_utc, r.state
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE t.task_id = @task_id;
            """;
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        TaskState rawState = (TaskState)reader.GetInt32(2);
        RunState runState = (RunState)reader.GetInt32(7);
        TaskState effectiveState = runState == RunState.Cancelled &&
                                   rawState is TaskState.Blocked or TaskState.Ready or TaskState.RetryWait
            ? TaskState.Cancelled
            : rawState;

        return new TaskQueryRecord(
            new GlobalTaskId(reader.GetInt64(0)),
            new RunId(reader.GetInt64(1)),
            effectiveState,
            new AttemptEpoch(reader.GetInt64(3)),
            TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(4)),
            ParseIso(reader.GetString(5)),
            ParseIso(reader.GetString(6)));
    }

    /// <inheritdoc />
    public async ValueTask<RunProgressSnapshot?> GetRunProgressAsync(RunId runId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: true);
        RunRecord? run = await ReadRunAsync(conn, tx, runId, ct).ConfigureAwait(false);
        if (run is null)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return null;
        }

        TaskStateCounts counts = await ReadTaskStateCountsAsync(conn, tx, runId, ct).ConfigureAwait(false);
        long unexpanded = await ReadUnexpandedBlockCountAsync(conn, tx, runId, ct).ConfigureAwait(false);
        long transferPending = await ReadPendingShardTransferCountAsync(conn, tx, runId, ct).ConfigureAwait(false);
        await tx.CommitAsync(ct).ConfigureAwait(false);

        long admitted = counts.Total;
        long effectiveReady = counts.Ready;
        long effectiveRetryWait = counts.RetryWait;
        long effectiveCancelled = counts.Cancelled;
        if (run.State == RunState.Cancelled)
        {
            effectiveCancelled += counts.Blocked + counts.Ready + counts.RetryWait;
            effectiveReady = 0;
            effectiveRetryWait = 0;
        }

        TimeSpan? oldestWaiting = null;
        if (effectiveReady > 0 && counts.MinReadyAvailableMs.HasValue)
        {
            long ageMs = Math.Max(0, _options.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds() - counts.MinReadyAvailableMs.Value);
            oldestWaiting = TimeSpan.FromMilliseconds(ageMs);
        }

        return new RunProgressSnapshot(
            runId,
            run.State,
            run.DiscoveredCount,
            admitted,
            run.DuplicateCount,
            effectiveReady,
            counts.Leased,
            counts.Running,
            effectiveRetryWait,
            counts.Succeeded,
            counts.Dead,
            effectiveCancelled,
            Unexpanded: unexpanded,
            TransferPending: transferPending,
            run.IsInputSealed,
            oldestWaiting);
    }

    /// <inheritdoc />
    public ValueTask DisposeAsync()
    {
        if (!_disposed)
        {
            _disposed = true;
            _writeGate.Dispose();
            using SqliteConnection poolConn = new(_connectionString);
            SqliteConnection.ClearPool(poolConn);
        }

        return ValueTask.CompletedTask;
    }

    private async ValueTask<SqliteConnection> OpenConfiguredConnectionAsync(CancellationToken ct)
    {
        SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using SqliteCommand pragma = conn.CreateCommand();
        pragma.CommandText = "PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;";
        await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return conn;
    }

    private async ValueTask<CommitItemResult> CommitSingleItemInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        CommitBatchItem item,
        DateTimeOffset now,
        string nowIso,
        CancellationToken ct,
        List<Action>? onCommitted = null)
    {
        long commitStartTs = System.Diagnostics.Stopwatch.GetTimestamp();
        TaskRow? task = await ReadTaskRowAsync(conn, tx, item.TaskId, ct).ConfigureAwait(false);
        if (task is null)
        {
            return new CommitItemResult(item.TaskId, item.AttemptEpoch, false, "Task does not exist.");
        }

        string? trimmedIdemKey = string.IsNullOrWhiteSpace(item.IdempotencyKey) ? null : item.IdempotencyKey.Trim();
        if (trimmedIdemKey is not null)
        {
            await using SqliteCommand idemCmd = conn.CreateCommand();
            idemCmd.Transaction = tx;
            idemCmd.CommandText = """
                SELECT commit_idempotency_key
                FROM runtime_attempt
                WHERE task_id = @task_id
                  AND lease_epoch = @epoch
                  AND completed_at_utc IS NOT NULL
                  AND commit_idempotency_key IS NOT NULL;
                """;
            idemCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
            idemCmd.Parameters.AddWithValue("@epoch", item.AttemptEpoch.Value);
            object? existingIdem = await idemCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (existingIdem is string existingKey && string.Equals(existingKey, trimmedIdemKey, StringComparison.Ordinal))
            {
                return new CommitItemResult(item.TaskId, item.AttemptEpoch, true);
            }
        }

        if (!TaskStateMachine.CanCommit(task.State, task.LeaseEpoch, item.AttemptEpoch))
        {
            return new CommitItemResult(
                item.TaskId,
                item.AttemptEpoch,
                false,
                $"Task state/epoch fence failed: state={task.State}, authoritativeEpoch={task.LeaseEpoch.Value}, commitEpoch={item.AttemptEpoch.Value}.");
        }

        long nowMs = now.ToUnixTimeMilliseconds();
        if (!task.LeaseUntilUnixMs.HasValue || task.LeaseUntilUnixMs.Value <= nowMs)
        {
            return new CommitItemResult(
                item.TaskId,
                item.AttemptEpoch,
                false,
                "Task lease expired prior to commit.");
        }

        if (!task.IsOwnerIncarnationValid)
        {
            return new CommitItemResult(
                item.TaskId,
                item.AttemptEpoch,
                false,
                "Task worker incarnation fenced by newer worker incarnation.");
        }

        RunRecord run = await RequireRunAsync(conn, tx, task.RunId, ct).ConfigureAwait(false);
        if (run.Generation != item.ExpectedRunGeneration)
        {
            return new CommitItemResult(
                item.TaskId,
                item.AttemptEpoch,
                false,
                $"Stale RunGeneration: expected={item.ExpectedRunGeneration.Value}, authoritative={run.Generation.Value}.");
        }

        bool runAllowsCommit = run.State == RunState.Running
            || (run.State == RunState.Pausing && run.PauseMode == PauseMode.Drain);
        if (!runAllowsCommit)
        {
            return new CommitItemResult(
                item.TaskId,
                item.AttemptEpoch,
                false,
                $"Run state '{run.State}' (pauseMode={run.PauseMode}) rejects commits.");
        }

        AttemptOutcome outcome = item.Outcome;
        TaskState committedNextState;
        if (outcome.Kind == AttemptOutcomeKind.Succeeded)
        {
            // Verify 304 Not Modified staged assets still exist in assets_object BEFORE inserting any rows
            // so GC-deleted objects are NEVER resurrected.
            foreach (StagedAssetCommitRecord staged in outcome.Effects.StagedAssets)
            {
                if (!staged.ReusedFromNotModified)
                {
                    continue;
                }

                await using SqliteCommand existsCmd = conn.CreateCommand();
                existsCmd.Transaction = tx;
                existsCmd.CommandText = """
                    SELECT 1
                    FROM assets_object
                    WHERE tenant_id = @tenant_id AND sha256_digest = @digest;
                    """;
                existsCmd.Parameters.AddWithValue("@tenant_id", staged.TenantId.Value);
                existsCmd.Parameters.AddWithValue("@digest", staged.ContentSha256);
                object? found = await existsCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (found is null || found is DBNull)
                {
                    return new CommitItemResult(
                        item.TaskId,
                        item.AttemptEpoch,
                        false,
                        $"Staged 304 Not Modified asset object '{staged.ContentSha256}' no longer exists in catalog.");
                }
            }

            List<SqliteDatasetStore.ExtractedRow> datasetRows = [];
            DateTimeOffset collectedAtUtc = DateTimeOffset.Parse(nowIso, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal);
            long? primaryExchangeId = outcome.PhaseTimings?.PrimaryExchangeId;

            for (int i = 0; i < outcome.Effects.Results.Count; i++)
            {
                ResultEffect r = outcome.Effects.Results[i];
                string resultIdem = string.IsNullOrWhiteSpace(r.IdempotencyKey)
                    ? $"task:{item.TaskId.Value}:result:{i.ToString(CultureInfo.InvariantCulture)}"
                    : r.IdempotencyKey.Trim();

                await using SqliteCommand resCmd = conn.CreateCommand();
                resCmd.Transaction = tx;
                resCmd.CommandText = """
                    INSERT INTO runtime_result (
                        run_id, task_id, idempotency_key, business_key, schema_id, payload_json,
                        spider_id, attempt_epoch, primary_exchange_id, created_at_utc)
                    VALUES (
                        @run_id, @task_id, @idem, @bk, @schema_id, @payload,
                        @spider_id, @attempt_epoch, @primary_exchange_id, @now)
                    ON CONFLICT (run_id, idempotency_key) DO NOTHING
                    RETURNING result_id;
                    """;
                resCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                resCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                resCmd.Parameters.AddWithValue("@idem", resultIdem);
                resCmd.Parameters.AddWithValue("@bk", (object?)r.BusinessKey ?? DBNull.Value);
                resCmd.Parameters.AddWithValue("@schema_id", r.SchemaId);
                resCmd.Parameters.AddWithValue("@payload", r.PayloadUtf8Json.ToArray());
                resCmd.Parameters.AddWithValue("@spider_id", run.SpiderId.Value);
                resCmd.Parameters.AddWithValue("@attempt_epoch", item.AttemptEpoch.Value);
                resCmd.Parameters.AddWithValue("@primary_exchange_id", primaryExchangeId.HasValue ? primaryExchangeId.Value : DBNull.Value);
                resCmd.Parameters.AddWithValue("@now", nowIso);

                object? assignedIdObj = await resCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (assignedIdObj is not null and not DBNull)
                {
                    long assignedResultId = Convert.ToInt64(assignedIdObj, CultureInfo.InvariantCulture);
                    (string rawJson, var dynFields) = SqliteDatasetStore.ExtractDynamicFields(r.PayloadUtf8Json);
                    datasetRows.Add(new SqliteDatasetStore.ExtractedRow(
                        assignedResultId,
                        run.TenantId.Value,
                        run.SpiderId.Value,
                        r.SchemaId,
                        task.RunId.Value,
                        item.TaskId.Value,
                        item.AttemptEpoch.Value,
                        primaryExchangeId,
                        r.BusinessKey,
                        collectedAtUtc,
                        rawJson,
                        dynFields));
                }
            }

            if (datasetRows.Count > 0)
            {
                await _datasetStore.UpsertRowsInTransactionAsync(conn, tx, datasetRows, ct, onCommitted).ConfigureAwait(false);
            }

            foreach (StagedAssetCommitRecord staged in outcome.Effects.StagedAssets)
            {
                if (!staged.ReusedFromNotModified)
                {
                    await using SqliteCommand objCmd = conn.CreateCommand();
                    objCmd.Transaction = tx;
                    objCmd.CommandText = """
                        INSERT INTO assets_object (
                            tenant_id, sha256_digest, store_id, bucket, object_key, length_bytes, content_type, created_at_utc)
                        VALUES (
                            @tenant_id, @digest, @store_id, @bucket, @object_key, @length_bytes, @content_type, @now)
                        ON CONFLICT (tenant_id, sha256_digest) DO NOTHING;
                        """;
                    objCmd.Parameters.AddWithValue("@tenant_id", staged.TenantId.Value);
                    objCmd.Parameters.AddWithValue("@digest", staged.ContentSha256);
                    objCmd.Parameters.AddWithValue("@store_id", staged.StoreId);
                    objCmd.Parameters.AddWithValue("@bucket", staged.Bucket);
                    objCmd.Parameters.AddWithValue("@object_key", staged.StorageKey);
                    objCmd.Parameters.AddWithValue("@length_bytes", staged.SizeBytes);
                    objCmd.Parameters.AddWithValue("@content_type", (object?)staged.ContentType ?? DBNull.Value);
                    objCmd.Parameters.AddWithValue("@now", nowIso);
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

                await using (SqliteCommand refCmd = conn.CreateCommand())
                {
                    refCmd.Transaction = tx;
                    refCmd.CommandText = """
                        INSERT INTO assets_reference (
                            tenant_id, run_id, task_id, sha256_digest, source_uri, authorization_scope,
                            etag, business_key, file_name, idempotency_key, created_at_utc)
                        VALUES (
                            @tenant_id, @run_id, @task_id, @digest, @source_uri, @auth_scope,
                            @etag, @business_key, @file_name, @idem_key, @now)
                        ON CONFLICT (tenant_id, run_id, idempotency_key)
                            WHERE run_id IS NOT NULL AND idempotency_key IS NOT NULL DO NOTHING;
                        """;
                    refCmd.Parameters.AddWithValue("@tenant_id", staged.TenantId.Value);
                    refCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                    refCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                    refCmd.Parameters.AddWithValue("@digest", staged.ContentSha256);
                    refCmd.Parameters.AddWithValue("@source_uri", sourceUri);
                    refCmd.Parameters.AddWithValue("@auth_scope", authScope);
                    refCmd.Parameters.AddWithValue("@etag", (object?)staged.ETag ?? DBNull.Value);
                    refCmd.Parameters.AddWithValue("@business_key", (object?)staged.BusinessKey ?? DBNull.Value);
                    refCmd.Parameters.AddWithValue("@file_name", (object?)staged.FileName ?? DBNull.Value);
                    refCmd.Parameters.AddWithValue("@idem_key", string.IsNullOrWhiteSpace(staged.IdempotencyKey) ? DBNull.Value : staged.IdempotencyKey.Trim());
                    refCmd.Parameters.AddWithValue("@now", nowIso);
                    await refCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            if (outcome.Effects.ChildTasks.Count > 0 || outcome.Effects.RemoteAssets.Count > 0)
            {
                List<TaskSubmissionItem> childSubmissions = new(outcome.Effects.ChildTasks.Count + outcome.Effects.RemoteAssets.Count);
                foreach (ChildTaskEffect child in outcome.Effects.ChildTasks)
                {
                    TaskSpec childSpec = child.Task.ParentTaskId.HasValue
                        ? child.Task
                        : WithParentTaskId(child.Task, item.TaskId);
                    DedupKey key = child.ExplicitDedupKey ?? ComputeDedupKey(task.RunId, childSpec);
                    childSubmissions.Add(new TaskSubmissionItem(childSpec, key));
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
                    childSubmissions.Add(new TaskSubmissionItem(assetTaskSpec, key));
                }

                IReadOnlyList<int>? childEligiblePartitions = string.IsNullOrWhiteSpace(run.RoutingPolicyJson) || _options.PartitionCount <= 1
                    ? null
                    : await ResolveEligiblePartitionsInTxAsync(conn, tx, run.RoutingPolicyJson, now, ct).ConfigureAwait(false);
                (_, _, int dupCount) = await InsertTasksWithDedupAsync(conn, tx, task.RunId, childSubmissions, blockIds: null, blockOrdinals: null, now, ct, childEligiblePartitions)
                    .ConfigureAwait(false);
                await IncrementRunCountersAsync(conn, tx, task.RunId, childSubmissions.Count, dupCount, now, ct)
                    .ConfigureAwait(false);
            }

            foreach (CheckpointEffect cp in outcome.Effects.Checkpoints)
            {
                await using SqliteCommand cpCmd = conn.CreateCommand();
                cpCmd.Transaction = tx;
                cpCmd.CommandText = """
                    INSERT INTO runtime_checkpoint (run_id, task_id, cursor_name, sequence_number, state_json, updated_at_utc)
                    VALUES (@run_id, @task_id, @cursor, @seq, @state, @now)
                    ON CONFLICT (run_id, cursor_name) DO UPDATE SET
                        task_id = excluded.task_id,
                        sequence_number = excluded.sequence_number,
                        state_json = excluded.state_json,
                        updated_at_utc = excluded.updated_at_utc
                    WHERE excluded.sequence_number >= runtime_checkpoint.sequence_number;
                    """;
                cpCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                cpCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                cpCmd.Parameters.AddWithValue("@cursor", cp.CursorName);
                cpCmd.Parameters.AddWithValue("@seq", cp.SequenceNumber);
                cpCmd.Parameters.AddWithValue("@state", cp.CursorStateUtf8Json.ToArray());
                cpCmd.Parameters.AddWithValue("@now", nowIso);
                await cpCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            foreach (DomainEventEffect ev in outcome.Effects.DomainEvents)
            {
                await using SqliteCommand evCmd = conn.CreateCommand();
                evCmd.Transaction = tx;
                evCmd.CommandText = """
                    INSERT INTO events_outbox (event_id, run_id, task_id, tenant_id, event_type, payload_json, delivery_state, attempts, available_at_utc, created_at_utc)
                    VALUES (@event_id, @run_id, @task_id, @tenant_id, @event_type, @payload, 0, 0, @now, @now)
                    ON CONFLICT (event_id) DO NOTHING;
                    """;
                evCmd.Parameters.AddWithValue("@event_id", ev.EventId.Value);
                evCmd.Parameters.AddWithValue("@run_id", task.RunId.Value);
                evCmd.Parameters.AddWithValue("@task_id", item.TaskId.Value);
                evCmd.Parameters.AddWithValue("@tenant_id", task.Spec.TenantId.Value);
                evCmd.Parameters.AddWithValue("@event_type", ev.EventType);
                evCmd.Parameters.AddWithValue("@payload", ev.PayloadUtf8Json.ToArray());
                evCmd.Parameters.AddWithValue("@now", nowIso);
                await evCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await UpdateTaskTerminalOrRetryAsync(
                conn,
                tx,
                item.TaskId,
                TaskState.Succeeded,
                now.ToUnixTimeMilliseconds(),
                errorCategory: null,
                errorMessage: null,
                nowIso,
                ct).ConfigureAwait(false);
            committedNextState = TaskState.Succeeded;
        }
        else
        {
            TaskState nextState;
            long nextAvailableMs = now.ToUnixTimeMilliseconds();
            switch (outcome.Kind)
            {
                case AttemptOutcomeKind.RetryableFailure when task.AttemptCount < task.MaxAttempts:
                    nextState = TaskState.RetryWait;
                    nextAvailableMs = (now + ComputeRetryDelay(task.Spec, task.AttemptCount, outcome.RetryAfter)).ToUnixTimeMilliseconds();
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
                nextAvailableMs,
                outcome.ErrorCategory,
                outcome.ErrorMessage,
                nowIso,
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
                    task.LeaseOwnerIncarnation,
                    task.Spec.BusinessKey,
                    outcome.ErrorCategory,
                    outcome.ErrorMessage,
                    nowIso,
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
                    task.LeaseOwnerIncarnation,
                    task.Spec.BusinessKey,
                    outcome.ErrorCategory,
                    outcome.ErrorMessage,
                    nowIso,
                    ct).ConfigureAwait(false);
            }
        }

        double measuredCommitMs = Math.Max(0.0, System.Diagnostics.Stopwatch.GetElapsedTime(commitStartTs).TotalMilliseconds);
        await UpdateAttemptOutcomeAsync(conn, tx, item.TaskId, item.AttemptEpoch, outcome, nowIso, trimmedIdemKey, committedNextState, measuredCommitMs, ct).ConfigureAwait(false);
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
            nowIso,
            ct).ConfigureAwait(false);
        return new CommitItemResult(item.TaskId, item.AttemptEpoch, true);
    }

    private ValueTask<(List<TaskSubmissionReceipt> Receipts, int NewCount, int DupCount)> InsertTasksWithDedupAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        DateTimeOffset now,
        CancellationToken ct) =>
        InsertTasksWithDedupAsync(conn, tx, runId, items, blockIds: null, blockOrdinals: null, now, ct);

    private async ValueTask<(List<TaskSubmissionReceipt> Receipts, int NewCount, int DupCount)> InsertTasksWithDedupAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        IReadOnlyList<long>? blockIds,
        IReadOnlyList<long>? blockOrdinals,
        DateTimeOffset now,
        CancellationToken ct,
        IReadOnlyList<int>? eligiblePartitions = null)
    {
        List<TaskSubmissionReceipt> receipts = new(items.Count);
        int newCount = 0;
        int dupCount = 0;
        string nowIso = FormatIso(now);

        for (int idx = 0; idx < items.Count; idx++)
        {
            TaskSubmissionItem item = items[idx];
            long? blockId = blockIds is not null ? blockIds[idx] : null;
            long? blockOrdinal = blockOrdinals is not null ? blockOrdinals[idx] : null;
            if (item.Task.DedupPolicy.Enabled)
            {
                string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(item.DedupKey.Scope);
                (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(item.DedupKey.Fingerprint);

                (GlobalTaskId? existingId, int nextOrdinal) = await LookupExactKeyAsync(
                    conn,
                    tx,
                    scopeKey,
                    fpHi,
                    fpLo,
                    item.DedupKey.CanonicalKeyBytes,
                    ct).ConfigureAwait(false);

                if (existingId.HasValue)
                {
                    dupCount++;
                    receipts.Add(new TaskSubmissionReceipt(existingId.Value, item.DedupKey, AcceptedAsNew: false, ExistingTaskId: existingId.Value));
                    continue;
                }

                IdRange allocated = await AllocateBlockInTxAsync(conn, tx, "task", 1, ct).ConfigureAwait(false);
                GlobalTaskId newTaskId = new(allocated.StartInclusive);

                await using (SqliteCommand idxCmd = conn.CreateCommand())
                {
                    idxCmd.Transaction = tx;
                    idxCmd.CommandText = """
                        INSERT INTO frontier_key_index (
                            scope_hash, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at_utc)
                        VALUES (@scope, @hi, @lo, @ord, @key, @task_id, @now);
                        """;
                    idxCmd.Parameters.AddWithValue("@scope", scopeKey);
                    idxCmd.Parameters.AddWithValue("@hi", fpHi);
                    idxCmd.Parameters.AddWithValue("@lo", fpLo);
                    idxCmd.Parameters.AddWithValue("@ord", nextOrdinal);
                    idxCmd.Parameters.AddWithValue("@key", item.DedupKey.CanonicalKeyBytes.ToArray());
                    idxCmd.Parameters.AddWithValue("@task_id", newTaskId.Value);
                    idxCmd.Parameters.AddWithValue("@now", nowIso);
                    await idxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await InsertTaskRowAsync(conn, tx, runId, newTaskId, item.Task, item.DedupKey.Fingerprint, now, nowIso, blockId, blockOrdinal, ct, eligiblePartitions).ConfigureAwait(false);
                newCount++;
                receipts.Add(new TaskSubmissionReceipt(newTaskId, item.DedupKey, AcceptedAsNew: true));
            }
            else
            {
                IdRange allocated = await AllocateBlockInTxAsync(conn, tx, "task", 1, ct).ConfigureAwait(false);
                GlobalTaskId newTaskId = new(allocated.StartInclusive);
                await InsertTaskRowAsync(conn, tx, runId, newTaskId, item.Task, item.DedupKey.Fingerprint, now, nowIso, blockId, blockOrdinal, ct, eligiblePartitions).ConfigureAwait(false);
                newCount++;
                receipts.Add(new TaskSubmissionReceipt(newTaskId, item.DedupKey, AcceptedAsNew: true));
            }
        }

        return (receipts, newCount, dupCount);
    }

    private async ValueTask InsertTaskRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        GlobalTaskId taskId,
        TaskSpec spec,
        UInt128 fingerprint,
        DateTimeOffset now,
        string nowIso,
        long? blockId,
        long? blockOrdinal,
        CancellationToken ct,
        IReadOnlyList<int>? eligiblePartitions = null)
    {
        int partitionId = eligiblePartitions is { Count: > 0 }
            ? eligiblePartitions[(int)((ulong)fingerprint % (uint)eligiblePartitions.Count)]
            : _options.PartitionCount == 1
                ? 0
                : (int)((ulong)fingerprint % (uint)_options.PartitionCount);

        long availableAtMs = (spec.DueAtUtc ?? now).ToUnixTimeMilliseconds();
        long? deadlineAtMs = spec.DeadlineUtc?.ToUnixTimeMilliseconds();
        byte[] specJson = TaskSpecJsonCodec.Serialize(spec);

        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO runtime_task (
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at_unix_ms, deadline_at_unix_ms, lease_owner, lease_owner_incarnation,
                lease_epoch, lease_until_unix_ms, attempt_count, max_attempts, business_key,
                source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at_utc, updated_at_utc)
            VALUES (
                @task_id, @partition_id, @run_id, @parent_task_id, @task_kind, @state, @priority_bucket,
                @available_at_ms, @deadline_at_ms, NULL, NULL,
                0, NULL, 0, @max_attempts, @business_key,
                @source_id, @auth_scope, @session_key, @target_name, @schema_id,
                @spec_json, @block_id, @block_ordinal, NULL, NULL, @now, @now);
            """;
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        cmd.Parameters.AddWithValue("@partition_id", partitionId);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@parent_task_id", spec.ParentTaskId.HasValue ? spec.ParentTaskId.Value.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@task_kind", (int)spec.Kind);
        cmd.Parameters.AddWithValue("@state", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@priority_bucket", spec.Priority);
        cmd.Parameters.AddWithValue("@available_at_ms", availableAtMs);
        cmd.Parameters.AddWithValue("@deadline_at_ms", deadlineAtMs.HasValue ? deadlineAtMs.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@max_attempts", Math.Max(1, spec.RetryPolicy.MaxAttempts));
        cmd.Parameters.AddWithValue("@business_key", (object?)spec.BusinessKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@source_id", spec.SourceId);
        cmd.Parameters.AddWithValue("@auth_scope", spec.AuthorizationScope);
        cmd.Parameters.AddWithValue("@session_key", (object?)spec.SessionAffinityKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@target_name", spec.TargetName);
        cmd.Parameters.AddWithValue("@schema_id", spec.SchemaId);
        cmd.Parameters.AddWithValue("@spec_json", specJson);
        cmd.Parameters.AddWithValue("@block_id", blockId.HasValue ? blockId.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@block_ordinal", blockOrdinal.HasValue ? blockOrdinal.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@now", nowIso);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<(GlobalTaskId? ExistingId, int NextOrdinal)> LookupExactKeyAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string scopeKey,
        long fpHi,
        long fpLo,
        ReadOnlyMemory<byte> canonicalKeyBytes,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT collision_ordinal, canonical_key, task_id
            FROM frontier_key_index
            WHERE scope_hash = @scope
              AND fingerprint_hi = @hi
              AND fingerprint_lo = @lo
            ORDER BY collision_ordinal ASC;
            """;
        cmd.Parameters.AddWithValue("@scope", scopeKey);
        cmd.Parameters.AddWithValue("@hi", fpHi);
        cmd.Parameters.AddWithValue("@lo", fpLo);

        int maxOrdinal = -1;
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            int ordinal = reader.GetInt32(0);
            if (ordinal > maxOrdinal)
            {
                maxOrdinal = ordinal;
            }

            byte[] candidate = reader.GetFieldValue<byte[]>(1);
            if (candidate.AsSpan().SequenceEqual(canonicalKeyBytes.Span))
            {
                return (new GlobalTaskId(reader.GetInt64(2)), ordinal);
            }
        }

        return (null, maxOrdinal + 1);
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

    private static async ValueTask<IdRange> AllocateBlockInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string idNamespace,
        int blockSize,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO runtime_id_allocator (namespace, next_id)
            VALUES (@ns, 1 + @block_size)
            ON CONFLICT (namespace) DO UPDATE
                SET next_id = runtime_id_allocator.next_id + @block_size
            RETURNING next_id - @block_size, next_id;
            """;
        cmd.Parameters.AddWithValue("@ns", idNamespace);
        cmd.Parameters.AddWithValue("@block_size", blockSize);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            throw new InvalidOperationException($"Failed to allocate Hi/Lo block for namespace '{idNamespace}'.");
        }

        return new IdRange(reader.GetInt64(0), reader.GetInt64(1));
    }

    private static async ValueTask PromoteDueRetryWaitAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        long nowMs,
        string nowIso,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            UPDATE runtime_task
            SET state = @ready,
                updated_at_utc = @now
            WHERE state = @retry_wait
              AND available_at_unix_ms <= @now_ms
              AND EXISTS (
                  SELECT 1 FROM runtime_run r
                  WHERE r.run_id = runtime_task.run_id
                    AND r.state = @run_running
              );
            """;
        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@now", nowIso);
        cmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
        cmd.Parameters.AddWithValue("@now_ms", nowMs);
        cmd.Parameters.AddWithValue("@run_running", (int)RunState.Running);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdateTaskTerminalOrRetryAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        TaskState nextState,
        long availableAtMs,
        string? errorCategory,
        string? errorMessage,
        string nowIso,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            UPDATE runtime_task
            SET state = @state,
                available_at_unix_ms = @available_at_ms,
                lease_owner = NULL,
                lease_owner_incarnation = NULL,
                lease_until_unix_ms = NULL,
                last_error_category = @err_cat,
                last_error_message = @err_msg,
                updated_at_utc = @now
            WHERE task_id = @task_id;
            """;
        cmd.Parameters.AddWithValue("@state", (int)nextState);
        cmd.Parameters.AddWithValue("@available_at_ms", availableAtMs);
        cmd.Parameters.AddWithValue("@err_cat", (object?)errorCategory ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@err_msg", (object?)errorMessage ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@now", nowIso);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask UpdateAttemptOutcomeAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        AttemptOutcome outcome,
        string nowIso,
        CancellationToken ct) =>
        await UpdateAttemptOutcomeAsync(conn, tx, taskId, epoch, outcome, nowIso, commitIdempotencyKey: null, resultingState: null, fallbackCommitMs: null, ct)
            .ConfigureAwait(false);

    private static async ValueTask UpdateAttemptOutcomeAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        AttemptEpoch epoch,
        AttemptOutcome outcome,
        string nowIso,
        string? commitIdempotencyKey,
        TaskState? resultingState,
        double? fallbackCommitMs,
        CancellationToken ct)
    {
        AttemptPhaseTimings? pt = outcome.PhaseTimings;
        double? effectiveCommitMs = pt?.CommitMs ?? fallbackCommitMs;
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            UPDATE runtime_attempt
            SET outcome = @outcome,
                error_category = @err_cat,
                error_message = @err_msg,
                commit_idempotency_key = COALESCE(@idem_key, commit_idempotency_key),
                resulting_state = COALESCE(@resulting_state, resulting_state),
                completed_at_utc = @now,
                queue_wait_ms = COALESCE(@queue_wait_ms, queue_wait_ms),
                quota_wait_ms = COALESCE(@quota_wait_ms, quota_wait_ms),
                http_ms = COALESCE(@http_ms, http_ms),
                playwright_ms = COALESCE(@playwright_ms, playwright_ms),
                download_ms = COALESCE(@download_ms, download_ms),
                parse_ms = COALESCE(@parse_ms, parse_ms),
                commit_ms = COALESCE(@commit_ms, commit_ms),
                http_status_code = COALESCE(@http_status_code, http_status_code),
                response_bytes = COALESCE(@response_bytes, response_bytes)
            WHERE task_id = @task_id AND lease_epoch = @epoch;
            """;
        cmd.Parameters.AddWithValue("@outcome", (int)outcome.Kind);
        cmd.Parameters.AddWithValue("@err_cat", (object?)outcome.ErrorCategory ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@err_msg", (object?)outcome.ErrorMessage ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@idem_key", (object?)commitIdempotencyKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@resulting_state", resultingState.HasValue ? (int)resultingState.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@now", nowIso);
        cmd.Parameters.AddWithValue("@queue_wait_ms", pt?.QueueWaitMs is double qw ? qw : DBNull.Value);
        cmd.Parameters.AddWithValue("@quota_wait_ms", pt?.QuotaWaitMs is double qtw ? qtw : DBNull.Value);
        cmd.Parameters.AddWithValue("@http_ms", pt?.HttpMs is double hm ? hm : DBNull.Value);
        cmd.Parameters.AddWithValue("@playwright_ms", pt?.PlaywrightMs is double pm ? pm : DBNull.Value);
        cmd.Parameters.AddWithValue("@download_ms", pt?.DownloadMs is double dm ? dm : DBNull.Value);
        cmd.Parameters.AddWithValue("@parse_ms", pt?.ParseMs is double pam ? pam : DBNull.Value);
        cmd.Parameters.AddWithValue("@commit_ms", effectiveCommitMs is double cm ? cm : DBNull.Value);
        cmd.Parameters.AddWithValue("@http_status_code", pt?.HttpStatusCode is int sc ? sc : DBNull.Value);
        cmd.Parameters.AddWithValue("@response_bytes", pt?.ResponseBytes is long rb ? rb : DBNull.Value);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        cmd.Parameters.AddWithValue("@epoch", epoch.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask IncrementRunCountersAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        int discoveredDelta,
        int duplicateDelta,
        DateTimeOffset now,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            UPDATE runtime_run
            SET discovered_count = discovered_count + @disc,
                duplicate_count = duplicate_count + @dup,
                updated_at_utc = @now
            WHERE run_id = @run_id;
            """;
        cmd.Parameters.AddWithValue("@disc", discoveredDelta);
        cmd.Parameters.AddWithValue("@dup", duplicateDelta);
        cmd.Parameters.AddWithValue("@now", FormatIso(now));
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertRunEventInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        TenantId tenantId,
        string eventType,
        byte[] payloadUtf8Json,
        string occurredAtIso,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO runtime_run_event (run_id, tenant_id, event_type, payload_json, occurred_at_utc)
            VALUES (@run_id, @tenant_id, @event_type, @payload, @occurred_at);
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@event_type", eventType);
        cmd.Parameters.AddWithValue("@payload", payloadUtf8Json);
        cmd.Parameters.AddWithValue("@occurred_at", occurredAtIso);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask InsertTaskFailureEventInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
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
        string occurredAtIso,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO runtime_task_failure_event (
                tenant_id, run_id, spider_id, spider_version, task_id, attempt_epoch,
                event_kind, worker_id, worker_incarnation, business_key,
                error_category, error_message, occurred_at)
            VALUES (
                @tenant_id, @run_id, @spider_id, @spider_version, @task_id, @attempt_epoch,
                @event_kind, @worker_id, @worker_incarnation, @business_key,
                @error_category, @error_message, @occurred_at);
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId);
        cmd.Parameters.AddWithValue("@run_id", runId);
        cmd.Parameters.AddWithValue("@spider_id", spiderId);
        cmd.Parameters.AddWithValue("@spider_version", spiderVersion);
        cmd.Parameters.AddWithValue("@task_id", taskId);
        cmd.Parameters.AddWithValue("@attempt_epoch", attemptEpoch);
        cmd.Parameters.AddWithValue("@event_kind", eventKind);
        cmd.Parameters.AddWithValue("@worker_id", (object?)workerId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@worker_incarnation", workerIncarnation.HasValue ? workerIncarnation.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@business_key", (object?)businessKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@error_category", (object?)errorCategory ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@error_message", (object?)errorMessage ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@occurred_at", occurredAtIso);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<(DateTimeOffset? StartedAt, DateTimeOffset? TerminalAt)> UpdateRunLifecycleAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        RunLifecycleSnapshot snapshot,
        DateTimeOffset now,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            UPDATE runtime_run
            SET state = @state,
                pause_mode = @pause_mode,
                generation = @generation,
                command_revision = @revision,
                started_at = CASE WHEN @state = 1 THEN COALESCE(started_at, @now) ELSE started_at END,
                terminal_at = CASE WHEN @state IN (5, 6, 7, 8) THEN COALESCE(terminal_at, @now) ELSE terminal_at END,
                updated_at_utc = @now
            WHERE run_id = @run_id
            RETURNING started_at, terminal_at;
            """;
        cmd.Parameters.AddWithValue("@state", (int)snapshot.State);
        cmd.Parameters.AddWithValue("@pause_mode", snapshot.ActivePauseMode.HasValue ? (int)snapshot.ActivePauseMode.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@generation", snapshot.Generation.Value);
        cmd.Parameters.AddWithValue("@revision", snapshot.CommandRevision.Value);
        cmd.Parameters.AddWithValue("@now", FormatIso(now));
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        await reader.ReadAsync(ct).ConfigureAwait(false);
        return (
            reader.IsDBNull(0) ? null : ParseIso(reader.GetString(0)),
            reader.IsDBNull(1) ? null : ParseIso(reader.GetString(1)));
    }

    private static async ValueTask<bool> HasRunSealedEventAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT EXISTS(
                SELECT 1
                FROM runtime_run_event
                WHERE run_id = @run_id
                  AND event_type = 'run.sealed'
            );
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture) != 0;
    }

    private static async ValueTask EnsurePinnedPluginAllowsExternalSubmitAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        SpiderVersionId versionId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT lifecycle_state
            FROM runtime_plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash;
            """;
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        if (scalar is long stateLong && (PluginLifecycleState)(int)stateLong != PluginLifecycleState.Active)
        {
            throw new InvalidStateTransitionException(
                $"Plugin version '{versionId}' is in state '{(PluginLifecycleState)(int)stateLong}'; external seed append is forbidden.");
        }
    }

    private static async ValueTask<RunRecord> RequireRunAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        CancellationToken ct) =>
        await ReadRunAsync(conn, tx, runId, ct).ConfigureAwait(false)
        ?? throw new InvalidOperationException($"Run {runId} does not exist.");

    private static async ValueTask<RunRecord?> ReadRunAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                   started_at, terminal_at, source_kind, plan_id, routing_policy_json
            FROM runtime_run
            WHERE run_id = @run_id;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapRunRecord(reader) : null;
    }

    private static async ValueTask<RunRecord?> ReadRunByIdempotencyKeyAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                   started_at, terminal_at, source_kind, plan_id, routing_policy_json
            FROM runtime_run
            WHERE idempotency_key = @idem;
            """;
        cmd.Parameters.AddWithValue("@idem", idempotencyKey);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapRunRecord(reader) : null;
    }

    private static RunRecord MapRunRecord(SqliteDataReader reader) =>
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
            reader.GetInt64(11) != 0,
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.GetInt64(13),
            reader.GetInt64(14),
            ParseIso(reader.GetString(15)),
            ParseIso(reader.GetString(16)),
            reader.IsDBNull(17) ? null : ParseIso(reader.GetString(17)),
            reader.IsDBNull(18) ? null : ParseIso(reader.GetString(18)),
            reader.IsDBNull(19) ? null : reader.GetString(19),
            reader.IsDBNull(20) ? null : reader.GetString(20),
            reader.IsDBNull(21) ? null : reader.GetString(21));

    private static async ValueTask<IReadOnlyList<int>> ResolveEligiblePartitionsInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string routingPolicyJson,
        DateTimeOffset nowUtc,
        CancellationToken ct)
    {
        RunRoutingPolicy? policy = RunRoutingPolicy.TryParse(routingPolicyJson);
        if (policy is null || policy.IsAutoBalanced)
        {
            return [];
        }

        HashSet<string> eligibleWorkerIds = new(StringComparer.Ordinal);
        await using (SqliteCommand wCmd = conn.CreateCommand())
        {
            wCmd.Transaction = tx;
            wCmd.CommandText = "SELECT worker_id, zone FROM cluster_worker WHERE state = @active ORDER BY worker_id ASC;";
            wCmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);
            await using SqliteDataReader reader = await wCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string workerId = reader.GetString(0);
                string? zone = reader.IsDBNull(1) ? null : reader.GetString(1);
                if (policy.IsWorkerEligible(workerId, zone))
                {
                    eligibleWorkerIds.Add(workerId);
                }
            }
        }

        if (eligibleWorkerIds.Count == 0)
        {
            return [];
        }

        List<int> partitions = [];
        await using (SqliteCommand pCmd = conn.CreateCommand())
        {
            pCmd.Transaction = tx;
            pCmd.CommandText = "SELECT partition_id, owner_id, lease_until_utc, status FROM cluster_partition ORDER BY partition_id ASC;";
            await using SqliteDataReader reader = await pCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string? ownerId = reader.IsDBNull(1) ? null : reader.GetString(1);
                string? leaseIso = reader.IsDBNull(2) ? null : reader.GetString(2);
                string status = reader.GetString(3);
                if (ownerId is not null &&
                    eligibleWorkerIds.Contains(ownerId) &&
                    string.Equals(status, "active", StringComparison.Ordinal) &&
                    !string.IsNullOrWhiteSpace(leaseIso) &&
                    ParseIso(leaseIso) > nowUtc)
                {
                    partitions.Add(reader.GetInt32(0));
                }
            }
        }

        return partitions;
    }

    private static async ValueTask<long> CountActiveLeasesAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT COUNT(*)
            FROM runtime_task
            WHERE run_id = @run_id AND state IN (@leased, @running);
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
        cmd.Parameters.AddWithValue("@running", (int)TaskState.Running);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask<long> ReadPendingShardTransferCountAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT COUNT(*)
            FROM frontier_shard_transfer
            WHERE run_id = @run_id AND status = 0;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask<TaskStateCounts> ReadTaskStateCountsAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT state, COUNT(*), MIN(available_at_unix_ms)
            FROM runtime_task
            WHERE run_id = @run_id
            GROUP BY state;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        TaskStateCounts counts = new();
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                    counts.MinReadyAvailableMs = reader.IsDBNull(2) ? null : reader.GetInt64(2);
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

    private static async ValueTask<TaskRow?> ReadTaskRowAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        GlobalTaskId taskId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT t.run_id, t.state, t.lease_epoch, t.attempt_count, t.max_attempts, t.spec_json, t.lease_until_unix_ms,
                   NOT EXISTS (
                       SELECT 1
                       FROM cluster_worker w
                       WHERE w.worker_id = t.lease_owner
                         AND w.incarnation > COALESCE(t.lease_owner_incarnation, 0)
                   ) AS is_incarnation_valid,
                   t.lease_owner, t.lease_owner_incarnation,
                   r.tenant_id, r.spider_id, r.spider_version
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE t.task_id = @task_id;
            """;
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new TaskRow(
            new RunId(reader.GetInt64(0)),
            (TaskState)reader.GetInt32(1),
            new AttemptEpoch(reader.GetInt64(2)),
            reader.GetInt32(3),
            reader.GetInt32(4),
            TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(5)),
            reader.IsDBNull(6) ? null : reader.GetInt64(6),
            reader.GetInt64(7) != 0,
            reader.IsDBNull(8) ? null : reader.GetString(8),
            reader.IsDBNull(9) ? null : reader.GetInt64(9),
            reader.GetString(10),
            reader.GetString(11),
            reader.GetString(12));
    }

    private static DedupKey ComputeDedupKey(RunId runId, TaskSpec spec) =>
        DedupKeyFingerprint.CreateForTask(runId, spec);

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

    private static string FormatIso(DateTimeOffset dto) => dto.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string raw) => DateTimeOffset.Parse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

    private sealed record TaskRow(
        RunId RunId,
        TaskState State,
        AttemptEpoch LeaseEpoch,
        int AttemptCount,
        int MaxAttempts,
        TaskSpec Spec,
        long? LeaseUntilUnixMs,
        bool IsOwnerIncarnationValid,
        string? LeaseOwner,
        long? LeaseOwnerIncarnation,
        string TenantId,
        string SpiderId,
        string SpiderVersion);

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
        public long? MinReadyAvailableMs { get; set; }
        public long Total => Blocked + Ready + Leased + Running + Succeeded + RetryWait + Dead + Cancelled;
    }
}
