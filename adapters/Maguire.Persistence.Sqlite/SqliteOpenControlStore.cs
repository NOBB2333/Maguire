using System.Data;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Embedded SQLite WAL implementation of <see cref="IOpenControlStore"/> (<c>ADR-0006</c>, Schema V6).
/// </summary>
public sealed class SqliteOpenControlStore : IOpenControlStore, ITenantSecretStore, IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteOpenControlStore"/>.
    /// </summary>
    public SqliteOpenControlStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = connectionString;
    }

    /// <summary>
    /// Applies idempotent Schema V6 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

    /// <inheritdoc />
    public async ValueTask CheckConnectivityAsync(CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT 1;";
        _ = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<AtomicInvocationResult> GetOrCreateAtomicInvocationAsync(
        AtomicInvocationRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.IdempotencyKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.OperationId);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.RequestBodySha256);

        string idemKey = request.IdempotencyKey.Trim();
        string operationId = request.OperationId.Trim();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            InvocationRecord? existing = await ReadInvocationByIdemAsync(conn, tx, request.TenantId, idemKey, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                if (!string.Equals(existing.RequestBodySha256, request.RequestBodySha256, StringComparison.Ordinal))
                {
                    throw new IdempotencyConflictException(idemKey, existing.InvocationId.ToString());
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new AtomicInvocationResult(existing, CreatedNew: false);
            }

            await EnsurePluginVersionActiveIfRegisteredInTxAsync(conn, tx, request.SpiderVersion, ct).ConfigureAwait(false);

            int maxAttempts = Math.Max(1, request.MaxAttempts);
            long invIdVal = await AllocateSingleIdInTxAsync(conn, tx, "invocation", ct).ConfigureAwait(false);
            long runIdVal = await AllocateSingleIdInTxAsync(conn, tx, "run", ct).ConfigureAwait(false);
            long taskIdVal = await AllocateSingleIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);

            InvocationId invocationId = new(invIdVal);
            RunId runId = new(runIdVal);
            GlobalTaskId rootTaskId = new(taskIdVal);

            DateTimeOffset now = DateTimeOffset.UtcNow;
            string nowIso = FormatIso(now);
            long nowMs = now.ToUnixTimeMilliseconds();

            RetryPolicy retryPolicy = new(
                maxAttempts,
                RetryPolicy.Default.InitialDelay,
                RetryPolicy.Default.MaxDelay,
                RetryPolicy.Default.BackoffMultiplier,
                RetryPolicy.Default.RespectRetryAfter,
                RetryPolicy.Default.MaxTotalDuration);

            TaskSpec rootSpec = new(
                TaskKind.Operation,
                request.SpiderId,
                request.SpiderVersion,
                operationId,
                "api.invoke",
                request.CanonicalInputUtf8Json,
                largeInputRef: null,
                declarativeRequest: null,
                businessKey: request.BusinessKey,
                tenantId: request.TenantId,
                solutionId: request.SolutionId,
                sourceId: request.SourceId,
                authorizationScope: request.AuthorizationScope,
                dedupPolicy: DedupPolicy.Disabled,
                retryPolicy: retryPolicy);

            byte[] specBytes = TaskSpecJsonCodec.Serialize(rootSpec);
            UInt128 fp = ComputeFingerprint128(specBytes);
            (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(fp);
            int partitionCount = Math.Max(1, request.PartitionCount);
            int partitionId = partitionCount == 1 ? 0 : (int)((ulong)fp % (uint)partitionCount);

            await using (SqliteCommand runCmd = conn.CreateCommand())
            {
                runCmd.Transaction = tx;
                runCmd.CommandText = """
                    INSERT INTO runtime_run (
                        run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                        state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                        discovered_count, duplicate_count, created_at_utc, updated_at_utc)
                    VALUES (
                        @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                        @state, NULL, 1, 1, 1, NULL,
                        1, 0, @now, @now);
                    """;
                runCmd.Parameters.AddWithValue("@run_id", runId.Value);
                runCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                runCmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
                runCmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
                runCmd.Parameters.AddWithValue("@package_id", request.SpiderVersion.PackageId);
                runCmd.Parameters.AddWithValue("@spider_version", request.SpiderVersion.Version);
                runCmd.Parameters.AddWithValue("@content_hash", request.SpiderVersion.ContentHash);
                runCmd.Parameters.AddWithValue("@state", (int)RunState.Running);
                runCmd.Parameters.AddWithValue("@now", nowIso);
                await runCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand taskCmd = conn.CreateCommand())
            {
                taskCmd.Transaction = tx;
                taskCmd.CommandText = """
                    INSERT INTO runtime_task (
                        task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                        available_at_unix_ms, deadline_at_unix_ms, lease_owner, lease_owner_incarnation,
                        lease_epoch, lease_until_unix_ms, attempt_count, max_attempts, business_key,
                        source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                        spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at_utc, updated_at_utc)
                    VALUES (
                        @task_id, @partition_id, @run_id, NULL, @task_kind, @ready, 0,
                        @now_ms, NULL, NULL, NULL,
                        0, NULL, 0, @max_attempts, @bk,
                        @source_id, @auth_scope, NULL, @target_name, 'api.invoke',
                        @spec_json, NULL, NULL, NULL, NULL, @now, @now);
                    """;
                taskCmd.Parameters.AddWithValue("@task_id", rootTaskId.Value);
                taskCmd.Parameters.AddWithValue("@partition_id", partitionId);
                taskCmd.Parameters.AddWithValue("@run_id", runId.Value);
                taskCmd.Parameters.AddWithValue("@task_kind", (int)TaskKind.Operation);
                taskCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                taskCmd.Parameters.AddWithValue("@now_ms", nowMs);
                taskCmd.Parameters.AddWithValue("@max_attempts", maxAttempts);
                taskCmd.Parameters.AddWithValue("@bk", (object?)rootSpec.BusinessKey ?? DBNull.Value);
                taskCmd.Parameters.AddWithValue("@source_id", rootSpec.SourceId);
                taskCmd.Parameters.AddWithValue("@auth_scope", rootSpec.AuthorizationScope);
                taskCmd.Parameters.AddWithValue("@target_name", rootSpec.TargetName);
                taskCmd.Parameters.AddWithValue("@spec_json", specBytes);
                taskCmd.Parameters.AddWithValue("@now", nowIso);
                await taskCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            DedupScope rootScope = new(
                request.TenantId,
                DedupScopeKind.Run,
                runId.Value.ToString(CultureInfo.InvariantCulture),
                rootSpec.SourceId,
                rootSpec.AuthorizationScope,
                rootSpec.TargetName);
            string scopeHash = TaskSpecJsonCodec.EncodeDedupScope(rootScope);

            await using (SqliteCommand keyCmd = conn.CreateCommand())
            {
                keyCmd.Transaction = tx;
                keyCmd.CommandText = """
                    INSERT OR IGNORE INTO frontier_key_index (
                        scope_hash, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at_utc)
                    VALUES (@scope, @hi, @lo, 0, @key, @task_id, @now);
                    """;
                keyCmd.Parameters.AddWithValue("@scope", scopeHash);
                keyCmd.Parameters.AddWithValue("@hi", fpHi);
                keyCmd.Parameters.AddWithValue("@lo", fpLo);
                keyCmd.Parameters.AddWithValue("@key", specBytes);
                keyCmd.Parameters.AddWithValue("@task_id", rootTaskId.Value);
                keyCmd.Parameters.AddWithValue("@now", nowIso);
                await keyCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using (SqliteCommand invCmd = conn.CreateCommand())
            {
                invCmd.Transaction = tx;
                invCmd.CommandText = """
                    INSERT INTO runtime_invocation (
                        invocation_id, tenant_id, solution_id, spider_id, operation_id,
                        run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at_utc)
                    VALUES (
                        @id, @tenant_id, @solution_id, @spider_id, @operation_id,
                        @run_id, @root_task_id, @bk, @idem, @sha256, @created_at);
                    """;
                invCmd.Parameters.AddWithValue("@id", invocationId.Value);
                invCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                invCmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
                invCmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
                invCmd.Parameters.AddWithValue("@operation_id", operationId);
                invCmd.Parameters.AddWithValue("@run_id", runId.Value);
                invCmd.Parameters.AddWithValue("@root_task_id", rootTaskId.Value);
                invCmd.Parameters.AddWithValue("@bk", (object?)rootSpec.BusinessKey ?? DBNull.Value);
                invCmd.Parameters.AddWithValue("@idem", idemKey);
                invCmd.Parameters.AddWithValue("@sha256", request.RequestBodySha256);
                invCmd.Parameters.AddWithValue("@created_at", nowIso);
                await invCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await InsertRunEventInTxAsync(
                conn,
                tx,
                runId,
                request.TenantId,
                "run.created",
                JsonSerializer.SerializeToUtf8Bytes(new
                {
                    runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                    state = RunState.Running.ToString(),
                    spiderId = request.SpiderId.Value,
                    isInputSealed = true,
                }),
                nowIso,
                ct).ConfigureAwait(false);

            await InsertRunEventInTxAsync(
                conn,
                tx,
                runId,
                request.TenantId,
                "task.submitted",
                JsonSerializer.SerializeToUtf8Bytes(new
                {
                    runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                    taskId = rootTaskId.Value.ToString(CultureInfo.InvariantCulture),
                    operationId,
                    invocationId = invocationId.Value.ToString(CultureInfo.InvariantCulture),
                }),
                nowIso,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);

            InvocationRecord createdRecord = new(
                invocationId,
                request.TenantId,
                request.SolutionId,
                request.SpiderId,
                operationId,
                runId,
                rootTaskId,
                rootSpec.BusinessKey,
                idemKey,
                request.RequestBodySha256,
                now);

            return new AtomicInvocationResult(createdRecord, CreatedNew: true);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RunRecord?> TryGetRunIdempotencyAsync(
        TenantId tenantId,
        string idempotencyKey,
        string requestBodySha256,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);
        ArgumentException.ThrowIfNullOrWhiteSpace(requestBodySha256);

        string trimmedKey = idempotencyKey.Trim();
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand checkCmd = conn.CreateCommand();
        checkCmd.CommandText = """
            SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                   request_body_sha256, status, target_state, applied_revision, detail_json,
                   created_at_utc, completed_at_utc
            FROM runtime_control_operation
            WHERE tenant_id = @tenant_id
              AND operation_kind = 'run.create'
              AND target_id = 'runs'
              AND idempotency_key = @idem;
            """;
        checkCmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        checkCmd.Parameters.AddWithValue("@idem", trimmedKey);

        ControlOperationRecord? existingOp = null;
        await using (SqliteDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                existingOp = MapControlOperation(reader);
            }
        }

        if (existingOp is null)
        {
            return null;
        }

        if (!string.Equals(existingOp.RequestBodySha256, requestBodySha256, StringComparison.Ordinal))
        {
            throw new IdempotencyConflictException(trimmedKey, existingOp.AppliedRevision?.ToString(CultureInfo.InvariantCulture));
        }

        return existingOp.AppliedRevision.HasValue
            ? await ReadRunInTxAsync(conn, tx: null, new RunId(existingOp.AppliedRevision.Value), ct).ConfigureAwait(false)
            : null;
    }

    /// <inheritdoc />
    public async ValueTask<AtomicRunResult> GetOrCreateAtomicRunAsync(
        AtomicRunRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.InitialState is not (RunState.Created or RunState.Running))
        {
            throw new ArgumentOutOfRangeException(nameof(request), "InitialState must be Created or Running.");
        }

        string? idemKey = string.IsNullOrWhiteSpace(request.IdempotencyKey) ? null : request.IdempotencyKey.Trim();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            if (idemKey is not null)
            {
                await using SqliteCommand checkCmd = conn.CreateCommand();
                checkCmd.Transaction = tx;
                checkCmd.CommandText = """
                    SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                           request_body_sha256, status, target_state, applied_revision, detail_json,
                           created_at_utc, completed_at_utc
                    FROM runtime_control_operation
                    WHERE tenant_id = @tenant_id
                      AND operation_kind = 'run.create'
                      AND target_id = 'runs'
                      AND idempotency_key = @idem;
                    """;
                checkCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                checkCmd.Parameters.AddWithValue("@idem", idemKey);

                ControlOperationRecord? existingOp = null;
                await using (SqliteDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
                {
                    if (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        existingOp = MapControlOperation(reader);
                    }
                }

                if (existingOp is not null)
                {
                    if (!string.Equals(existingOp.RequestBodySha256, request.RequestBodySha256, StringComparison.Ordinal))
                    {
                        throw new IdempotencyConflictException(idemKey, existingOp.AppliedRevision?.ToString(CultureInfo.InvariantCulture));
                    }

                    if (existingOp.AppliedRevision.HasValue)
                    {
                        RunRecord? existingRun = await ReadRunInTxAsync(conn, tx, new RunId(existingOp.AppliedRevision.Value), ct).ConfigureAwait(false);
                        if (existingRun is not null)
                        {
                            await tx.CommitAsync(ct).ConfigureAwait(false);
                            return new AtomicRunResult(existingRun, CreatedNew: false);
                        }
                    }
                }
            }

            if (string.IsNullOrEmpty(request.SpiderVersion.PackageId))
            {
                throw new KeyNotFoundException($"No registered active version found for spider '{request.SpiderId.Value}'.");
            }

            await EnsurePluginVersionActiveIfRegisteredInTxAsync(conn, tx, request.SpiderVersion, ct).ConfigureAwait(false);

            RunId runId = new(await AllocateSingleIdInTxAsync(conn, tx, "run", ct).ConfigureAwait(false));
            DateTimeOffset now = DateTimeOffset.UtcNow;
            string nowIso = FormatIso(now);
            bool initialSealed = request.SealInput && (request.InitialTasks is null || request.InitialTasks.Count == 0);
            string? runIdemColumn = idemKey is null ? null : $"{request.TenantId.Value}:{idemKey}";

            await using (SqliteCommand runCmd = conn.CreateCommand())
            {
                runCmd.Transaction = tx;
                runCmd.CommandText = """
                    INSERT INTO runtime_run (
                        run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                        state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                        discovered_count, duplicate_count, created_at_utc, updated_at_utc)
                    VALUES (
                        @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                        @state, NULL, 1, 1, @sealed, @idem,
                        0, 0, @now, @now);
                    """;
                runCmd.Parameters.AddWithValue("@run_id", runId.Value);
                runCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                runCmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
                runCmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
                runCmd.Parameters.AddWithValue("@package_id", request.SpiderVersion.PackageId);
                runCmd.Parameters.AddWithValue("@spider_version", request.SpiderVersion.Version);
                runCmd.Parameters.AddWithValue("@content_hash", request.SpiderVersion.ContentHash);
                runCmd.Parameters.AddWithValue("@state", (int)request.InitialState);
                runCmd.Parameters.AddWithValue("@sealed", initialSealed ? 1 : 0);
                runCmd.Parameters.AddWithValue("@idem", (object?)runIdemColumn ?? DBNull.Value);
                runCmd.Parameters.AddWithValue("@now", nowIso);
                await runCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await InsertRunEventInTxAsync(
                conn,
                tx,
                runId,
                request.TenantId,
                "run.created",
                JsonSerializer.SerializeToUtf8Bytes(new
                {
                    runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                    state = request.InitialState.ToString(),
                    spiderId = request.SpiderId.Value,
                    isInputSealed = initialSealed,
                }),
                nowIso,
                ct).ConfigureAwait(false);

            long discoveredCount = 0;
            long duplicateCount = 0;
            bool finalSealed = initialSealed;

            if (request.InitialTasks is { Count: > 0 })
            {
                (discoveredCount, duplicateCount) = await InsertInitialRunTasksInTxAsync(
                    conn,
                    tx,
                    runId,
                    request.InitialTasks,
                    Math.Max(1, request.PartitionCount),
                    now,
                    nowIso,
                    ct).ConfigureAwait(false);

                finalSealed = request.SealInput;
                await using (SqliteCommand updRunCmd = conn.CreateCommand())
                {
                    updRunCmd.Transaction = tx;
                    updRunCmd.CommandText = """
                        UPDATE runtime_run
                        SET discovered_count = @disc,
                            duplicate_count = @dup,
                            is_input_sealed = @sealed,
                            updated_at_utc = @now
                        WHERE run_id = @run_id;
                        """;
                    updRunCmd.Parameters.AddWithValue("@disc", discoveredCount);
                    updRunCmd.Parameters.AddWithValue("@dup", duplicateCount);
                    updRunCmd.Parameters.AddWithValue("@sealed", finalSealed ? 1 : 0);
                    updRunCmd.Parameters.AddWithValue("@now", nowIso);
                    updRunCmd.Parameters.AddWithValue("@run_id", runId.Value);
                    await updRunCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                if (finalSealed)
                {
                    await InsertRunEventInTxAsync(
                        conn,
                        tx,
                        runId,
                        request.TenantId,
                        "run.sealed",
                        JsonSerializer.SerializeToUtf8Bytes(new
                        {
                            runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                            state = request.InitialState.ToString(),
                            isInputSealed = true,
                        }),
                        nowIso,
                        ct).ConfigureAwait(false);
                }
            }

            if (idemKey is not null)
            {
                await using SqliteCommand opCmd = conn.CreateCommand();
                opCmd.Transaction = tx;
                opCmd.CommandText = """
                    INSERT INTO runtime_control_operation (
                        operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                        request_body_sha256, status, target_state, applied_revision, detail_json,
                        created_at_utc, completed_at_utc)
                    VALUES (
                        @op_id, @tenant_id, 'run.create', 'runs', @idem,
                        @sha256, @status, @target_state, @rev, '{}',
                        @now, @now);
                    """;
                opCmd.Parameters.AddWithValue("@op_id", $"run-create-{runId.Value}");
                opCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                opCmd.Parameters.AddWithValue("@idem", idemKey);
                opCmd.Parameters.AddWithValue("@sha256", request.RequestBodySha256);
                opCmd.Parameters.AddWithValue("@status", (int)ControlOperationStatus.Completed);
                opCmd.Parameters.AddWithValue("@target_state", request.InitialState.ToString());
                opCmd.Parameters.AddWithValue("@rev", runId.Value);
                opCmd.Parameters.AddWithValue("@now", nowIso);
                await opCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);

            RunRecord created = new(
                runId,
                request.TenantId,
                request.SolutionId,
                request.SpiderId,
                request.SpiderVersion,
                request.InitialState,
                PauseMode: null,
                RunGeneration.Initial,
                new CommandRevision(1),
                finalSealed,
                runIdemColumn,
                discoveredCount,
                duplicateCount,
                now,
                now);

            return new AtomicRunResult(created, CreatedNew: true);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<InvocationRecord> RecordInvocationAsync(
        InvocationRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            InvocationRecord? existing = await ReadInvocationByIdemAsync(conn, tx, record.TenantId, record.IdempotencyKey, ct).ConfigureAwait(false);
            if (existing is not null)
            {
                if (!string.Equals(existing.RequestBodySha256, record.RequestBodySha256, StringComparison.Ordinal))
                {
                    throw new IdempotencyConflictException(record.IdempotencyKey, existing.InvocationId.ToString());
                }

                await tx.CommitAsync(ct).ConfigureAwait(false);
                return existing;
            }

            string createdIso = FormatIso(record.CreatedAtUtc);
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    INSERT INTO runtime_invocation (
                        invocation_id, tenant_id, solution_id, spider_id, operation_id,
                        run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at_utc)
                    VALUES (
                        @id, @tenant_id, @solution_id, @spider_id, @operation_id,
                        @run_id, @root_task_id, @bk, @idem, @sha256, @created_at);
                    """;
                cmd.Parameters.AddWithValue("@id", record.InvocationId.Value);
                cmd.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
                cmd.Parameters.AddWithValue("@solution_id", record.SolutionId.Value);
                cmd.Parameters.AddWithValue("@spider_id", record.SpiderId.Value);
                cmd.Parameters.AddWithValue("@operation_id", record.OperationId);
                cmd.Parameters.AddWithValue("@run_id", record.RunId.Value);
                cmd.Parameters.AddWithValue("@root_task_id", record.RootTaskId.Value);
                cmd.Parameters.AddWithValue("@bk", (object?)record.BusinessKey ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@idem", record.IdempotencyKey);
                cmd.Parameters.AddWithValue("@sha256", record.RequestBodySha256);
                cmd.Parameters.AddWithValue("@created_at", createdIso);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return record;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<InvocationRecord?> GetInvocationAsync(InvocationId invocationId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT invocation_id, tenant_id, solution_id, spider_id, operation_id,
                   run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at_utc
            FROM runtime_invocation
            WHERE invocation_id = @id;
            """;
        cmd.Parameters.AddWithValue("@id", invocationId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapInvocation(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<InvocationRecord?> GetInvocationByIdempotencyKeyAsync(
        TenantId tenantId,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadInvocationByIdemAsync(conn, tx: null, tenantId, idempotencyKey.Trim(), ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ControlOperationRecord> UpsertControlOperationAsync(
        ControlOperationRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            if (!string.IsNullOrWhiteSpace(record.IdempotencyKey))
            {
                await using SqliteCommand idemCmd = conn.CreateCommand();
                idemCmd.Transaction = tx;
                idemCmd.CommandText = """
                    SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                           request_body_sha256, status, target_state, applied_revision, detail_json,
                           created_at_utc, completed_at_utc
                    FROM runtime_control_operation
                    WHERE tenant_id = @tenant_id
                      AND operation_kind = @kind
                      AND target_id = @target_id
                      AND idempotency_key = @idem;
                    """;
                idemCmd.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
                idemCmd.Parameters.AddWithValue("@kind", record.OperationKind);
                idemCmd.Parameters.AddWithValue("@target_id", record.TargetId);
                idemCmd.Parameters.AddWithValue("@idem", record.IdempotencyKey);

                await using SqliteDataReader reader = await idemCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    ControlOperationRecord existing = MapControlOperation(reader);
                    await reader.CloseAsync().ConfigureAwait(false);

                    if (!string.Equals(existing.RequestBodySha256, record.RequestBodySha256, StringComparison.Ordinal))
                    {
                        throw new IdempotencyConflictException(record.IdempotencyKey, existing.OperationId);
                    }

                    if (!string.Equals(existing.OperationId, record.OperationId, StringComparison.Ordinal))
                    {
                        await tx.CommitAsync(ct).ConfigureAwait(false);
                        return existing;
                    }
                }
            }

            await using (SqliteCommand upsert = conn.CreateCommand())
            {
                upsert.Transaction = tx;
                upsert.CommandText = """
                    INSERT INTO runtime_control_operation (
                        operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                        request_body_sha256, status, target_state, applied_revision, detail_json,
                        created_at_utc, completed_at_utc)
                    VALUES (
                        @op_id, @tenant_id, @kind, @target_id, @idem,
                        @sha256, @status, @target_state, @rev, @detail,
                        @created_at, @completed_at)
                    ON CONFLICT (operation_id) DO UPDATE SET
                        status = excluded.status,
                        target_state = excluded.target_state,
                        applied_revision = excluded.applied_revision,
                        detail_json = excluded.detail_json,
                        completed_at_utc = excluded.completed_at_utc;
                    """;
                upsert.Parameters.AddWithValue("@op_id", record.OperationId);
                upsert.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
                upsert.Parameters.AddWithValue("@kind", record.OperationKind);
                upsert.Parameters.AddWithValue("@target_id", record.TargetId);
                upsert.Parameters.AddWithValue("@idem", (object?)record.IdempotencyKey ?? DBNull.Value);
                upsert.Parameters.AddWithValue("@sha256", record.RequestBodySha256);
                upsert.Parameters.AddWithValue("@status", (int)record.Status);
                upsert.Parameters.AddWithValue("@target_state", record.TargetState);
                upsert.Parameters.AddWithValue("@rev", record.AppliedRevision.HasValue ? record.AppliedRevision.Value : DBNull.Value);
                upsert.Parameters.AddWithValue("@detail", record.DetailJson);
                upsert.Parameters.AddWithValue("@created_at", FormatIso(record.CreatedAtUtc));
                upsert.Parameters.AddWithValue("@completed_at", record.CompletedAtUtc.HasValue ? FormatIso(record.CompletedAtUtc.Value) : DBNull.Value);
                await upsert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return record;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<ControlOperationRecord?> GetControlOperationAsync(string operationId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                   request_body_sha256, status, target_state, applied_revision, detail_json,
                   created_at_utc, completed_at_utc
            FROM runtime_control_operation
            WHERE operation_id = @op_id;
            """;
        cmd.Parameters.AddWithValue("@op_id", operationId.Trim());

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapControlOperation(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<long> AppendRunEventAsync(
        RunId runId,
        TenantId tenantId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO runtime_run_event (run_id, tenant_id, event_type, payload_json, occurred_at_utc)
                VALUES (@run_id, @tenant_id, @event_type, @payload, @occurred_at)
                RETURNING event_seq;
                """;
            cmd.Parameters.AddWithValue("@run_id", runId.Value);
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
            cmd.Parameters.AddWithValue("@event_type", eventType.Trim());
            cmd.Parameters.AddWithValue("@payload", payloadUtf8Json.ToArray());
            cmd.Parameters.AddWithValue("@occurred_at", FormatIso(DateTimeOffset.UtcNow));

            object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunEventRecord>> QueryRunEventsAsync(
        RunId runId,
        long afterEventSeq,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT event_seq, run_id, tenant_id, event_type, payload_json, occurred_at_utc
            FROM runtime_run_event
            WHERE run_id = @run_id
              AND event_seq > @after_seq
            ORDER BY event_seq ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@after_seq", afterEventSeq);
        cmd.Parameters.AddWithValue("@limit", limit);

        List<RunEventRecord> events = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            events.Add(new RunEventRecord(
                reader.GetInt64(0),
                new RunId(reader.GetInt64(1)),
                new TenantId(reader.GetString(2)),
                reader.GetString(3),
                reader.GetFieldValue<byte[]>(4),
                ParseIso(reader.GetString(5))));
        }

        return events;
    }

    /// <inheritdoc />
    public async ValueTask<PagedQueryResult<TaskQueryRecord>> QueryRunTasksPagedAsync(
        RunId runId,
        TaskState? state = null,
        string? businessKey = null,
        long? cursorTaskId = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        int clampedLimit = Math.Clamp(limit, 1, 500);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT task_id, run_id, state, lease_epoch, spec_json, created_at_utc, updated_at_utc
            FROM runtime_task
            WHERE run_id = @run_id
              AND (@state IS NULL OR state = @state)
              AND (@bk IS NULL OR business_key = @bk)
              AND (@cursor IS NULL OR task_id > @cursor)
            ORDER BY task_id ASC
            LIMIT @limit_plus_one;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@state", state.HasValue ? (int)state.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@bk", string.IsNullOrWhiteSpace(businessKey) ? DBNull.Value : businessKey.Trim());
        cmd.Parameters.AddWithValue("@cursor", cursorTaskId.HasValue ? cursorTaskId.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<TaskQueryRecord> rows = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new TaskQueryRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                new RunId(reader.GetInt64(1)),
                (TaskState)reader.GetInt32(2),
                new AttemptEpoch(reader.GetInt64(3)),
                TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(4)),
                ParseIso(reader.GetString(5)),
                ParseIso(reader.GetString(6))));
        }

        bool hasMore = rows.Count > clampedLimit;
        if (hasMore)
        {
            rows.RemoveAt(rows.Count - 1);
        }

        string? nextCursor = hasMore && rows.Count > 0
            ? rows[^1].TaskId.Value.ToString(CultureInfo.InvariantCulture)
            : null;
        return new PagedQueryResult<TaskQueryRecord>(rows, nextCursor, hasMore);
    }

    /// <inheritdoc />
    public async ValueTask<PagedQueryResult<CommittedResultRecord>> QueryRunResultsPagedAsync(
        RunId runId,
        string? businessKey = null,
        long? cursorResultId = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        int clampedLimit = Math.Clamp(limit, 1, 500);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT result_id, run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at_utc
            FROM runtime_result
            WHERE run_id = @run_id
              AND (@bk IS NULL OR business_key = @bk)
              AND (@cursor IS NULL OR result_id > @cursor)
            ORDER BY result_id ASC
            LIMIT @limit_plus_one;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@bk", string.IsNullOrWhiteSpace(businessKey) ? DBNull.Value : businessKey.Trim());
        cmd.Parameters.AddWithValue("@cursor", cursorResultId.HasValue ? cursorResultId.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<CommittedResultRecord> rows = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new CommittedResultRecord(
                reader.GetInt64(0),
                new RunId(reader.GetInt64(1)),
                new GlobalTaskId(reader.GetInt64(2)),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetString(5),
                reader.GetFieldValue<byte[]>(6),
                ParseIso(reader.GetString(7))));
        }

        bool hasMore = rows.Count > clampedLimit;
        if (hasMore)
        {
            rows.RemoveAt(rows.Count - 1);
        }

        string? nextCursor = hasMore && rows.Count > 0
            ? rows[^1].ResultId.ToString(CultureInfo.InvariantCulture)
            : null;
        return new PagedQueryResult<CommittedResultRecord>(rows, nextCursor, hasMore);
    }

    /// <inheritdoc />
    public async ValueTask<TaskReplayResult> ReplayFailedTaskAsync(
        GlobalTaskId taskId,
        string actor,
        string? reason = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            long runIdVal;
            TaskState previousState;
            long leaseEpoch;
            await using (SqliteCommand lookupCmd = conn.CreateCommand())
            {
                lookupCmd.Transaction = tx;
                lookupCmd.CommandText = """
                    SELECT run_id, state, lease_epoch
                    FROM runtime_task
                    WHERE task_id = @task_id;
                    """;
                lookupCmd.Parameters.AddWithValue("@task_id", taskId.Value);

                await using SqliteDataReader reader = await lookupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    throw new KeyNotFoundException($"Task {taskId} does not exist.");
                }

                runIdVal = reader.GetInt64(0);
                previousState = (TaskState)reader.GetInt32(1);
                leaseEpoch = reader.GetInt64(2);
            }

            if (previousState is not (TaskState.Dead or TaskState.Cancelled))
            {
                throw new InvalidStateTransitionException(
                    $"Task {taskId} is in state '{previousState}'; only Dead or Cancelled tasks can be replayed.");
            }

            string tenantId;
            RunState runState;
            await using (SqliteCommand runCmd = conn.CreateCommand())
            {
                runCmd.Transaction = tx;
                runCmd.CommandText = "SELECT tenant_id, state FROM runtime_run WHERE run_id = @run_id;";
                runCmd.Parameters.AddWithValue("@run_id", runIdVal);
                await using SqliteDataReader reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    throw new KeyNotFoundException($"Run {runIdVal} does not exist.");
                }

                tenantId = reader.GetString(0);
                runState = (RunState)reader.GetInt32(1);
            }

            DateTimeOffset now = DateTimeOffset.UtcNow;
            string nowIso = FormatIso(now);
            long nowMs = now.ToUnixTimeMilliseconds();

            await using (SqliteCommand resetCmd = conn.CreateCommand())
            {
                resetCmd.Transaction = tx;
                resetCmd.CommandText = """
                    UPDATE runtime_task
                    SET state = @ready,
                        available_at_unix_ms = @now_ms,
                        lease_owner = NULL,
                        lease_owner_incarnation = NULL,
                        lease_until_unix_ms = NULL,
                        max_attempts = MAX(max_attempts, attempt_count + 1),
                        updated_at_utc = @now
                    WHERE task_id = @task_id;
                    """;
                resetCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                resetCmd.Parameters.AddWithValue("@now_ms", nowMs);
                resetCmd.Parameters.AddWithValue("@now", nowIso);
                resetCmd.Parameters.AddWithValue("@task_id", taskId.Value);
                await resetCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            bool runReopened = false;
            if (runState is RunState.CompletedWithErrors or RunState.Failed)
            {
                await using SqliteCommand reopenCmd = conn.CreateCommand();
                reopenCmd.Transaction = tx;
                reopenCmd.CommandText = """
                    UPDATE runtime_run
                    SET state = @running,
                        generation = generation + 1,
                        command_revision = command_revision + 1,
                        updated_at_utc = @now
                    WHERE run_id = @run_id;
                    """;
                reopenCmd.Parameters.AddWithValue("@running", (int)RunState.Running);
                reopenCmd.Parameters.AddWithValue("@now", nowIso);
                reopenCmd.Parameters.AddWithValue("@run_id", runIdVal);
                await reopenCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                runReopened = true;
            }

            byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new
            {
                runId = runIdVal.ToString(CultureInfo.InvariantCulture),
                taskId = taskId.Value.ToString(CultureInfo.InvariantCulture),
                previousState = previousState.ToString(),
                currentState = TaskState.Ready.ToString(),
                actor = actor.Trim(),
                reason,
                runReopened,
            });

            await using (SqliteCommand evCmd = conn.CreateCommand())
            {
                evCmd.Transaction = tx;
                evCmd.CommandText = """
                    INSERT INTO runtime_run_event (run_id, tenant_id, event_type, payload_json, occurred_at_utc)
                    VALUES (@run_id, @tenant_id, 'task.replayed', @payload, @now);
                    """;
                evCmd.Parameters.AddWithValue("@run_id", runIdVal);
                evCmd.Parameters.AddWithValue("@tenant_id", tenantId);
                evCmd.Parameters.AddWithValue("@payload", payload);
                evCmd.Parameters.AddWithValue("@now", nowIso);
                await evCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new TaskReplayResult(
                taskId,
                new RunId(runIdVal),
                previousState,
                TaskState.Ready,
                new AttemptEpoch(leaseEpoch),
                runReopened);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkerNodeRecord>> ListWorkersAsync(CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json
            FROM cluster_worker
            ORDER BY worker_id ASC;
            """;

        List<WorkerNodeRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            byte[] pvBytes = reader.GetFieldValue<byte[]>(6);
            list.Add(new WorkerNodeRecord(
                new WorkerId(reader.GetString(0)),
                reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                (WorkerState)reader.GetInt32(3),
                ParseIso(reader.GetString(4)),
                reader.GetInt64(5),
                System.Text.Encoding.UTF8.GetString(pvBytes)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json
            FROM cluster_worker
            WHERE worker_id = @worker_id;
            """;
        cmd.Parameters.AddWithValue("@worker_id", workerId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        byte[] pvBytes = reader.GetFieldValue<byte[]>(6);
        return new WorkerNodeRecord(
            new WorkerId(reader.GetString(0)),
            reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            (WorkerState)reader.GetInt32(3),
            ParseIso(reader.GetString(4)),
            reader.GetInt64(5),
            System.Text.Encoding.UTF8.GetString(pvBytes));
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> DrainWorkerAsync(WorkerId workerId, CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                UPDATE cluster_worker
                SET state = @draining,
                    last_seen_utc = @now
                WHERE worker_id = @worker_id
                RETURNING worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json;
                """;
            cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
            cmd.Parameters.AddWithValue("@now", FormatIso(DateTimeOffset.UtcNow));
            cmd.Parameters.AddWithValue("@worker_id", workerId.Value);

            await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                return null;
            }

            byte[] pvBytes = reader.GetFieldValue<byte[]>(6);
            return new WorkerNodeRecord(
                new WorkerId(reader.GetString(0)),
                reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                (WorkerState)reader.GetInt32(3),
                ParseIso(reader.GetString(4)),
                reader.GetInt64(5),
                System.Text.Encoding.UTF8.GetString(pvBytes));
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> CompleteWorkerDrainAsync(
        WorkerId workerId,
        long incarnation,
        CancellationToken ct = default)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = (SqliteTransaction)await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

            await using (SqliteCommand relCmd = conn.CreateCommand())
            {
                relCmd.Transaction = tx;
                relCmd.CommandText = """
                    UPDATE cluster_partition
                    SET owner_id = NULL,
                        lease_until_utc = NULL,
                        status = 'available'
                    WHERE owner_id = @worker_id;
                    """;
                relCmd.Parameters.AddWithValue("@worker_id", workerId.Value);
                await relCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            WorkerNodeRecord? updated = null;
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    UPDATE cluster_worker
                    SET state = @offline,
                        last_seen_utc = @now
                    WHERE worker_id = @worker_id
                      AND incarnation = @incarnation
                      AND state IN (@draining, @offline)
                    RETURNING worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json;
                    """;
                cmd.Parameters.AddWithValue("@offline", (int)WorkerState.Offline);
                cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
                cmd.Parameters.AddWithValue("@now", FormatIso(DateTimeOffset.UtcNow));
                cmd.Parameters.AddWithValue("@worker_id", workerId.Value);
                cmd.Parameters.AddWithValue("@incarnation", incarnation);

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    byte[] pvBytes = reader.GetFieldValue<byte[]>(6);
                    updated = new WorkerNodeRecord(
                        new WorkerId(reader.GetString(0)),
                        reader.GetInt64(1),
                        reader.IsDBNull(2) ? null : reader.GetString(2),
                        (WorkerState)reader.GetInt32(3),
                        ParseIso(reader.GetString(4)),
                        reader.GetInt64(5),
                        System.Text.Encoding.UTF8.GetString(pvBytes));
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return updated;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc
            FROM runtime_run
            WHERE state IN (@pausing, @cancelling)
            ORDER BY run_id ASC;
            """;
        cmd.Parameters.AddWithValue("@pausing", (int)RunState.Pausing);
        cmd.Parameters.AddWithValue("@cancelling", (int)RunState.Cancelling);

        List<RunRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadRunRecord(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsKeysetAsync(
        long afterRunId,
        int limit = 200,
        CancellationToken ct = default)
    {
        int clamped = Math.Clamp(limit, 1, 1000);
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc
            FROM runtime_run
            WHERE state IN (0, 1, 2, 3, 4)
              AND run_id > @after_run_id
            ORDER BY run_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@after_run_id", afterRunId);
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<RunRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadRunRecord(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsAsync(
        int limit = 200,
        CancellationToken ct = default) =>
        ListActiveRunsKeysetAsync(afterRunId: 0, limit, ct);

    private static RunRecord ReadRunRecord(SqliteDataReader reader) =>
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
            reader.GetInt32(11) != 0,
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.GetInt64(13),
            reader.GetInt64(14),
            ParseIso(reader.GetString(15)),
            ParseIso(reader.GetString(16)));

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TriggerPlanStateRecord>> ListPlansAsync(
        TenantId? tenantId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        int clamped = Math.Clamp(limit, 1, 500);
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at_unix_ms, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at_unix_ms, last_fire_at_unix_ms, active_run_id, updated_at_utc,
                   target_operation, input_json, source_id, authorization_scope, seal_input
            FROM runtime_plan
            WHERE (@tenant_id IS NULL OR tenant_id = @tenant_id)
            ORDER BY plan_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.HasValue ? tenantId.Value.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<TriggerPlanStateRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            DateOnly[]? excluded = JsonSerializer.Deserialize<DateOnly[]>(reader.GetString(15));
            string pkg = reader.GetString(4);
            string ver = reader.GetString(5);
            string hash = reader.GetString(6);
            SpiderVersionId? spiderVersion = string.IsNullOrEmpty(pkg) || string.IsNullOrEmpty(ver) || string.IsNullOrEmpty(hash)
                ? null
                : new SpiderVersionId(pkg, ver, hash);
            TriggerPlanSpec spec = new(
                reader.GetString(0),
                new TenantId(reader.GetString(1)),
                new SpiderId(reader.GetString(3)),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.IsDBNull(8) ? null : TimeSpan.FromMilliseconds(reader.GetInt64(8)),
                reader.GetString(10),
                reader.GetInt32(11) != 0,
                new SolutionId(reader.GetString(2)),
                spiderVersion,
                reader.IsDBNull(9) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(9)),
                (MisfirePolicy)reader.GetInt32(12),
                (OverlapPolicy)reader.GetInt32(13),
                reader.GetInt32(14),
                excluded,
                reader.GetInt64(16),
                reader.IsDBNull(17) ? null : reader.GetString(17),
                reader.IsDBNull(22) ? null : reader.GetString(22),
                reader.IsDBNull(23) ? null : reader.GetFieldValue<byte[]>(23),
                reader.GetString(24),
                reader.GetString(25),
                reader.GetInt32(26) != 0);

            list.Add(new TriggerPlanStateRecord(
                spec,
                reader.IsDBNull(18) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(18)),
                reader.IsDBNull(19) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(19)),
                reader.IsDBNull(20) ? null : new RunId(reader.GetInt64(20)),
                ParseIso(reader.GetString(21))));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<DeliverySubscription?> GetSubscriptionAsync(string subscriptionId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at_utc
            FROM events_subscription
            WHERE subscription_id = @id;
            """;
        cmd.Parameters.AddWithValue("@id", subscriptionId.Trim());

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new DeliverySubscription(
            reader.GetString(0),
            new TenantId(reader.GetString(1)),
            (SubscriptionKind)reader.GetInt32(2),
            reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.IsDBNull(5) ? null : reader.GetString(5),
            reader.GetInt32(6) != 0,
            ParseIso(reader.GetString(7)));
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliveryAttemptRecord>> ListSubscriptionDeliveriesAsync(
        string subscriptionId,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        int clamped = Math.Clamp(limit, 1, 500);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT delivery_id, event_id, subscription_id, attempt_number, status, next_retry_at_utc, error_message, attempted_at_utc
            FROM events_delivery
            WHERE subscription_id = @sub_id
            ORDER BY delivery_id DESC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@sub_id", subscriptionId.Trim());
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<DeliveryAttemptRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new DeliveryAttemptRecord(
                reader.GetInt64(0),
                new EventId(reader.GetInt64(1)),
                reader.GetString(2),
                reader.GetInt32(3),
                (DeliveryAttemptStatus)reader.GetInt32(4),
                ParseIso(reader.GetString(7)),
                reader.IsDBNull(5) ? null : ParseIso(reader.GetString(5)),
                reader.IsDBNull(6) ? null : reader.GetString(6)));
        }

        return list;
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

    private static async ValueTask<InvocationRecord?> ReadInvocationByIdemAsync(
        SqliteConnection conn,
        SqliteTransaction? tx,
        TenantId tenantId,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT invocation_id, tenant_id, solution_id, spider_id, operation_id,
                   run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at_utc
            FROM runtime_invocation
            WHERE tenant_id = @tenant_id
              AND idempotency_key = @idem;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@idem", idempotencyKey);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapInvocation(reader) : null;
    }

    private static InvocationRecord MapInvocation(SqliteDataReader reader) =>
        new(
            new InvocationId(reader.GetInt64(0)),
            new TenantId(reader.GetString(1)),
            new SolutionId(reader.GetString(2)),
            new SpiderId(reader.GetString(3)),
            reader.GetString(4),
            new RunId(reader.GetInt64(5)),
            new GlobalTaskId(reader.GetInt64(6)),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.GetString(8),
            reader.GetString(9),
            ParseIso(reader.GetString(10)));

    private static ControlOperationRecord MapControlOperation(SqliteDataReader reader) =>
        new(
            reader.GetString(0),
            new TenantId(reader.GetString(1)),
            reader.GetString(2),
            reader.GetString(3),
            reader.IsDBNull(4) ? null : reader.GetString(4),
            reader.GetString(5),
            (ControlOperationStatus)reader.GetInt32(6),
            reader.GetString(7),
            reader.IsDBNull(8) ? null : reader.GetInt64(8),
            reader.GetString(9),
            ParseIso(reader.GetString(10)),
            reader.IsDBNull(11) ? null : ParseIso(reader.GetString(11)));

    private static string FormatIso(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string raw) =>
        DateTimeOffset.Parse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

    private static async ValueTask EnsurePluginVersionActiveIfRegisteredInTxAsync(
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
            throw new PluginVersionConflictException(
                $"Plugin version '{versionId}' is in state '{(PluginLifecycleState)(int)stateLong}' and cannot accept new Runs or Invocations.");
        }
    }

    private static async ValueTask<long> AllocateSingleIdInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        string idNamespace,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO runtime_id_allocator (namespace, next_id)
            VALUES (@ns, 2)
            ON CONFLICT (namespace) DO UPDATE
                SET next_id = runtime_id_allocator.next_id + 1
            RETURNING next_id - 1;
            """;
        cmd.Parameters.AddWithValue("@ns", idNamespace);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    private static async ValueTask InsertRunEventInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        TenantId tenantId,
        string eventType,
        byte[] payloadUtf8Json,
        string nowIso,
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
        cmd.Parameters.AddWithValue("@occurred_at", nowIso);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static async ValueTask<RunRecord?> ReadRunInTxAsync(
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
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc
            FROM runtime_run
            WHERE run_id = @run_id;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new RunRecord(
            new RunId(reader.GetInt64(0)),
            new TenantId(reader.GetString(1)),
            new SolutionId(reader.GetString(2)),
            new SpiderId(reader.GetString(3)),
            new SpiderVersionId(reader.GetString(4), reader.GetString(5), reader.GetString(6)),
            (RunState)reader.GetInt32(7),
            reader.IsDBNull(8) ? null : (PauseMode)reader.GetInt32(8),
            new RunGeneration(reader.GetInt64(9)),
            new CommandRevision(reader.GetInt64(10)),
            reader.GetInt32(11) != 0,
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.GetInt64(13),
            reader.GetInt64(14),
            ParseIso(reader.GetString(15)),
            ParseIso(reader.GetString(16)));
    }

    private static async ValueTask<(long DiscoveredCount, long DuplicateCount)> InsertInitialRunTasksInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        int partitionCount,
        DateTimeOffset now,
        string nowIso,
        CancellationToken ct)
    {
        long dupCount = 0;
        foreach (TaskSubmissionItem item in items)
        {
            if (item.Task.DedupPolicy.Enabled)
            {
                bool isRunScoped = item.Task.DedupPolicy.ScopeKind == DedupScopeKind.Run ||
                                   item.DedupKey.Scope.Kind == DedupScopeKind.Run;
                DedupScope effectiveScope = isRunScoped
                    ? new DedupScope(
                        item.DedupKey.Scope.TenantId,
                        DedupScopeKind.Run,
                        runId.Value.ToString(CultureInfo.InvariantCulture),
                        item.DedupKey.Scope.SourceId,
                        item.DedupKey.Scope.AuthorizationScope,
                        item.Task.TargetName)
                    : item.DedupKey.Scope;
                UInt128 effectiveFingerprint = isRunScoped
                    ? DedupKeyFingerprint.ComputeFingerprint(effectiveScope, item.DedupKey.CanonicalKeyBytes.Span)
                    : item.DedupKey.Fingerprint;
                string scopeHash = TaskSpecJsonCodec.EncodeDedupScope(effectiveScope);
                (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(effectiveFingerprint);

                bool duplicate = false;
                int maxOrd = -1;
                await using (SqliteCommand qCmd = conn.CreateCommand())
                {
                    qCmd.Transaction = tx;
                    qCmd.CommandText = """
                        SELECT canonical_key, collision_ordinal
                        FROM frontier_key_index
                        WHERE scope_hash = @scope AND fingerprint_hi = @hi AND fingerprint_lo = @lo
                        ORDER BY collision_ordinal ASC;
                        """;
                    qCmd.Parameters.AddWithValue("@scope", scopeHash);
                    qCmd.Parameters.AddWithValue("@hi", fpHi);
                    qCmd.Parameters.AddWithValue("@lo", fpLo);

                    await using SqliteDataReader reader = await qCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        int ord = reader.GetInt32(1);
                        if (ord > maxOrd)
                        {
                            maxOrd = ord;
                        }

                        if (reader.GetFieldValue<byte[]>(0).AsSpan().SequenceEqual(item.DedupKey.CanonicalKeyBytes.Span))
                        {
                            duplicate = true;
                            break;
                        }
                    }
                }

                if (duplicate)
                {
                    dupCount++;
                    continue;
                }

                long taskId = await AllocateSingleIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);
                await using (SqliteCommand idxCmd = conn.CreateCommand())
                {
                    idxCmd.Transaction = tx;
                    idxCmd.CommandText = """
                        INSERT INTO frontier_key_index (
                            scope_hash, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at_utc)
                        VALUES (@scope, @hi, @lo, @ord, @key, @task_id, @now);
                        """;
                    idxCmd.Parameters.AddWithValue("@scope", scopeHash);
                    idxCmd.Parameters.AddWithValue("@hi", fpHi);
                    idxCmd.Parameters.AddWithValue("@lo", fpLo);
                    idxCmd.Parameters.AddWithValue("@ord", maxOrd + 1);
                    idxCmd.Parameters.AddWithValue("@key", item.DedupKey.CanonicalKeyBytes.ToArray());
                    idxCmd.Parameters.AddWithValue("@task_id", taskId);
                    idxCmd.Parameters.AddWithValue("@now", nowIso);
                    await idxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, effectiveFingerprint, partitionCount, now, nowIso, ct)
                    .ConfigureAwait(false);
            }
            else
            {
                long taskId = await AllocateSingleIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);
                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, item.DedupKey.Fingerprint, partitionCount, now, nowIso, ct)
                    .ConfigureAwait(false);
            }
        }

        return (items.Count, dupCount);
    }

    private static async ValueTask InsertSingleTaskRowInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        GlobalTaskId taskId,
        TaskSpec spec,
        UInt128 fingerprint,
        int partitionCount,
        DateTimeOffset now,
        string nowIso,
        CancellationToken ct)
    {
        int partitionId = partitionCount <= 1 ? 0 : (int)((ulong)fingerprint % (uint)partitionCount);
        long availableAtMs = (spec.DueAtUtc ?? now).ToUnixTimeMilliseconds();
        long? deadlineAtMs = spec.DeadlineUtc?.ToUnixTimeMilliseconds();
        byte[] specBytes = TaskSpecJsonCodec.Serialize(spec);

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
                @task_id, @partition_id, @run_id, @parent_task_id, @task_kind, @ready, @priority_bucket,
                @available_at_ms, @deadline_at_ms, NULL, NULL,
                0, NULL, 0, @max_attempts, @bk,
                @source_id, @auth_scope, @session_key, @target_name, @schema_id,
                @spec_json, NULL, NULL, NULL, NULL, @now, @now);
            """;
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        cmd.Parameters.AddWithValue("@partition_id", partitionId);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@parent_task_id", (object?)spec.ParentTaskId?.Value ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@task_kind", (int)spec.Kind);
        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@priority_bucket", spec.Priority);
        cmd.Parameters.AddWithValue("@available_at_ms", availableAtMs);
        cmd.Parameters.AddWithValue("@deadline_at_ms", (object?)deadlineAtMs ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@max_attempts", Math.Max(1, spec.RetryPolicy.MaxAttempts));
        cmd.Parameters.AddWithValue("@bk", (object?)spec.BusinessKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@source_id", spec.SourceId);
        cmd.Parameters.AddWithValue("@auth_scope", spec.AuthorizationScope);
        cmd.Parameters.AddWithValue("@session_key", (object?)spec.SessionAffinityKey ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@target_name", spec.TargetName);
        cmd.Parameters.AddWithValue("@schema_id", spec.SchemaId);
        cmd.Parameters.AddWithValue("@spec_json", specBytes);
        cmd.Parameters.AddWithValue("@now", nowIso);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask UpsertEncryptedSecretAsync(
        EncryptedTenantSecretRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentException.ThrowIfNullOrWhiteSpace(record.SecretRef);
        ArgumentException.ThrowIfNullOrWhiteSpace(record.KeyId);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO runtime_tenant_secret (
                    tenant_id, secret_ref, key_id, nonce, tag, ciphertext, updated_at_utc)
                VALUES (
                    @tenant_id, @secret_ref, @key_id, @nonce, @tag, @ciphertext, @updated_at)
                ON CONFLICT (tenant_id, secret_ref) DO UPDATE SET
                    key_id = excluded.key_id,
                    nonce = excluded.nonce,
                    tag = excluded.tag,
                    ciphertext = excluded.ciphertext,
                    updated_at_utc = excluded.updated_at_utc;
                """;
            cmd.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
            cmd.Parameters.AddWithValue("@secret_ref", record.SecretRef);
            cmd.Parameters.AddWithValue("@key_id", record.KeyId);
            cmd.Parameters.AddWithValue("@nonce", record.Nonce);
            cmd.Parameters.AddWithValue("@tag", record.Tag);
            cmd.Parameters.AddWithValue("@ciphertext", record.Ciphertext);
            cmd.Parameters.AddWithValue("@updated_at", FormatIso(record.UpdatedAtUtc));
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<EncryptedTenantSecretRecord?> GetEncryptedSecretAsync(
        TenantId tenantId,
        string secretRef,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(secretRef);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT tenant_id, secret_ref, key_id, nonce, tag, ciphertext, updated_at_utc
            FROM runtime_tenant_secret
            WHERE tenant_id = @tenant_id
              AND secret_ref = @secret_ref;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@secret_ref", secretRef);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new EncryptedTenantSecretRecord(
            new TenantId(reader.GetString(0)),
            reader.GetString(1),
            reader.GetString(2),
            reader.GetFieldValue<byte[]>(3),
            reader.GetFieldValue<byte[]>(4),
            reader.GetFieldValue<byte[]>(5),
            ParseIso(reader.GetString(6)));
    }

    private static UInt128 ComputeFingerprint128(ReadOnlySpan<byte> canonicalBytes)
    {
        Span<byte> sha = stackalloc byte[32];
        SHA256.HashData(canonicalBytes, sha);
        return new UInt128(
            BitConverter.ToUInt64(sha[..8]),
            BitConverter.ToUInt64(sha[8..16]));
    }
}
