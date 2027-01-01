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
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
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
            DedupKey rootDedupKey = DedupKeyFingerprint.CreateForTask(runId, rootSpec);
            (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(rootDedupKey.Fingerprint);
            int partitionCount = Math.Max(1, request.PartitionCount);
            int partitionId = partitionCount == 1 ? 0 : (int)((ulong)rootDedupKey.Fingerprint % (uint)partitionCount);

            await using (SqliteCommand runCmd = conn.CreateCommand())
            {
                runCmd.Transaction = tx;
                runCmd.CommandText = """
                    INSERT INTO runtime_run (
                        run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                        state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                        discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                        started_at, terminal_at, source_kind, plan_id)
                    VALUES (
                        @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                        @state, NULL, 1, 1, 1, NULL,
                        1, 0, @now, @now,
                        @now, NULL, 'Invoke', NULL);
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

            if (rootSpec.DedupPolicy.Enabled)
            {
                string scopeHash = TaskSpecJsonCodec.EncodeDedupScope(rootDedupKey.Scope);
                await using SqliteCommand keyCmd = conn.CreateCommand();
                keyCmd.Transaction = tx;
                keyCmd.CommandText = """
                    INSERT OR IGNORE INTO frontier_key_index (
                        scope_hash, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at_utc)
                    VALUES (@scope, @hi, @lo, 0, @key, @task_id, @now);
                    """;
                keyCmd.Parameters.AddWithValue("@scope", scopeHash);
                keyCmd.Parameters.AddWithValue("@hi", fpHi);
                keyCmd.Parameters.AddWithValue("@lo", fpLo);
                keyCmd.Parameters.AddWithValue("@key", rootDedupKey.CanonicalKeyBytes.ToArray());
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
            string? sourceKind = string.IsNullOrWhiteSpace(request.SourceKind) ? null : request.SourceKind.Trim();
            string? planId = string.IsNullOrWhiteSpace(request.PlanId) ? null : request.PlanId.Trim();
            string? routingPolicyJson = string.IsNullOrWhiteSpace(request.RoutingPolicyJson)
                ? null
                : RunRoutingPolicy.Normalize(RunRoutingPolicy.TryParse(request.RoutingPolicyJson)).SerializeOrNull();
            DateTimeOffset? startedAt = request.InitialState == RunState.Running ? now : null;

            await using (SqliteCommand runCmd = conn.CreateCommand())
            {
                runCmd.Transaction = tx;
                runCmd.CommandText = """
                    INSERT INTO runtime_run (
                        run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                        state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                        discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                        started_at, terminal_at, source_kind, plan_id, routing_policy_json)
                    VALUES (
                        @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                        @state, NULL, 1, 1, @sealed, @idem,
                        0, 0, @now, @now,
                        @started_at, NULL, @source_kind, @plan_id, @routing_policy_json);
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
                runCmd.Parameters.AddWithValue("@started_at", startedAt.HasValue ? nowIso : DBNull.Value);
                runCmd.Parameters.AddWithValue("@source_kind", (object?)sourceKind ?? DBNull.Value);
                runCmd.Parameters.AddWithValue("@plan_id", (object?)planId ?? DBNull.Value);
                runCmd.Parameters.AddWithValue("@routing_policy_json", (object?)routingPolicyJson ?? DBNull.Value);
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
                IReadOnlyList<int>? eligiblePartitions = routingPolicyJson is null || request.PartitionCount <= 1
                    ? null
                    : await ResolveEligiblePartitionsInTxAsync(conn, tx, routingPolicyJson, now, ct).ConfigureAwait(false);
                (discoveredCount, duplicateCount) = await InsertInitialRunTasksInTxAsync(
                    conn,
                    tx,
                    runId,
                    request.InitialTasks,
                    Math.Max(1, request.PartitionCount),
                    now,
                    nowIso,
                    ct,
                    eligiblePartitions).ConfigureAwait(false);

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
                now,
                startedAt,
                TerminalAtUtc: null,
                sourceKind,
                planId,
                routingPolicyJson);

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
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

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
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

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
            SELECT t.task_id,
                   t.run_id,
                   CASE
                       WHEN r.state = @run_cancelled AND t.state IN (@blocked, @ready, @retry_wait)
                           THEN @task_cancelled
                       ELSE t.state
                   END AS effective_state,
                   t.lease_epoch,
                   t.spec_json,
                   t.created_at_utc,
                   t.updated_at_utc
            FROM runtime_task t
            INNER JOIN runtime_run r ON r.run_id = t.run_id
            WHERE t.run_id = @run_id
              AND (
                    @state IS NULL
                    OR (CASE
                            WHEN r.state = @run_cancelled AND t.state IN (@blocked, @ready, @retry_wait)
                                THEN @task_cancelled
                            ELSE t.state
                        END) = @state
                  )
              AND (@bk IS NULL OR t.business_key = @bk)
              AND (@cursor IS NULL OR t.task_id > @cursor)
            ORDER BY t.task_id ASC
            LIMIT @limit_plus_one;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@run_cancelled", (int)RunState.Cancelled);
        cmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
        cmd.Parameters.AddWithValue("@task_cancelled", (int)TaskState.Cancelled);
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
    public async ValueTask<IReadOnlyList<TaskQueryRecord>> QueryRunRootTasksAsync(
        RunId runId,
        int limit = 5000,
        CancellationToken ct = default)
    {
        int clampedLimit = Math.Clamp(limit, 1, 10_000);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT task_id, run_id, state, lease_epoch, spec_json, created_at_utc, updated_at_utc
            FROM runtime_task
            WHERE run_id = @run_id
              AND parent_task_id IS NULL
            ORDER BY task_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@limit", clampedLimit);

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

        return rows;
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
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            long runIdVal;
            TaskState rawPreviousState;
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
                rawPreviousState = (TaskState)reader.GetInt32(1);
                leaseEpoch = reader.GetInt64(2);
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

            TaskState previousState = runState == RunState.Cancelled &&
                                      rawPreviousState is TaskState.Blocked or TaskState.Ready or TaskState.RetryWait
                ? TaskState.Cancelled
                : rawPreviousState;

            if (runState == RunState.Cancelled)
            {
                throw new InvalidStateTransitionException(
                    $"Run {runIdVal} is in terminal state 'Cancelled'; tasks belonging to a cancelled run cannot be replayed.");
            }

            if (previousState is not (TaskState.Dead or TaskState.Cancelled))
            {
                throw new InvalidStateTransitionException(
                    $"Task {taskId} is in state '{previousState}'; only Dead or Cancelled tasks can be replayed.");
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
                        started_at = COALESCE(started_at, @now),
                        terminal_at = NULL,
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
            SELECT worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json,
                   activity_json, telemetry_updated_at
            FROM cluster_worker
            ORDER BY worker_id ASC;
            """;

        List<WorkerNodeRecord> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(MapWorkerNode(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json,
                   activity_json, telemetry_updated_at
            FROM cluster_worker
            WHERE worker_id = @worker_id;
            """;
        cmd.Parameters.AddWithValue("@worker_id", workerId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapWorkerNode(reader) : null;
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
                RETURNING worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json,
                          activity_json, telemetry_updated_at;
                """;
            cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
            cmd.Parameters.AddWithValue("@now", FormatIso(DateTimeOffset.UtcNow));
            cmd.Parameters.AddWithValue("@worker_id", workerId.Value);

            await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapWorkerNode(reader) : null;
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
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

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
                    RETURNING worker_id, incarnation, zone, state, last_seen_utc, telemetry_seq, plugin_versions_json,
                              activity_json, telemetry_updated_at;
                    """;
                cmd.Parameters.AddWithValue("@offline", (int)WorkerState.Offline);
                cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
                cmd.Parameters.AddWithValue("@now", FormatIso(DateTimeOffset.UtcNow));
                cmd.Parameters.AddWithValue("@worker_id", workerId.Value);
                cmd.Parameters.AddWithValue("@incarnation", incarnation);

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    updated = MapWorkerNode(reader);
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

    private static WorkerNodeRecord MapWorkerNode(SqliteDataReader reader)
    {
        string pluginJson = reader.GetValue(6) switch
        {
            byte[] pvBytes => System.Text.Encoding.UTF8.GetString(pvBytes),
            string pvStr => pvStr,
            _ => "[]",
        };
        string? activityJson = reader.IsDBNull(7)
            ? null
            : reader.GetValue(7) switch
            {
                byte[] actBytes => System.Text.Encoding.UTF8.GetString(actBytes),
                string actStr => actStr,
                _ => null,
            };
        DateTimeOffset? updatedAt = reader.IsDBNull(8) ? null : ParseIso(reader.GetString(8));
        return new WorkerNodeRecord(
            new WorkerId(reader.GetString(0)),
            reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            (WorkerState)reader.GetInt32(3),
            ParseIso(reader.GetString(4)),
            reader.GetInt64(5),
            pluginJson,
            activityJson,
            updatedAt);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                   started_at, terminal_at, source_kind, plan_id, routing_policy_json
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
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                   started_at, terminal_at, source_kind, plan_id, routing_policy_json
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
            ParseIso(reader.GetString(16)),
            reader.IsDBNull(17) ? null : ParseIso(reader.GetString(17)),
            reader.IsDBNull(18) ? null : ParseIso(reader.GetString(18)),
            reader.IsDBNull(19) ? null : reader.GetString(19),
            reader.IsDBNull(20) ? null : reader.GetString(20),
            reader.IsDBNull(21) ? null : reader.GetString(21));

    /// <inheritdoc />
    public async ValueTask<UpdateRunRoutingResult?> UpdateRunRoutingAsync(
        RunId runId,
        string? routingPolicyJson,
        int partitionCount,
        CancellationToken ct = default)
    {
        string? normalizedJson = string.IsNullOrWhiteSpace(routingPolicyJson)
            ? null
            : RunRoutingPolicy.Normalize(RunRoutingPolicy.TryParse(routingPolicyJson)).SerializeOrNull();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            DateTimeOffset now = DateTimeOffset.UtcNow;
            string nowIso = FormatIso(now);

            IReadOnlyList<int> eligiblePartitions = normalizedJson is null
                ? Enumerable.Range(0, Math.Max(1, partitionCount)).ToArray()
                : await ResolveEligiblePartitionsInTxAsync(conn, tx, normalizedJson, now, ct).ConfigureAwait(false);

            RunRecord? currentRun = await ReadRunInTxAsync(conn, tx, runId, ct).ConfigureAwait(false);
            if (currentRun is null)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            if (RunStateMachine.IsTerminal(currentRun.State) || currentRun.State == RunState.Cancelling)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                throw new InvalidStateTransitionException(
                    $"Run '{runId}' is in state '{currentRun.State}' and cannot update routing policy.");
            }

            await using (SqliteCommand updCmd = conn.CreateCommand())
            {
                updCmd.Transaction = tx;
                updCmd.CommandText = """
                    UPDATE runtime_run
                    SET routing_policy_json = @routing,
                        updated_at_utc = @now
                    WHERE run_id = @run_id;
                    """;
                updCmd.Parameters.AddWithValue("@routing", (object?)normalizedJson ?? DBNull.Value);
                updCmd.Parameters.AddWithValue("@now", nowIso);
                updCmd.Parameters.AddWithValue("@run_id", runId.Value);
                await updCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            int reassignedCount = 0;
            if (eligiblePartitions.Count > 0)
            {
                List<(long TaskId, int CurrentPartitionId)> toMove = [];
                await using (SqliteCommand selectCmd = conn.CreateCommand())
                {
                    selectCmd.Transaction = tx;
                    selectCmd.CommandText = """
                        SELECT task_id, partition_id
                        FROM runtime_task
                        WHERE run_id = @run_id
                          AND state IN (@ready, @retry_wait);
                        """;
                    selectCmd.Parameters.AddWithValue("@run_id", runId.Value);
                    selectCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                    selectCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
                    await using SqliteDataReader reader = await selectCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                    while (await reader.ReadAsync(ct).ConfigureAwait(false))
                    {
                        long taskId = reader.GetInt64(0);
                        int curPid = reader.GetInt32(1);
                        int targetPid = eligiblePartitions[(int)(Math.Abs(taskId) % eligiblePartitions.Count)];
                        if (curPid != targetPid)
                        {
                            toMove.Add((taskId, targetPid));
                        }
                    }
                }

                if (toMove.Count > 0)
                {
                    await using SqliteCommand moveCmd = conn.CreateCommand();
                    moveCmd.Transaction = tx;
                    moveCmd.CommandText = """
                        UPDATE runtime_task
                        SET partition_id = @pid,
                            updated_at_utc = @now
                        WHERE task_id = @task_id
                          AND state IN (@ready, @retry_wait);
                        """;
                    SqliteParameter pPid = moveCmd.Parameters.Add("@pid", SqliteType.Integer);
                    SqliteParameter pNow = moveCmd.Parameters.Add("@now", SqliteType.Text);
                    SqliteParameter pTaskId = moveCmd.Parameters.Add("@task_id", SqliteType.Integer);
                    moveCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
                    moveCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
                    pNow.Value = nowIso;

                    foreach ((long taskId, int targetPid) in toMove)
                    {
                        pPid.Value = targetPid;
                        pTaskId.Value = taskId;
                        reassignedCount += await moveCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }
            }

            RunRoutingPolicy effectivePolicy = RunRoutingPolicy.TryParse(normalizedJson) ?? RunRoutingPolicy.Default;
            await InsertRunEventInTxAsync(
                conn,
                tx,
                runId,
                currentRun.TenantId,
                "run.routing_updated",
                JsonSerializer.SerializeToUtf8Bytes(new
                {
                    runId = runId.Value.ToString(CultureInfo.InvariantCulture),
                    strategy = effectivePolicy.Strategy,
                    targetZones = effectivePolicy.TargetZones,
                    targetWorkerIds = effectivePolicy.TargetWorkerIds,
                    reassignedTaskCount = reassignedCount,
                    eligiblePartitions,
                }),
                nowIso,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);

            RunRecord updatedRun = currentRun with
            {
                RoutingPolicyJson = normalizedJson,
                UpdatedAtUtc = now,
            };
            return new UpdateRunRoutingResult(updatedRun, reassignedCount, eligiblePartitions);
        }
        finally
        {
            _writeGate.Release();
        }
    }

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
    public async ValueTask<TenantId?> GetSubscriptionOwnerTenantAsync(
        string subscriptionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT tenant_id FROM events_subscription_ownership WHERE subscription_id = @id;";
        cmd.Parameters.AddWithValue("@id", subscriptionId.Trim());

        object? ownerObj = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return ownerObj is string owner && !string.IsNullOrWhiteSpace(owner)
            ? new TenantId(owner)
            : null;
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
    public async ValueTask<RunsCatalogPage> QueryRunsCatalogAsync(
        RunsCatalogQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ObjectDisposedException.ThrowIf(_disposed, this);

        int clampedLimit = Math.Clamp(query.Limit, 1, 200);
        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        int[]? statesFilter = NormalizeStates(query.States);
        string? spiderVersion = string.IsNullOrWhiteSpace(query.SpiderVersion) ? null : query.SpiderVersion.Trim();
        string? sourceKind = string.IsNullOrWhiteSpace(query.SourceKind) ? null : query.SourceKind.Trim();
        string? planId = string.IsNullOrWhiteSpace(query.PlanId) ? null : query.PlanId.Trim();
        DateTimeOffset? createdFrom = query.CreatedFromUtc?.ToUniversalTime();
        DateTimeOffset? createdTo = query.CreatedToUtc?.ToUniversalTime();
        DateTimeOffset asOfUtc = DateTimeOffset.UtcNow;

        string scopeHash = ComputeRunsScopeHash(
            wildcard, allowedTenants, query.TenantId, query.SpiderId, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
        (long CursorTicks, long CursorId)? cursor = DecodeKeysetCursor(query.Cursor, scopeHash);

        if (!wildcard && allowedTenants.Length == 0)
        {
            return new RunsCatalogPage([], null, false, asOfUtc, "complete");
        }

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);

        List<RunRecord> runs = [];
        await using (SqliteCommand cmd = conn.CreateCommand())
        {
            List<string> where = BuildRunsWhereClauses(
                cmd, wildcard, allowedTenants, query.TenantId, query.SpiderId, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            if (cursor.HasValue)
            {
                string cursorIso = FormatIso(new DateTimeOffset(cursor.Value.CursorTicks, TimeSpan.Zero));
                where.Add("(created_at_utc < @cursor_utc OR (created_at_utc = @cursor_utc AND run_id < @cursor_id))");
                cmd.Parameters.AddWithValue("@cursor_utc", cursorIso);
                cmd.Parameters.AddWithValue("@cursor_id", cursor.Value.CursorId);
            }

            string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
            cmd.CommandText = $"""
                SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                       state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                       discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                       started_at, terminal_at, source_kind, plan_id, routing_policy_json
                FROM runtime_run
                {whereSql}
                ORDER BY created_at_utc DESC, run_id DESC
                LIMIT @limit_plus_one;
                """;
            cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

            await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                runs.Add(ReadRunRecord(reader));
            }
        }

        bool hasMore = runs.Count > clampedLimit;
        if (hasMore)
        {
            runs.RemoveAt(runs.Count - 1);
        }

        Dictionary<long, (long Succeeded, long Dead, long Active, long Total)> countsByRun = new(runs.Count);
        if (runs.Count > 0)
        {
            Dictionary<long, RunState> runStateById = new(runs.Count);
            foreach (RunRecord r in runs)
            {
                runStateById[r.RunId.Value] = r.State;
            }

            await using SqliteCommand cntCmd = conn.CreateCommand();
            List<string> inParams = new(runs.Count);
            for (int i = 0; i < runs.Count; i++)
            {
                string pName = $"@r{i}";
                inParams.Add(pName);
                cntCmd.Parameters.AddWithValue(pName, runs[i].RunId.Value);
            }

            cntCmd.CommandText = $"""
                SELECT run_id, state, COUNT(*)
                FROM runtime_task
                WHERE run_id IN ({string.Join(", ", inParams)})
                GROUP BY run_id, state;
                """;

            await using SqliteDataReader cntReader = await cntCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await cntReader.ReadAsync(ct).ConfigureAwait(false))
            {
                long rid = cntReader.GetInt64(0);
                TaskState st = (TaskState)cntReader.GetInt32(1);
                long cnt = cntReader.GetInt64(2);
                bool runCancelled = runStateById.TryGetValue(rid, out RunState rs) && rs == RunState.Cancelled;
                countsByRun.TryGetValue(rid, out var acc);
                acc.Total += cnt;
                if (st == TaskState.Succeeded)
                {
                    acc.Succeeded += cnt;
                }
                else if (st == TaskState.Dead)
                {
                    acc.Dead += cnt;
                }
                else if (st is TaskState.Leased or TaskState.Running ||
                         (!runCancelled && st is TaskState.Blocked or TaskState.Ready or TaskState.RetryWait))
                {
                    acc.Active += cnt;
                }

                countsByRun[rid] = acc;
            }
        }

        List<RunCatalogEntry> entries = new(runs.Count);
        foreach (RunRecord r in runs)
        {
            countsByRun.TryGetValue(r.RunId.Value, out var acc);
            entries.Add(new RunCatalogEntry(
                r,
                new RunCatalogTaskCounts(acc.Succeeded, acc.Dead, acc.Active, acc.Total, asOfUtc)));
        }

        string? nextCursor = hasMore && runs.Count > 0
            ? EncodeKeysetCursor(runs[^1].CreatedAtUtc.ToUniversalTime().UtcTicks, runs[^1].RunId.Value, scopeHash)
            : null;
        return new RunsCatalogPage(entries, nextCursor, hasMore, asOfUtc, "complete");
    }

    /// <inheritdoc />
    public async ValueTask<RunsSummaryResult> QueryRunsSummaryAsync(
        RunsSummaryQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ObjectDisposedException.ThrowIf(_disposed, this);

        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        int[]? statesFilter = NormalizeStates(query.States);
        string? spiderVersion = string.IsNullOrWhiteSpace(query.SpiderVersion) ? null : query.SpiderVersion.Trim();
        string? sourceKind = string.IsNullOrWhiteSpace(query.SourceKind) ? null : query.SourceKind.Trim();
        string? planId = string.IsNullOrWhiteSpace(query.PlanId) ? null : query.PlanId.Trim();
        DateTimeOffset? createdFrom = query.CreatedFromUtc?.ToUniversalTime();
        DateTimeOffset? createdTo = query.CreatedToUtc?.ToUniversalTime();
        DateTimeOffset asOfUtc = DateTimeOffset.UtcNow;

        Dictionary<RunState, long> stateCounts = new();
        if (!wildcard && allowedTenants.Length == 0)
        {
            return new RunsSummaryResult(stateCounts, 0, 0, 0, 0, [], asOfUtc, "complete");
        }

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);

        long totalRunCount = 0;
        long activeRunCount = 0;
        await using (SqliteCommand stateCmd = conn.CreateCommand())
        {
            List<string> where = BuildRunsWhereClauses(
                stateCmd, wildcard, allowedTenants, query.TenantId, query.SpiderId, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
            stateCmd.CommandText = $"""
                SELECT state, COUNT(*)
                FROM runtime_run
                {whereSql}
                GROUP BY state;
                """;
            await using SqliteDataReader reader = await stateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                RunState st = (RunState)reader.GetInt32(0);
                long cnt = reader.GetInt64(1);
                stateCounts[st] = cnt;
                totalRunCount += cnt;
                if (st == RunState.Running)
                {
                    activeRunCount = cnt;
                }
            }
        }

        long activeSpiderCount = 0;
        long pausedOnlySpiderCount = 0;
        await using (SqliteCommand spiderAggCmd = conn.CreateCommand())
        {
            List<string> where = BuildRunsWhereClauses(
                spiderAggCmd, wildcard, allowedTenants, query.TenantId, query.SpiderId, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
            spiderAggCmd.CommandText = $"""
                WITH per_spider AS (
                    SELECT spider_id,
                           MAX(CASE WHEN state = 1 THEN 1 ELSE 0 END) AS has_running,
                           MAX(CASE WHEN state IN (2, 3) THEN 1 ELSE 0 END) AS has_paused
                    FROM runtime_run
                    {whereSql}
                    GROUP BY spider_id
                )
                SELECT
                    COALESCE(SUM(CASE WHEN has_running = 1 THEN 1 ELSE 0 END), 0),
                    COALESCE(SUM(CASE WHEN has_running = 0 AND has_paused = 1 THEN 1 ELSE 0 END), 0)
                FROM per_spider;
                """;
            await using SqliteDataReader reader = await spiderAggCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                activeSpiderCount = reader.GetInt64(0);
                pausedOnlySpiderCount = reader.GetInt64(1);
            }
        }

        List<SpiderRunSummaryEntry> spiderRollups = [];
        string[]? spiderIdsFilter = query.SpiderIds is null
            ? null
            : query.SpiderIds
                .Where(static s => !string.IsNullOrWhiteSpace(s))
                .Select(static s => s.Trim())
                .Distinct(StringComparer.Ordinal)
                .ToArray();

        if (spiderIdsFilter is null || spiderIdsFilter.Length > 0)
        {
            await using SqliteCommand rollupCmd = conn.CreateCommand();
            List<string> where = BuildRunsWhereClauses(
                rollupCmd, wildcard, allowedTenants, query.TenantId, query.SpiderId, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            if (spiderIdsFilter is not null)
            {
                List<string> sParams = new(spiderIdsFilter.Length);
                for (int i = 0; i < spiderIdsFilter.Length; i++)
                {
                    string pName = $"@sp{i}";
                    sParams.Add(pName);
                    rollupCmd.Parameters.AddWithValue(pName, spiderIdsFilter[i]);
                }

                where.Add($"spider_id IN ({string.Join(", ", sParams)})");
            }

            string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
            rollupCmd.CommandText = $"""
                WITH filtered AS (
                    SELECT spider_id, run_id, state, started_at, terminal_at, created_at_utc
                    FROM runtime_run
                    {whereSql}
                ),
                ranked AS (
                    SELECT spider_id, run_id, state,
                           ROW_NUMBER() OVER (PARTITION BY spider_id ORDER BY created_at_utc DESC, run_id DESC) AS rn
                    FROM filtered
                ),
                agg AS (
                    SELECT spider_id,
                           COUNT(*) AS total_runs,
                           SUM(CASE WHEN state = 1 THEN 1 ELSE 0 END) AS active_runs,
                           SUM(CASE WHEN state IN (2, 3) THEN 1 ELSE 0 END) AS paused_runs,
                           MAX(started_at) AS last_started_at,
                           MAX(CASE WHEN state = 6 THEN terminal_at ELSE NULL END) AS last_succeeded_at
                    FROM filtered
                    GROUP BY spider_id
                )
                SELECT a.spider_id, a.total_runs, a.active_runs, a.paused_runs,
                       a.last_started_at, a.last_succeeded_at, r.state, r.run_id
                FROM agg a
                LEFT JOIN ranked r ON r.spider_id = a.spider_id AND r.rn = 1
                ORDER BY a.spider_id ASC;
                """;

            await using SqliteDataReader reader = await rollupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                spiderRollups.Add(new SpiderRunSummaryEntry(
                    reader.GetString(0),
                    reader.GetInt64(1),
                    reader.GetInt64(2),
                    reader.GetInt64(3),
                    reader.IsDBNull(4) ? null : ParseIso(reader.GetString(4)),
                    reader.IsDBNull(5) ? null : ParseIso(reader.GetString(5)),
                    reader.IsDBNull(6) ? null : (RunState)reader.GetInt32(6),
                    reader.IsDBNull(7) ? null : new RunId(reader.GetInt64(7))));
            }
        }

        return new RunsSummaryResult(
            stateCounts,
            totalRunCount,
            activeRunCount,
            activeSpiderCount,
            pausedOnlySpiderCount,
            spiderRollups,
            asOfUtc,
            "complete");
    }

    /// <inheritdoc />
    public async ValueTask<FailuresCatalogPage> QueryFailuresAsync(
        FailuresCatalogQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ObjectDisposedException.ThrowIf(_disposed, this);

        int clampedLimit = Math.Clamp(query.Limit, 1, 200);
        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        string? businessKey = string.IsNullOrWhiteSpace(query.BusinessKey) ? null : query.BusinessKey.Trim();
        string? eventKind = string.IsNullOrWhiteSpace(query.EventKind) ? null : query.EventKind.Trim();
        DateTimeOffset? fromUtc = query.FromUtc?.ToUniversalTime();
        DateTimeOffset? toUtc = query.ToUtc?.ToUniversalTime();
        DateTimeOffset asOfUtc = DateTimeOffset.UtcNow;

        string scopeHash = ComputeFailuresScopeHash(
            query.Mode, wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, eventKind, fromUtc, toUtc);
        (long CursorTicks, long CursorId)? cursor = DecodeKeysetCursor(query.Cursor, scopeHash);

        if (!wildcard && allowedTenants.Length == 0)
        {
            FailuresCountSummary? emptySummary = query.IncludeSummary ? new FailuresCountSummary(0, 0, 0) : null;
            return new FailuresCatalogPage(query.Mode, [], null, false, asOfUtc, null, emptySummary, "complete");
        }

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);

        if (query.Mode == FailureQueryMode.Current)
        {
            List<FailureCatalogEntry> items = [];
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                List<string> where = BuildFailureWhereClauses(
                    cmd, "r", "t", "t.updated_at_utc", wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                where.Add("t.state = @dead");
                cmd.Parameters.AddWithValue("@dead", (int)TaskState.Dead);
                if (cursor.HasValue)
                {
                    string cursorIso = FormatIso(new DateTimeOffset(cursor.Value.CursorTicks, TimeSpan.Zero));
                    where.Add("(t.updated_at_utc < @cursor_utc OR (t.updated_at_utc = @cursor_utc AND t.task_id < @cursor_id))");
                    cmd.Parameters.AddWithValue("@cursor_utc", cursorIso);
                    cmd.Parameters.AddWithValue("@cursor_id", cursor.Value.CursorId);
                }

                cmd.CommandText = $"""
                    SELECT r.tenant_id, t.run_id, r.spider_id, r.spider_version, t.task_id, t.lease_epoch,
                           a.worker_id, a.worker_incarnation, t.business_key,
                           t.last_error_category, t.last_error_message, t.updated_at_utc
                    FROM runtime_task t
                    INNER JOIN runtime_run r ON r.run_id = t.run_id
                    LEFT JOIN runtime_attempt a ON a.task_id = t.task_id AND a.lease_epoch = t.lease_epoch
                    WHERE {string.Join(" AND ", where)}
                    ORDER BY t.updated_at_utc DESC, t.task_id DESC
                    LIMIT @limit_plus_one;
                    """;
                cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    items.Add(new FailureCatalogEntry(
                        FailureEventId: null,
                        EventKind: "CurrentDead",
                        new TenantId(reader.GetString(0)),
                        new RunId(reader.GetInt64(1)),
                        new SpiderId(reader.GetString(2)),
                        reader.GetString(3),
                        new GlobalTaskId(reader.GetInt64(4)),
                        new AttemptEpoch(reader.GetInt64(5)),
                        reader.IsDBNull(6) ? null : reader.GetString(6),
                        reader.IsDBNull(7) ? null : reader.GetInt64(7),
                        reader.IsDBNull(8) ? null : reader.GetString(8),
                        reader.IsDBNull(9) ? null : reader.GetString(9),
                        reader.IsDBNull(10) ? null : reader.GetString(10),
                        ParseIso(reader.GetString(11)).ToUniversalTime(),
                        TaskState.Dead));
                }
            }

            bool hasMore = items.Count > clampedLimit;
            if (hasMore)
            {
                items.RemoveAt(items.Count - 1);
            }

            FailuresCountSummary? summary = null;
            if (query.IncludeSummary)
            {
                await using SqliteCommand sumCmd = conn.CreateCommand();
                List<string> where = BuildFailureWhereClauses(
                    sumCmd, "r", "t", "t.updated_at_utc", wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                where.Add("t.state = @dead");
                sumCmd.Parameters.AddWithValue("@dead", (int)TaskState.Dead);
                sumCmd.CommandText = $"""
                    SELECT COUNT(*)
                    FROM runtime_task t
                    INNER JOIN runtime_run r ON r.run_id = t.run_id
                    WHERE {string.Join(" AND ", where)};
                    """;
                long total = Convert.ToInt64(await sumCmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
                summary = new FailuresCountSummary(total, 0, total);
            }

            string? nextCursor = hasMore && items.Count > 0
                ? EncodeKeysetCursor(items[^1].OccurredAtUtc.UtcTicks, items[^1].TaskId.Value, scopeHash)
                : null;
            return new FailuresCatalogPage(query.Mode, items, nextCursor, hasMore, asOfUtc, CoverageFromUtc: null, summary, "complete");
        }
        else
        {
            DateTimeOffset? coverageFromUtc = null;
            await using (SqliteCommand covCmd = conn.CreateCommand())
            {
                covCmd.CommandText = "SELECT applied_at_utc FROM runtime_schema_migrations WHERE version = 11;";
                object? scalar = await covCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (scalar is string iso && !string.IsNullOrWhiteSpace(iso))
                {
                    coverageFromUtc = ParseIso(iso).ToUniversalTime();
                }
            }

            List<FailureCatalogEntry> items = [];
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                List<string> where = BuildFailureWhereClauses(
                    cmd, "e", "e", "e.occurred_at", wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                if (eventKind is not null)
                {
                    where.Add("e.event_kind = @event_kind");
                    cmd.Parameters.AddWithValue("@event_kind", eventKind);
                }

                if (cursor.HasValue)
                {
                    string cursorIso = FormatIso(new DateTimeOffset(cursor.Value.CursorTicks, TimeSpan.Zero));
                    where.Add("(e.occurred_at < @cursor_utc OR (e.occurred_at = @cursor_utc AND e.failure_event_id < @cursor_id))");
                    cmd.Parameters.AddWithValue("@cursor_utc", cursorIso);
                    cmd.Parameters.AddWithValue("@cursor_id", cursor.Value.CursorId);
                }

                string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
                cmd.CommandText = $"""
                    SELECT e.failure_event_id, e.event_kind, e.tenant_id, e.run_id, e.spider_id, e.spider_version,
                           e.task_id, e.attempt_epoch, e.worker_id, e.worker_incarnation, e.business_key,
                           e.error_category, e.error_message, e.occurred_at, t.state
                    FROM runtime_task_failure_event e
                    LEFT JOIN runtime_task t ON t.task_id = e.task_id
                    {whereSql}
                    ORDER BY e.occurred_at DESC, e.failure_event_id DESC
                    LIMIT @limit_plus_one;
                    """;
                cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    items.Add(new FailureCatalogEntry(
                        reader.GetInt64(0),
                        reader.GetString(1),
                        new TenantId(reader.GetString(2)),
                        new RunId(reader.GetInt64(3)),
                        new SpiderId(reader.GetString(4)),
                        reader.GetString(5),
                        new GlobalTaskId(reader.GetInt64(6)),
                        new AttemptEpoch(reader.GetInt64(7)),
                        reader.IsDBNull(8) ? null : reader.GetString(8),
                        reader.IsDBNull(9) ? null : reader.GetInt64(9),
                        reader.IsDBNull(10) ? null : reader.GetString(10),
                        reader.IsDBNull(11) ? null : reader.GetString(11),
                        reader.IsDBNull(12) ? null : reader.GetString(12),
                        ParseIso(reader.GetString(13)).ToUniversalTime(),
                        reader.IsDBNull(14) ? null : (TaskState)reader.GetInt32(14)));
                }
            }

            bool hasMore = items.Count > clampedLimit;
            if (hasMore)
            {
                items.RemoveAt(items.Count - 1);
            }

            FailuresCountSummary? summary = null;
            if (query.IncludeSummary)
            {
                await using SqliteCommand sumCmd = conn.CreateCommand();
                List<string> where = BuildFailureWhereClauses(
                    sumCmd, "e", "e", "e.occurred_at", wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                if (eventKind is not null)
                {
                    where.Add("e.event_kind = @event_kind");
                    sumCmd.Parameters.AddWithValue("@event_kind", eventKind);
                }

                string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
                sumCmd.CommandText = $"""
                    SELECT COUNT(*),
                           COALESCE(SUM(CASE WHEN e.event_kind = 'AttemptFailed' THEN 1 ELSE 0 END), 0),
                           COALESCE(SUM(CASE WHEN e.event_kind = 'EnteredDead' THEN 1 ELSE 0 END), 0)
                    FROM runtime_task_failure_event e
                    {whereSql};
                    """;
                await using SqliteDataReader reader = await sumCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    summary = new FailuresCountSummary(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
                }
            }

            string? nextCursor = hasMore && items.Count > 0
                ? EncodeKeysetCursor(items[^1].OccurredAtUtc.UtcTicks, items[^1].FailureEventId!.Value, scopeHash)
                : null;
            return new FailuresCatalogPage(query.Mode, items, nextCursor, hasMore, asOfUtc, coverageFromUtc, summary, "complete");
        }
    }

    private static List<string> BuildRunsWhereClauses(
        SqliteCommand cmd,
        bool wildcard,
        string[] allowedTenants,
        TenantId? tenantId,
        SpiderId? spiderId,
        string? spiderVersion,
        int[]? statesFilter,
        string? sourceKind,
        string? planId,
        DateTimeOffset? createdFrom,
        DateTimeOffset? createdTo)
    {
        List<string> where = [];
        if (!wildcard)
        {
            List<string> tenantParams = new(allowedTenants.Length);
            for (int i = 0; i < allowedTenants.Length; i++)
            {
                string pName = $"@at{i}";
                tenantParams.Add(pName);
                cmd.Parameters.AddWithValue(pName, allowedTenants[i]);
            }

            where.Add($"tenant_id IN ({string.Join(", ", tenantParams)})");
        }

        if (tenantId.HasValue)
        {
            where.Add("tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value.Value);
        }

        if (spiderId.HasValue)
        {
            where.Add("spider_id = @spider_id");
            cmd.Parameters.AddWithValue("@spider_id", spiderId.Value.Value);
        }

        if (spiderVersion is not null)
        {
            where.Add("spider_version = @spider_version");
            cmd.Parameters.AddWithValue("@spider_version", spiderVersion);
        }

        if (statesFilter is not null)
        {
            List<string> stParams = new(statesFilter.Length);
            for (int i = 0; i < statesFilter.Length; i++)
            {
                string pName = $"@st{i}";
                stParams.Add(pName);
                cmd.Parameters.AddWithValue(pName, statesFilter[i]);
            }

            where.Add($"state IN ({string.Join(", ", stParams)})");
        }

        if (sourceKind is not null)
        {
            where.Add("source_kind = @source_kind");
            cmd.Parameters.AddWithValue("@source_kind", sourceKind);
        }

        if (planId is not null)
        {
            where.Add("plan_id = @plan_id");
            cmd.Parameters.AddWithValue("@plan_id", planId);
        }

        if (createdFrom.HasValue)
        {
            where.Add("created_at_utc >= @from_utc");
            cmd.Parameters.AddWithValue("@from_utc", FormatIso(createdFrom.Value));
        }

        if (createdTo.HasValue)
        {
            where.Add("created_at_utc < @to_utc");
            cmd.Parameters.AddWithValue("@to_utc", FormatIso(createdTo.Value));
        }

        return where;
    }

    private static List<string> BuildFailureWhereClauses(
        SqliteCommand cmd,
        string runAlias,
        string taskAlias,
        string timeColumn,
        bool wildcard,
        string[] allowedTenants,
        TenantId? tenantId,
        RunId? runId,
        SpiderId? spiderId,
        string? businessKey,
        DateTimeOffset? fromUtc,
        DateTimeOffset? toUtc)
    {
        List<string> where = [];
        if (!wildcard)
        {
            List<string> tenantParams = new(allowedTenants.Length);
            for (int i = 0; i < allowedTenants.Length; i++)
            {
                string pName = $"@at{i}";
                tenantParams.Add(pName);
                cmd.Parameters.AddWithValue(pName, allowedTenants[i]);
            }

            where.Add($"{runAlias}.tenant_id IN ({string.Join(", ", tenantParams)})");
        }

        if (tenantId.HasValue)
        {
            where.Add($"{runAlias}.tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value.Value);
        }

        if (runId.HasValue)
        {
            where.Add($"{taskAlias}.run_id = @run_id");
            cmd.Parameters.AddWithValue("@run_id", runId.Value.Value);
        }

        if (spiderId.HasValue)
        {
            where.Add($"{runAlias}.spider_id = @spider_id");
            cmd.Parameters.AddWithValue("@spider_id", spiderId.Value.Value);
        }

        if (businessKey is not null)
        {
            where.Add($"{taskAlias}.business_key = @bk");
            cmd.Parameters.AddWithValue("@bk", businessKey);
        }

        if (fromUtc.HasValue)
        {
            where.Add($"{timeColumn} >= @from_utc");
            cmd.Parameters.AddWithValue("@from_utc", FormatIso(fromUtc.Value));
        }

        if (toUtc.HasValue)
        {
            where.Add($"{timeColumn} < @to_utc");
            cmd.Parameters.AddWithValue("@to_utc", FormatIso(toUtc.Value));
        }

        return where;
    }

    private static (bool Wildcard, string[] AllowedTenants) ResolveTenantScope(IReadOnlyList<string>? allowed, TenantId? requested)
    {
        if (allowed is null || allowed.Any(static t => string.Equals(t?.Trim(), "*", StringComparison.Ordinal)))
        {
            return (true, []);
        }

        string[] normalized = allowed
            .Where(static t => !string.IsNullOrWhiteSpace(t))
            .Select(static t => t.Trim())
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToArray();

        if (requested.HasValue && !normalized.Contains(requested.Value.Value, StringComparer.Ordinal))
        {
            throw new UnauthorizedAccessException($"Caller is not authorized for tenant '{requested.Value.Value}'.");
        }

        return (false, normalized);
    }

    private static int[]? NormalizeStates(IReadOnlyList<RunState>? states) =>
        states is { Count: > 0 }
            ? states.Select(static s => (int)s).Distinct().Order().ToArray()
            : null;

    private static string ComputeRunsScopeHash(
        bool wildcard,
        string[] allowedTenants,
        TenantId? tenantId,
        SpiderId? spiderId,
        string? spiderVersion,
        int[]? states,
        string? sourceKind,
        string? planId,
        DateTimeOffset? createdFrom,
        DateTimeOffset? createdTo)
    {
        string raw = string.Join(
            '|',
            "runs",
            wildcard ? "*" : string.Join(',', allowedTenants),
            tenantId?.Value ?? string.Empty,
            spiderId?.Value ?? string.Empty,
            spiderVersion ?? string.Empty,
            states is null ? string.Empty : string.Join(',', states),
            sourceKind ?? string.Empty,
            planId ?? string.Empty,
            createdFrom?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? string.Empty,
            createdTo?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(raw)));
    }

    private static string ComputeFailuresScopeHash(
        FailureQueryMode mode,
        bool wildcard,
        string[] allowedTenants,
        TenantId? tenantId,
        RunId? runId,
        SpiderId? spiderId,
        string? businessKey,
        string? eventKind,
        DateTimeOffset? fromUtc,
        DateTimeOffset? toUtc)
    {
        string raw = string.Join(
            '|',
            "failures",
            ((int)mode).ToString(CultureInfo.InvariantCulture),
            wildcard ? "*" : string.Join(',', allowedTenants),
            tenantId?.Value ?? string.Empty,
            runId?.Value.ToString(CultureInfo.InvariantCulture) ?? string.Empty,
            spiderId?.Value ?? string.Empty,
            businessKey ?? string.Empty,
            eventKind ?? string.Empty,
            fromUtc?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? string.Empty,
            toUtc?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(raw)));
    }

    private static string EncodeKeysetCursor(long utcTicks, long id, string scopeHash)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(new KeysetCursorPayload(utcTicks, id, scopeHash));
        return Convert.ToBase64String(json).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static (long CursorTicks, long CursorId)? DecodeKeysetCursor(string? cursor, string expectedScopeHash)
    {
        if (string.IsNullOrWhiteSpace(cursor))
        {
            return null;
        }

        try
        {
            string b64 = cursor.Trim().Replace('-', '+').Replace('_', '/');
            int pad = b64.Length % 4;
            if (pad > 0)
            {
                b64 += new string('=', 4 - pad);
            }

            KeysetCursorPayload? payload = JsonSerializer.Deserialize<KeysetCursorPayload>(Convert.FromBase64String(b64));
            if (payload is null || !string.Equals(payload.H, expectedScopeHash, StringComparison.Ordinal))
            {
                throw new ArgumentException("Cursor does not match the current query scope and filters.", nameof(cursor));
            }

            return (payload.T, payload.I);
        }
        catch (FormatException ex)
        {
            throw new ArgumentException("Cursor format is invalid.", nameof(cursor), ex);
        }
        catch (JsonException ex)
        {
            throw new ArgumentException("Cursor payload is invalid.", nameof(cursor), ex);
        }
    }

    private sealed record KeysetCursorPayload(long T, long I, string H);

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
                   discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                   started_at, terminal_at, source_kind, plan_id, routing_policy_json
            FROM runtime_run
            WHERE run_id = @run_id;
            """;
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return ReadRunRecord(reader);
    }

    private static async ValueTask<(long DiscoveredCount, long DuplicateCount)> InsertInitialRunTasksInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        int partitionCount,
        DateTimeOffset now,
        string nowIso,
        CancellationToken ct,
        IReadOnlyList<int>? eligiblePartitions = null)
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

                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, effectiveFingerprint, partitionCount, now, nowIso, ct, eligiblePartitions)
                    .ConfigureAwait(false);
            }
            else
            {
                long taskId = await AllocateSingleIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);
                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, item.DedupKey.Fingerprint, partitionCount, now, nowIso, ct, eligiblePartitions)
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
        CancellationToken ct,
        IReadOnlyList<int>? eligiblePartitions = null)
    {
        int partitionId = eligiblePartitions is { Count: > 0 }
            ? eligiblePartitions[(int)((ulong)fingerprint % (uint)eligiblePartitions.Count)]
            : partitionCount <= 1 ? 0 : (int)((ulong)fingerprint % (uint)partitionCount);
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

    /// <inheritdoc />
    public async ValueTask<WaitAgeHistogramSnapshot> QueryWaitAgeHistogramAsync(
        WaitAgeHistogramQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        DateTimeOffset asOfUtc = DateTimeOffset.UtcNow;

        if (!wildcard && allowedTenants.Length == 0)
        {
            return new WaitAgeHistogramSnapshot(query.RunId, asOfUtc, 0, 0, 0, null, BuildWaitAgeBuckets(null));
        }

        long nowMs = asOfUtc.ToUnixTimeMilliseconds();
        string nowIso = FormatIso(asOfUtc);

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();

        List<string> where =
        [
            "t.state IN (@ready, @retry_wait)",
            "r.state <> @cancelled_run",
        ];
        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
        cmd.Parameters.AddWithValue("@cancelled_run", (int)RunState.Cancelled);
        cmd.Parameters.AddWithValue("@now_ms", nowMs);
        cmd.Parameters.AddWithValue("@now_iso", nowIso);

        if (!wildcard)
        {
            string[] tenantParams = new string[allowedTenants.Length];
            for (int i = 0; i < allowedTenants.Length; i++)
            {
                string pName = $"@at_{i.ToString(CultureInfo.InvariantCulture)}";
                tenantParams[i] = pName;
                cmd.Parameters.AddWithValue(pName, allowedTenants[i]);
            }

            where.Add($"r.tenant_id IN ({string.Join(", ", tenantParams)})");
        }

        if (query.TenantId.HasValue)
        {
            where.Add("r.tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", query.TenantId.Value.Value);
        }

        if (query.RunId.HasValue)
        {
            where.Add("t.run_id = @run_id");
            cmd.Parameters.AddWithValue("@run_id", query.RunId.Value.Value);
        }

        cmd.CommandText = $"""
            WITH waiting AS (
                SELECT t.state,
                       CASE
                           WHEN t.state = @ready THEN MAX(0.0, CAST(@now_ms - t.available_at_unix_ms AS REAL))
                           ELSE MAX(0.0, MAX(CAST(@now_ms - t.available_at_unix_ms AS REAL), (julianday(@now_iso) - julianday(t.updated_at_utc)) * 86400000.0))
                       END AS age_ms
                FROM runtime_task t
                INNER JOIN runtime_run r ON r.run_id = t.run_id
                WHERE {string.Join(" AND ", where)}
            ),
            bucketed AS (
                SELECT state,
                       age_ms,
                       CASE
                           WHEN age_ms < 1000.0 THEN 0
                           WHEN age_ms < 5000.0 THEN 1
                           WHEN age_ms < 30000.0 THEN 2
                           WHEN age_ms < 120000.0 THEN 3
                           WHEN age_ms < 600000.0 THEN 4
                           ELSE 5
                       END AS bucket_idx
                FROM waiting
            )
            SELECT bucket_idx,
                   COUNT(*) AS total_cnt,
                   SUM(CASE WHEN state = @ready THEN 1 ELSE 0 END) AS ready_cnt,
                   SUM(CASE WHEN state = @retry_wait THEN 1 ELSE 0 END) AS retry_cnt,
                   MAX(age_ms) AS max_age_ms
            FROM bucketed
            GROUP BY bucket_idx
            ORDER BY bucket_idx ASC;
            """;

        Dictionary<int, (long Total, long Ready, long Retry)> countsByBucket = new();
        long totalWaiting = 0;
        long totalReady = 0;
        long totalRetry = 0;
        double? oldestMs = null;

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            int idx = reader.GetInt32(0);
            long total = reader.GetInt64(1);
            long ready = reader.GetInt64(2);
            long retry = reader.GetInt64(3);
            double maxAge = reader.IsDBNull(4) ? 0.0 : reader.GetDouble(4);

            countsByBucket[idx] = (total, ready, retry);
            totalWaiting += total;
            totalReady += ready;
            totalRetry += retry;
            if (!oldestMs.HasValue || maxAge > oldestMs.Value)
            {
                oldestMs = maxAge;
            }
        }

        return new WaitAgeHistogramSnapshot(
            query.RunId,
            asOfUtc,
            totalWaiting,
            totalReady,
            totalRetry,
            totalWaiting > 0 ? oldestMs : null,
            BuildWaitAgeBuckets(countsByBucket));
    }

    /// <inheritdoc />
    public async ValueTask<OutputsSummarySnapshot> QueryOutputsSummaryAsync(
        OutputsSummaryQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        DateTimeOffset asOfUtc = DateTimeOffset.UtcNow;

        if (!wildcard && allowedTenants.Length == 0)
        {
            return new OutputsSummarySnapshot(query.RunId, asOfUtc, 0, 0, [], 0, 0, 0, 0, 0, []);
        }

        string? fromIso = query.FromUtc.HasValue ? FormatIso(query.FromUtc.Value) : null;
        string? toIso = query.ToUtc.HasValue ? FormatIso(query.ToUtc.Value) : null;

        await using SqliteConnection conn = await OpenConnectionAsync(ct).ConfigureAwait(false);

        List<OutputSchemaSummary> bySchema = [];
        long validRecordCount = 0;
        long totalJsonBytes = 0;

        await using (SqliteCommand resCmd = conn.CreateCommand())
        {
            List<string> where = ["1 = 1"];
            if (!wildcard)
            {
                string[] tenantParams = new string[allowedTenants.Length];
                for (int i = 0; i < allowedTenants.Length; i++)
                {
                    string pName = $"@at_{i.ToString(CultureInfo.InvariantCulture)}";
                    tenantParams[i] = pName;
                    resCmd.Parameters.AddWithValue(pName, allowedTenants[i]);
                }

                where.Add($"r.tenant_id IN ({string.Join(", ", tenantParams)})");
            }

            if (query.TenantId.HasValue)
            {
                where.Add("r.tenant_id = @tenant_id");
                resCmd.Parameters.AddWithValue("@tenant_id", query.TenantId.Value.Value);
            }

            if (query.RunId.HasValue)
            {
                where.Add("res.run_id = @run_id");
                resCmd.Parameters.AddWithValue("@run_id", query.RunId.Value.Value);
            }

            if (query.SpiderId.HasValue)
            {
                where.Add("r.spider_id = @spider_id");
                resCmd.Parameters.AddWithValue("@spider_id", query.SpiderId.Value.Value);
            }

            if (fromIso is not null)
            {
                where.Add("res.created_at_utc >= @from_iso");
                resCmd.Parameters.AddWithValue("@from_iso", fromIso);
            }

            if (toIso is not null)
            {
                where.Add("res.created_at_utc <= @to_iso");
                resCmd.Parameters.AddWithValue("@to_iso", toIso);
            }

            resCmd.CommandText = $"""
                SELECT res.schema_id,
                       COUNT(*) AS record_count,
                       COALESCE(SUM(length(res.payload_json)), 0) AS total_json_bytes
                FROM runtime_result res
                INNER JOIN runtime_run r ON r.run_id = res.run_id
                WHERE {string.Join(" AND ", where)}
                GROUP BY res.schema_id
                ORDER BY record_count DESC, res.schema_id ASC;
                """;

            await using SqliteDataReader reader = await resCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string schemaId = reader.GetString(0);
                long count = reader.GetInt64(1);
                long bytes = reader.GetInt64(2);
                validRecordCount += count;
                totalJsonBytes += bytes;
                bySchema.Add(new OutputSchemaSummary(schemaId, count, bytes));
            }
        }

        List<OutputContentTypeSummary> byContentType = [];
        long fileRefCount = 0;
        long distinctObjectCount = 0;
        long totalLogicalBytes = 0;
        long deduplicatedPhysicalBytes = 0;

        await using (SqliteCommand assetCmd = conn.CreateCommand())
        {
            List<string> where = ["1 = 1"];
            if (!wildcard)
            {
                string[] tenantParams = new string[allowedTenants.Length];
                for (int i = 0; i < allowedTenants.Length; i++)
                {
                    string pName = $"@at_{i.ToString(CultureInfo.InvariantCulture)}";
                    tenantParams[i] = pName;
                    assetCmd.Parameters.AddWithValue(pName, allowedTenants[i]);
                }

                where.Add($"ar.tenant_id IN ({string.Join(", ", tenantParams)})");
            }

            if (query.TenantId.HasValue)
            {
                where.Add("ar.tenant_id = @tenant_id");
                assetCmd.Parameters.AddWithValue("@tenant_id", query.TenantId.Value.Value);
            }

            if (query.RunId.HasValue)
            {
                where.Add("ar.run_id = @run_id");
                assetCmd.Parameters.AddWithValue("@run_id", query.RunId.Value.Value);
            }

            if (query.SpiderId.HasValue)
            {
                where.Add("r.spider_id = @spider_id");
                assetCmd.Parameters.AddWithValue("@spider_id", query.SpiderId.Value.Value);
            }

            if (fromIso is not null)
            {
                where.Add("ar.created_at_utc >= @from_iso");
                assetCmd.Parameters.AddWithValue("@from_iso", fromIso);
            }

            if (toIso is not null)
            {
                where.Add("ar.created_at_utc <= @to_iso");
                assetCmd.Parameters.AddWithValue("@to_iso", toIso);
            }

            assetCmd.CommandText = $"""
                WITH matched_refs AS (
                    SELECT ar.reference_id,
                           ar.tenant_id,
                           ar.sha256_digest,
                           ao.length_bytes,
                           COALESCE(NULLIF(ao.content_type, ''), 'application/octet-stream') AS content_type
                    FROM assets_reference ar
                    INNER JOIN assets_object ao
                      ON ao.tenant_id = ar.tenant_id
                     AND ao.sha256_digest = ar.sha256_digest
                    LEFT JOIN runtime_run r ON r.run_id = ar.run_id
                    WHERE {string.Join(" AND ", where)}
                ),
                distinct_objs AS (
                    SELECT DISTINCT tenant_id, sha256_digest, length_bytes, content_type
                    FROM matched_refs
                ),
                ref_by_ct AS (
                    SELECT content_type,
                           COUNT(*) AS ref_count,
                           COALESCE(SUM(length_bytes), 0) AS logical_bytes
                    FROM matched_refs
                    GROUP BY content_type
                ),
                obj_by_ct AS (
                    SELECT content_type,
                           COUNT(*) AS obj_count,
                           COALESCE(SUM(length_bytes), 0) AS physical_bytes
                    FROM distinct_objs
                    GROUP BY content_type
                )
                SELECT r.content_type,
                       r.ref_count,
                       o.obj_count,
                       r.logical_bytes,
                       o.physical_bytes
                FROM ref_by_ct r
                INNER JOIN obj_by_ct o ON o.content_type = r.content_type
                ORDER BY r.logical_bytes DESC, r.content_type ASC;
                """;

            await using SqliteDataReader reader = await assetCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string ctName = reader.GetString(0);
                long refs = reader.GetInt64(1);
                long objs = reader.GetInt64(2);
                long logical = reader.GetInt64(3);
                long physical = reader.GetInt64(4);
                fileRefCount += refs;
                distinctObjectCount += objs;
                totalLogicalBytes += logical;
                deduplicatedPhysicalBytes += physical;
                byContentType.Add(new OutputContentTypeSummary(ctName, refs, objs, logical, physical));
            }
        }

        long dedupSavings = Math.Max(0L, totalLogicalBytes - deduplicatedPhysicalBytes);
        return new OutputsSummarySnapshot(
            query.RunId,
            asOfUtc,
            validRecordCount,
            totalJsonBytes,
            bySchema,
            fileRefCount,
            distinctObjectCount,
            totalLogicalBytes,
            deduplicatedPhysicalBytes,
            dedupSavings,
            byContentType);
    }

    private static WaitAgeBucket[] BuildWaitAgeBuckets(Dictionary<int, (long Total, long Ready, long Retry)>? counts)
    {
        (string Label, long Lower, long? Upper)[] defs =
        [
            ("<1s", 0L, 1_000L),
            ("1-5s", 1_000L, 5_000L),
            ("5-30s", 5_000L, 30_000L),
            ("30s-2m", 30_000L, 120_000L),
            ("2-10m", 120_000L, 600_000L),
            (">10m", 600_000L, null),
        ];

        WaitAgeBucket[] buckets = new WaitAgeBucket[defs.Length];
        for (int i = 0; i < defs.Length; i++)
        {
            (long Total, long Ready, long Retry) c = counts is not null && counts.TryGetValue(i, out var found)
                ? found
                : (0L, 0L, 0L);
            buckets[i] = new WaitAgeBucket(defs[i].Label, defs[i].Lower, defs[i].Upper, c.Total, c.Ready, c.Retry);
        }

        return buckets;
    }

}
