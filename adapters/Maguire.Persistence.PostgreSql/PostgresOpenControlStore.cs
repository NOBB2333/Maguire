using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL 16 implementation of <see cref="IOpenControlStore"/> (<c>ADR-0006</c>, Schema V6).
/// </summary>
public sealed class PostgresOpenControlStore : IOpenControlStore, ITenantSecretStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresOpenControlStore"/> creating an owned <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresOpenControlStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresOpenControlStore"/> wrapping an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresOpenControlStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
    }

    /// <summary>
    /// Applies idempotent Schema V6 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask CheckConnectivityAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("SELECT 1;", conn);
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Deterministic per-(tenant, idempotency_key) transactional advisory lock eliminates check-then-create races.
        await using (NpgsqlCommand lockCmd = new(
            "SELECT pg_advisory_xact_lock(hashtext(@tenant_id), hashtext(@idem_key));",
            conn,
            tx))
        {
            lockCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            lockCmd.Parameters.AddWithValue("@idem_key", idemKey);
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        InvocationRecord? existing = await ReadInvocationByIdemInTxAsync(
            conn,
            tx,
            request.TenantId,
            idemKey,
            ct).ConfigureAwait(false);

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

        await using (NpgsqlCommand runCmd = new("""
            INSERT INTO runtime.run (
                run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                discovered_count, duplicate_count, created_at, updated_at)
            VALUES (
                @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @state, NULL, 1, 1, TRUE, NULL,
                1, 0, clock_timestamp(), clock_timestamp());
            """, conn, tx))
        {
            runCmd.Parameters.AddWithValue("@run_id", runId.Value);
            runCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            runCmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
            runCmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
            runCmd.Parameters.AddWithValue("@package_id", request.SpiderVersion.PackageId);
            runCmd.Parameters.AddWithValue("@spider_version", request.SpiderVersion.Version);
            runCmd.Parameters.AddWithValue("@content_hash", request.SpiderVersion.ContentHash);
            runCmd.Parameters.AddWithValue("@state", (int)RunState.Running);
            await runCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await using (NpgsqlCommand taskCmd = new("""
            INSERT INTO runtime.task (
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at, deadline_at, lease_owner, lease_owner_incarnation,
                lease_epoch, lease_until, attempt_count, max_attempts, business_key,
                source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at, updated_at)
            VALUES (
                @task_id, @partition_id, @run_id, NULL, @task_kind, @ready, 0,
                clock_timestamp(), NULL, NULL, NULL,
                0, NULL, 0, @max_attempts, @business_key,
                @source_id, @auth_scope, NULL, @target_name, 'api.invoke',
                @spec_json, NULL, NULL, NULL, NULL, clock_timestamp(), clock_timestamp());
            """, conn, tx))
        {
            taskCmd.Parameters.AddWithValue("@task_id", rootTaskId.Value);
            taskCmd.Parameters.AddWithValue("@partition_id", partitionId);
            taskCmd.Parameters.AddWithValue("@run_id", runId.Value);
            taskCmd.Parameters.AddWithValue("@task_kind", (int)TaskKind.Operation);
            taskCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            taskCmd.Parameters.AddWithValue("@max_attempts", maxAttempts);
            taskCmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)rootSpec.BusinessKey ?? DBNull.Value });
            taskCmd.Parameters.AddWithValue("@source_id", rootSpec.SourceId);
            taskCmd.Parameters.AddWithValue("@auth_scope", rootSpec.AuthorizationScope);
            taskCmd.Parameters.AddWithValue("@target_name", rootSpec.TargetName);
            taskCmd.Parameters.AddWithValue("@spec_json", specBytes);
            await taskCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        DedupScope rootScope = new(
            request.TenantId,
            DedupScopeKind.Run,
            runId.Value.ToString(CultureInfo.InvariantCulture),
            rootSpec.SourceId,
            rootSpec.AuthorizationScope,
            rootSpec.TargetName);
        string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(rootScope);

        await using (NpgsqlCommand keyCmd = new("""
            INSERT INTO frontier.key_index (
                scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at)
            VALUES (@scope, @hi, @lo, 0, @key, @task_id, clock_timestamp())
            ON CONFLICT (scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal) DO NOTHING;
            """, conn, tx))
        {
            keyCmd.Parameters.AddWithValue("@scope", scopeKey);
            keyCmd.Parameters.AddWithValue("@hi", fpHi);
            keyCmd.Parameters.AddWithValue("@lo", fpLo);
            keyCmd.Parameters.AddWithValue("@key", specBytes);
            keyCmd.Parameters.AddWithValue("@task_id", rootTaskId.Value);
            await keyCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        DateTimeOffset createdAt;
        await using (NpgsqlCommand invCmd = new("""
            INSERT INTO runtime.invocation (
                invocation_id, tenant_id, solution_id, spider_id, operation_id,
                run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at)
            VALUES (
                @invocation_id, @tenant_id, @solution_id, @spider_id, @operation_id,
                @run_id, @root_task_id, @business_key, @idempotency_key, @sha256, clock_timestamp())
            RETURNING created_at;
            """, conn, tx))
        {
            invCmd.Parameters.AddWithValue("@invocation_id", invocationId.Value);
            invCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            invCmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
            invCmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
            invCmd.Parameters.AddWithValue("@operation_id", operationId);
            invCmd.Parameters.AddWithValue("@run_id", runId.Value);
            invCmd.Parameters.AddWithValue("@root_task_id", rootTaskId.Value);
            invCmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)rootSpec.BusinessKey ?? DBNull.Value });
            invCmd.Parameters.AddWithValue("@idempotency_key", idemKey);
            invCmd.Parameters.AddWithValue("@sha256", request.RequestBodySha256);

            await using NpgsqlDataReader reader = await invCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await reader.ReadAsync(ct).ConfigureAwait(false);
            createdAt = reader.GetFieldValue<DateTimeOffset>(0);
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
            createdAt);

        return new AtomicInvocationResult(createdRecord, CreatedNew: true);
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
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand checkCmd = new("""
            SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                   request_body_sha256, status, target_state, applied_revision, detail_json,
                   created_at, completed_at
            FROM runtime.control_operation
            WHERE tenant_id = @tenant_id
              AND operation_kind = 'run.create'
              AND target_id = 'runs'
              AND idempotency_key = @idem;
            """, conn);
        checkCmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        checkCmd.Parameters.AddWithValue("@idem", trimmedKey);

        ControlOperationRecord? existingOp = null;
        await using (NpgsqlDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        if (idemKey is not null)
        {
            await using (NpgsqlCommand lockCmd = new(
                "SELECT pg_advisory_xact_lock(hashtext(@tenant_id), hashtext(@lock_key));",
                conn,
                tx))
            {
                lockCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
                lockCmd.Parameters.AddWithValue("@lock_key", $"run.create|{idemKey}");
                await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await using NpgsqlCommand checkCmd = new("""
                SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                       request_body_sha256, status, target_state, applied_revision, detail_json,
                       created_at, completed_at
                FROM runtime.control_operation
                WHERE tenant_id = @tenant_id
                  AND operation_kind = 'run.create'
                  AND target_id = 'runs'
                  AND idempotency_key = @idem;
                """, conn, tx);
            checkCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            checkCmd.Parameters.AddWithValue("@idem", idemKey);

            ControlOperationRecord? existingOp = null;
            await using (NpgsqlDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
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
        bool initialSealed = request.SealInput && (request.InitialTasks is null || request.InitialTasks.Count == 0);
        string? runIdemColumn = idemKey is null ? null : $"{request.TenantId.Value}:{idemKey}";

        DateTimeOffset createdAt;
        DateTimeOffset updatedAt;
        await using (NpgsqlCommand runCmd = new("""
            INSERT INTO runtime.run (
                run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                discovered_count, duplicate_count, created_at, updated_at)
            VALUES (
                @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @state, NULL, 1, 1, @is_input_sealed, @idempotency_key,
                0, 0, clock_timestamp(), clock_timestamp())
            RETURNING created_at, updated_at;
            """, conn, tx))
        {
            runCmd.Parameters.AddWithValue("@run_id", runId.Value);
            runCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            runCmd.Parameters.AddWithValue("@solution_id", request.SolutionId.Value);
            runCmd.Parameters.AddWithValue("@spider_id", request.SpiderId.Value);
            runCmd.Parameters.AddWithValue("@package_id", request.SpiderVersion.PackageId);
            runCmd.Parameters.AddWithValue("@spider_version", request.SpiderVersion.Version);
            runCmd.Parameters.AddWithValue("@content_hash", request.SpiderVersion.ContentHash);
            runCmd.Parameters.AddWithValue("@state", (int)request.InitialState);
            runCmd.Parameters.AddWithValue("@is_input_sealed", initialSealed);
            runCmd.Parameters.Add(new NpgsqlParameter("@idempotency_key", NpgsqlDbType.Text) { Value = (object?)runIdemColumn ?? DBNull.Value });

            await using NpgsqlDataReader reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await reader.ReadAsync(ct).ConfigureAwait(false);
            createdAt = reader.GetFieldValue<DateTimeOffset>(0);
            updatedAt = reader.GetFieldValue<DateTimeOffset>(1);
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
                ct).ConfigureAwait(false);

            finalSealed = request.SealInput;
            await using (NpgsqlCommand updRunCmd = new("""
                UPDATE runtime.run
                SET discovered_count = @disc,
                    duplicate_count = @dup,
                    is_input_sealed = @sealed,
                    updated_at = clock_timestamp()
                WHERE run_id = @run_id
                RETURNING updated_at;
                """, conn, tx))
            {
                updRunCmd.Parameters.AddWithValue("@disc", discoveredCount);
                updRunCmd.Parameters.AddWithValue("@dup", duplicateCount);
                updRunCmd.Parameters.AddWithValue("@sealed", finalSealed);
                updRunCmd.Parameters.AddWithValue("@run_id", runId.Value);
                await using NpgsqlDataReader updReader = await updRunCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                await updReader.ReadAsync(ct).ConfigureAwait(false);
                updatedAt = updReader.GetFieldValue<DateTimeOffset>(0);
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
                    ct).ConfigureAwait(false);
            }
        }

        if (idemKey is not null)
        {
            await using NpgsqlCommand opCmd = new("""
                INSERT INTO runtime.control_operation (
                    operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                    request_body_sha256, status, target_state, applied_revision, detail_json,
                    created_at, completed_at)
                VALUES (
                    @op_id, @tenant_id, 'run.create', 'runs', @idem,
                    @sha256, @status, @target_state, @rev, '{}',
                    @created_at, clock_timestamp());
                """, conn, tx);
            opCmd.Parameters.AddWithValue("@op_id", $"run-create-{runId.Value}");
            opCmd.Parameters.AddWithValue("@tenant_id", request.TenantId.Value);
            opCmd.Parameters.AddWithValue("@idem", idemKey);
            opCmd.Parameters.AddWithValue("@sha256", request.RequestBodySha256);
            opCmd.Parameters.AddWithValue("@status", (int)ControlOperationStatus.Completed);
            opCmd.Parameters.AddWithValue("@target_state", request.InitialState.ToString());
            opCmd.Parameters.AddWithValue("@rev", runId.Value);
            opCmd.Parameters.Add(new NpgsqlParameter("@created_at", NpgsqlDbType.TimestampTz) { Value = createdAt });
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
            createdAt,
            updatedAt);

        return new AtomicRunResult(created, CreatedNew: true);
    }

    /// <inheritdoc />
    public async ValueTask<InvocationRecord> RecordInvocationAsync(
        InvocationRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        InvocationRecord? existing = await ReadInvocationByIdemInTxAsync(
            conn,
            tx,
            record.TenantId,
            record.IdempotencyKey,
            ct).ConfigureAwait(false);

        if (existing is not null)
        {
            if (!string.Equals(existing.RequestBodySha256, record.RequestBodySha256, StringComparison.Ordinal))
            {
                throw new IdempotencyConflictException(
                    record.IdempotencyKey,
                    existing.InvocationId.ToString());
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return existing;
        }

        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.invocation (
                invocation_id, tenant_id, solution_id, spider_id, operation_id,
                run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at)
            VALUES (
                @invocation_id, @tenant_id, @solution_id, @spider_id, @operation_id,
                @run_id, @root_task_id, @business_key, @idempotency_key, @sha256, @created_at)
            RETURNING created_at;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@invocation_id", record.InvocationId.Value);
        cmd.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
        cmd.Parameters.AddWithValue("@solution_id", record.SolutionId.Value);
        cmd.Parameters.AddWithValue("@spider_id", record.SpiderId.Value);
        cmd.Parameters.AddWithValue("@operation_id", record.OperationId);
        cmd.Parameters.AddWithValue("@run_id", record.RunId.Value);
        cmd.Parameters.AddWithValue("@root_task_id", record.RootTaskId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text)
        {
            Value = (object?)record.BusinessKey ?? DBNull.Value,
        });
        cmd.Parameters.AddWithValue("@idempotency_key", record.IdempotencyKey);
        cmd.Parameters.AddWithValue("@sha256", record.RequestBodySha256);
        cmd.Parameters.Add(new NpgsqlParameter("@created_at", NpgsqlDbType.TimestampTz)
        {
            Value = record.CreatedAtUtc.ToUniversalTime(),
        });

        DateTimeOffset createdAt;
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            await reader.ReadAsync(ct).ConfigureAwait(false);
            createdAt = reader.GetFieldValue<DateTimeOffset>(0);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return record with { CreatedAtUtc = createdAt };
    }

    /// <inheritdoc />
    public async ValueTask<InvocationRecord?> GetInvocationAsync(
        InvocationId invocationId,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT invocation_id, tenant_id, solution_id, spider_id, operation_id,
                   run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at
            FROM runtime.invocation
            WHERE invocation_id = @id;
            """, conn);
        cmd.Parameters.AddWithValue("@id", invocationId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapInvocation(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<InvocationRecord?> GetInvocationByIdempotencyKeyAsync(
        TenantId tenantId,
        string idempotencyKey,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        return await ReadInvocationByIdemInTxAsync(conn, tx: null, tenantId, idempotencyKey.Trim(), ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<ControlOperationRecord> UpsertControlOperationAsync(
        ControlOperationRecord record,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        if (!string.IsNullOrWhiteSpace(record.IdempotencyKey))
        {
            await using NpgsqlCommand idemCmd = new("""
                SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                       request_body_sha256, status, target_state, applied_revision, detail_json,
                       created_at, completed_at
                FROM runtime.control_operation
                WHERE tenant_id = @tenant_id
                  AND operation_kind = @kind
                  AND target_id = @target_id
                  AND idempotency_key = @idem
                FOR UPDATE;
                """, conn, tx);
            idemCmd.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
            idemCmd.Parameters.AddWithValue("@kind", record.OperationKind);
            idemCmd.Parameters.AddWithValue("@target_id", record.TargetId);
            idemCmd.Parameters.AddWithValue("@idem", record.IdempotencyKey);

            await using NpgsqlDataReader reader = await idemCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        await using NpgsqlCommand upsert = new("""
            INSERT INTO runtime.control_operation (
                operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                request_body_sha256, status, target_state, applied_revision, detail_json,
                created_at, completed_at)
            VALUES (
                @op_id, @tenant_id, @kind, @target_id, @idem,
                @sha256, @status, @target_state, @rev, @detail,
                @created_at, @completed_at)
            ON CONFLICT (operation_id) DO UPDATE SET
                status = EXCLUDED.status,
                target_state = EXCLUDED.target_state,
                applied_revision = EXCLUDED.applied_revision,
                detail_json = EXCLUDED.detail_json,
                completed_at = EXCLUDED.completed_at;
            """, conn, tx);
        upsert.Parameters.AddWithValue("@op_id", record.OperationId);
        upsert.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
        upsert.Parameters.AddWithValue("@kind", record.OperationKind);
        upsert.Parameters.AddWithValue("@target_id", record.TargetId);
        upsert.Parameters.Add(new NpgsqlParameter("@idem", NpgsqlDbType.Text) { Value = (object?)record.IdempotencyKey ?? DBNull.Value });
        upsert.Parameters.AddWithValue("@sha256", record.RequestBodySha256);
        upsert.Parameters.AddWithValue("@status", (int)record.Status);
        upsert.Parameters.AddWithValue("@target_state", record.TargetState);
        upsert.Parameters.Add(new NpgsqlParameter("@rev", NpgsqlDbType.Bigint) { Value = record.AppliedRevision.HasValue ? record.AppliedRevision.Value : DBNull.Value });
        upsert.Parameters.AddWithValue("@detail", record.DetailJson);
        upsert.Parameters.Add(new NpgsqlParameter("@created_at", NpgsqlDbType.TimestampTz) { Value = record.CreatedAtUtc.ToUniversalTime() });
        upsert.Parameters.Add(new NpgsqlParameter("@completed_at", NpgsqlDbType.TimestampTz) { Value = record.CompletedAtUtc.HasValue ? record.CompletedAtUtc.Value.ToUniversalTime() : DBNull.Value });
        await upsert.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return record;
    }

    /// <inheritdoc />
    public async ValueTask<ControlOperationRecord?> GetControlOperationAsync(
        string operationId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT operation_id, tenant_id, operation_kind, target_id, idempotency_key,
                   request_body_sha256, status, target_state, applied_revision, detail_json,
                   created_at, completed_at
            FROM runtime.control_operation
            WHERE operation_id = @op_id;
            """, conn);
        cmd.Parameters.AddWithValue("@op_id", operationId.Trim());

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.run_event (run_id, tenant_id, event_type, payload_json, occurred_at)
            VALUES (@run_id, @tenant_id, @event_type, @payload, clock_timestamp())
            RETURNING event_seq;
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@event_type", eventType.Trim());
        cmd.Parameters.AddWithValue("@payload", payloadUtf8Json.ToArray());

        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunEventRecord>> QueryRunEventsAsync(
        RunId runId,
        long afterEventSeq,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT event_seq, run_id, tenant_id, event_type, payload_json, occurred_at
            FROM runtime.run_event
            WHERE run_id = @run_id
              AND event_seq > @after_seq
            ORDER BY event_seq ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@after_seq", afterEventSeq);
        cmd.Parameters.AddWithValue("@limit", limit);

        List<RunEventRecord> events = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            events.Add(new RunEventRecord(
                reader.GetInt64(0),
                new RunId(reader.GetInt64(1)),
                new TenantId(reader.GetString(2)),
                reader.GetString(3),
                reader.GetFieldValue<byte[]>(4),
                reader.GetFieldValue<DateTimeOffset>(5)));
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT task_id, run_id, state, lease_epoch, spec_json, created_at, updated_at
            FROM runtime.task
            WHERE run_id = @run_id
              AND (@state IS NULL OR state = @state)
              AND (@bk IS NULL OR business_key = @bk)
              AND (@cursor IS NULL OR task_id > @cursor)
            ORDER BY task_id ASC
            LIMIT @limit_plus_one;
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@state", NpgsqlDbType.Integer) { Value = state.HasValue ? (int)state.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@bk", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(businessKey) ? DBNull.Value : businessKey.Trim() });
        cmd.Parameters.Add(new NpgsqlParameter("@cursor", NpgsqlDbType.Bigint) { Value = cursorTaskId.HasValue ? cursorTaskId.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<TaskQueryRecord> rows = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            rows.Add(new TaskQueryRecord(
                new GlobalTaskId(reader.GetInt64(0)),
                new RunId(reader.GetInt64(1)),
                (TaskState)reader.GetInt32(2),
                new AttemptEpoch(reader.GetInt64(3)),
                TaskSpecJsonCodec.Deserialize(reader.GetFieldValue<byte[]>(4)),
                reader.GetFieldValue<DateTimeOffset>(5),
                reader.GetFieldValue<DateTimeOffset>(6)));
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT result_id, run_id, task_id, idempotency_key, business_key, schema_id, payload_json, created_at
            FROM runtime.result
            WHERE run_id = @run_id
              AND (@bk IS NULL OR business_key = @bk)
              AND (@cursor IS NULL OR result_id > @cursor)
            ORDER BY result_id ASC
            LIMIT @limit_plus_one;
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@bk", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(businessKey) ? DBNull.Value : businessKey.Trim() });
        cmd.Parameters.Add(new NpgsqlParameter("@cursor", NpgsqlDbType.Bigint) { Value = cursorResultId.HasValue ? cursorResultId.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<CommittedResultRecord> rows = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                reader.GetFieldValue<DateTimeOffset>(7)));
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        long runIdVal;
        await using (NpgsqlCommand lookupRun = new("""
            SELECT run_id FROM runtime.task WHERE task_id = @task_id;
            """, conn, tx))
        {
            lookupRun.Parameters.AddWithValue("@task_id", taskId.Value);
            object? scalar = await lookupRun.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (scalar is null)
            {
                throw new KeyNotFoundException($"Task {taskId} does not exist.");
            }

            runIdVal = Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
        }

        string tenantId;
        RunState runState;
        await using (NpgsqlCommand lockRun = new("""
            SELECT tenant_id, state
            FROM runtime.run
            WHERE run_id = @run_id
            FOR UPDATE;
            """, conn, tx))
        {
            lockRun.Parameters.AddWithValue("@run_id", runIdVal);
            await using NpgsqlDataReader reader = await lockRun.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                throw new KeyNotFoundException($"Run {runIdVal} does not exist.");
            }

            tenantId = reader.GetString(0);
            runState = (RunState)reader.GetInt32(1);
        }

        TaskState previousState;
        long leaseEpoch;
        await using (NpgsqlCommand lockTask = new("""
            SELECT state, lease_epoch
            FROM runtime.task
            WHERE task_id = @task_id
            FOR UPDATE;
            """, conn, tx))
        {
            lockTask.Parameters.AddWithValue("@task_id", taskId.Value);
            await using NpgsqlDataReader reader = await lockTask.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                throw new KeyNotFoundException($"Task {taskId} does not exist.");
            }

            previousState = (TaskState)reader.GetInt32(0);
            leaseEpoch = reader.GetInt64(1);
        }

        if (previousState is not (TaskState.Dead or TaskState.Cancelled))
        {
            throw new InvalidStateTransitionException(
                $"Task {taskId} is in state '{previousState}'; only Dead or Cancelled tasks can be replayed.");
        }

        await using (NpgsqlCommand resetTask = new("""
            UPDATE runtime.task
            SET state = @ready,
                available_at = clock_timestamp(),
                lease_owner = NULL,
                lease_owner_incarnation = NULL,
                lease_partition_epoch = 0,
                lease_until = NULL,
                max_attempts = GREATEST(max_attempts, attempt_count + 1),
                updated_at = clock_timestamp()
            WHERE task_id = @task_id;
            """, conn, tx))
        {
            resetTask.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            resetTask.Parameters.AddWithValue("@task_id", taskId.Value);
            await resetTask.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        bool runReopened = false;
        if (runState is RunState.CompletedWithErrors or RunState.Failed)
        {
            await using NpgsqlCommand reopenRun = new("""
                UPDATE runtime.run
                SET state = @running,
                    generation = generation + 1,
                    command_revision = command_revision + 1,
                    updated_at = clock_timestamp()
                WHERE run_id = @run_id;
                """, conn, tx);
            reopenRun.Parameters.AddWithValue("@running", (int)RunState.Running);
            reopenRun.Parameters.AddWithValue("@run_id", runIdVal);
            await reopenRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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

        await using (NpgsqlCommand evCmd = new("""
            INSERT INTO runtime.run_event (run_id, tenant_id, event_type, payload_json, occurred_at)
            VALUES (@run_id, @tenant_id, 'task.replayed', @payload, clock_timestamp());
            """, conn, tx))
        {
            evCmd.Parameters.AddWithValue("@run_id", runIdVal);
            evCmd.Parameters.AddWithValue("@tenant_id", tenantId);
            evCmd.Parameters.AddWithValue("@payload", payload);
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

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<WorkerNodeRecord>> ListWorkersAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text
            FROM cluster.worker
            ORDER BY worker_id ASC;
            """, conn);

        List<WorkerNodeRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new WorkerNodeRecord(
                new WorkerId(reader.GetString(0)),
                reader.GetInt64(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                (WorkerState)reader.GetInt32(3),
                reader.GetFieldValue<DateTimeOffset>(4),
                reader.GetInt64(5),
                reader.GetString(6)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text
            FROM cluster.worker
            WHERE worker_id = @worker_id;
            """, conn);
        cmd.Parameters.AddWithValue("@worker_id", workerId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new WorkerNodeRecord(
            new WorkerId(reader.GetString(0)),
            reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            (WorkerState)reader.GetInt32(3),
            reader.GetFieldValue<DateTimeOffset>(4),
            reader.GetInt64(5),
            reader.GetString(6));
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> DrainWorkerAsync(WorkerId workerId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE cluster.worker
            SET state = @draining,
                last_seen = clock_timestamp()
            WHERE worker_id = @worker_id
            RETURNING worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text;
            """, conn);
        cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
        cmd.Parameters.AddWithValue("@worker_id", workerId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return new WorkerNodeRecord(
            new WorkerId(reader.GetString(0)),
            reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetString(2),
            (WorkerState)reader.GetInt32(3),
            reader.GetFieldValue<DateTimeOffset>(4),
            reader.GetInt64(5),
            reader.GetString(6));
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> CompleteWorkerDrainAsync(
        WorkerId workerId,
        long incarnation,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand relCmd = new("""
            UPDATE cluster.partition
            SET owner_id = NULL,
                lease_until = NULL,
                status = 'available'
            WHERE owner_id = @worker_id;
            """, conn, tx))
        {
            relCmd.Parameters.AddWithValue("@worker_id", workerId.Value);
            await relCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        WorkerNodeRecord? updated = null;
        await using (NpgsqlCommand cmd = new("""
            UPDATE cluster.worker
            SET state = @offline,
                last_seen = clock_timestamp()
            WHERE worker_id = @worker_id
              AND incarnation = @incarnation
              AND state IN (@draining, @offline)
            RETURNING worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text;
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@offline", (int)WorkerState.Offline);
            cmd.Parameters.AddWithValue("@draining", (int)WorkerState.Draining);
            cmd.Parameters.AddWithValue("@worker_id", workerId.Value);
            cmd.Parameters.AddWithValue("@incarnation", incarnation);

            await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                updated = new WorkerNodeRecord(
                    new WorkerId(reader.GetString(0)),
                    reader.GetInt64(1),
                    reader.IsDBNull(2) ? null : reader.GetString(2),
                    (WorkerState)reader.GetInt32(3),
                    reader.GetFieldValue<DateTimeOffset>(4),
                    reader.GetInt64(5),
                    reader.GetString(6));
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return updated;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at, updated_at
            FROM runtime.run
            WHERE state IN (@pausing, @cancelling)
            ORDER BY run_id ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@pausing", (int)RunState.Pausing);
        cmd.Parameters.AddWithValue("@cancelling", (int)RunState.Cancelling);

        List<RunRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at, updated_at
            FROM runtime.run
            WHERE state IN (0, 1, 2, 3, 4)
              AND run_id > @after_run_id
            ORDER BY run_id ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.AddWithValue("@after_run_id", afterRunId);
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<RunRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(ReadRunRecord(reader));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunRecord>> ListActiveRunsAsync(
        int limit = 200,
        CancellationToken ct = default)
    {
        return await ListActiveRunsKeysetAsync(afterRunId: 0, limit, ct).ConfigureAwait(false);
    }

    private static RunRecord ReadRunRecord(NpgsqlDataReader reader) =>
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
            reader.GetFieldValue<DateTimeOffset>(16));

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TriggerPlanStateRecord>> ListPlansAsync(
        TenantId? tenantId = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        int clamped = Math.Clamp(limit, 1, 500);
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at, last_fire_at, active_run_id, updated_at,
                   target_operation, input_json, source_id, authorization_scope, seal_input
            FROM runtime.plan
            WHERE (@tenant_id IS NULL OR tenant_id = @tenant_id)
            ORDER BY plan_id ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = tenantId.HasValue ? tenantId.Value.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<TriggerPlanStateRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                reader.GetBoolean(11),
                new SolutionId(reader.GetString(2)),
                spiderVersion,
                reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9),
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
                reader.GetBoolean(26));

            list.Add(new TriggerPlanStateRecord(
                spec,
                reader.IsDBNull(18) ? null : reader.GetFieldValue<DateTimeOffset>(18),
                reader.IsDBNull(19) ? null : reader.GetFieldValue<DateTimeOffset>(19),
                reader.IsDBNull(20) ? null : new RunId(reader.GetInt64(20)),
                reader.GetFieldValue<DateTimeOffset>(21)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<DeliverySubscription?> GetSubscriptionAsync(
        string subscriptionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at
            FROM events.subscription
            WHERE subscription_id = @id;
            """, conn);
        cmd.Parameters.AddWithValue("@id", subscriptionId.Trim());

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            reader.GetBoolean(6),
            reader.GetFieldValue<DateTimeOffset>(7));
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliveryAttemptRecord>> ListSubscriptionDeliveriesAsync(
        string subscriptionId,
        int limit = 100,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        int clamped = Math.Clamp(limit, 1, 500);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT delivery_id, event_id, subscription_id, attempt_number, status, next_retry_at, error_message, attempted_at
            FROM events.delivery
            WHERE subscription_id = @sub_id
            ORDER BY delivery_id DESC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.AddWithValue("@sub_id", subscriptionId.Trim());
        cmd.Parameters.AddWithValue("@limit", clamped);

        List<DeliveryAttemptRecord> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new DeliveryAttemptRecord(
                reader.GetInt64(0),
                new EventId(reader.GetInt64(1)),
                reader.GetString(2),
                reader.GetInt32(3),
                (DeliveryAttemptStatus)reader.GetInt32(4),
                reader.GetFieldValue<DateTimeOffset>(7),
                reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5),
                reader.IsDBNull(6) ? null : reader.GetString(6)));
        }

        return list;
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

    private static async ValueTask<InvocationRecord?> ReadInvocationByIdemInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        TenantId tenantId,
        string idempotencyKey,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT invocation_id, tenant_id, solution_id, spider_id, operation_id,
                   run_id, root_task_id, business_key, idempotency_key, request_body_sha256, created_at
            FROM runtime.invocation
            WHERE tenant_id = @tenant_id
              AND idempotency_key = @idem;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@idem", idempotencyKey);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapInvocation(reader) : null;
    }

    private static InvocationRecord MapInvocation(NpgsqlDataReader reader) =>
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
            reader.GetFieldValue<DateTimeOffset>(10));

    private static ControlOperationRecord MapControlOperation(NpgsqlDataReader reader) =>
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
            reader.GetFieldValue<DateTimeOffset>(10),
            reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11));

    private static async ValueTask EnsurePluginVersionActiveIfRegisteredInTxAsync(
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
            throw new PluginVersionConflictException(
                $"Plugin version '{versionId}' is in state '{(PluginLifecycleState)stateInt}' and cannot accept new Runs or Invocations.");
        }
    }

    private static async ValueTask<long> AllocateSingleIdInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string idNamespace,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.id_allocator (namespace, next_id)
            VALUES (@ns, 2)
            ON CONFLICT (namespace) DO UPDATE
                SET next_id = runtime.id_allocator.next_id + 1
            RETURNING next_id - 1;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@ns", idNamespace);
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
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

    private static async ValueTask<RunRecord?> ReadRunInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction? tx,
        RunId runId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                   discovered_count, duplicate_count, created_at, updated_at
            FROM runtime.run
            WHERE run_id = @run_id;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            reader.GetBoolean(11),
            reader.IsDBNull(12) ? null : reader.GetString(12),
            reader.GetInt64(13),
            reader.GetInt64(14),
            reader.GetFieldValue<DateTimeOffset>(15),
            reader.GetFieldValue<DateTimeOffset>(16));
    }

    private static async ValueTask<(long DiscoveredCount, long DuplicateCount)> InsertInitialRunTasksInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        int partitionCount,
        CancellationToken ct)
    {
        long dupCount = 0;
        Dictionary<(string ScopeKey, long FpHi, long FpLo), List<(byte[] Bytes, int Ordinal)>> seenBuckets = new();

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
                string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(effectiveScope);
                (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(effectiveFingerprint);
                (string ScopeKey, long FpHi, long FpLo) bKey = (scopeKey, fpHi, fpLo);

                if (!seenBuckets.TryGetValue(bKey, out List<(byte[] Bytes, int Ordinal)>? entries))
                {
                    await using (NpgsqlCommand lockCmd = new(
                        "SELECT pg_advisory_xact_lock(hashtext(@scope), @fp_lo_int);",
                        conn,
                        tx))
                    {
                        lockCmd.Parameters.AddWithValue("@scope", scopeKey);
                        lockCmd.Parameters.AddWithValue("@fp_lo_int", unchecked((int)fpLo));
                        await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }

                    entries = [];
                    await using (NpgsqlCommand qCmd = new("""
                        SELECT canonical_key, collision_ordinal
                        FROM frontier.key_index
                        WHERE scope_key = @scope AND fingerprint_hi = @hi AND fingerprint_lo = @lo
                        ORDER BY collision_ordinal ASC;
                        """, conn, tx))
                    {
                        qCmd.Parameters.AddWithValue("@scope", scopeKey);
                        qCmd.Parameters.AddWithValue("@hi", fpHi);
                        qCmd.Parameters.AddWithValue("@lo", fpLo);
                        await using NpgsqlDataReader reader = await qCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                        while (await reader.ReadAsync(ct).ConfigureAwait(false))
                        {
                            entries.Add((reader.GetFieldValue<byte[]>(0), reader.GetInt32(1)));
                        }
                    }

                    seenBuckets[bKey] = entries;
                }

                ReadOnlySpan<byte> canonicalSpan = item.DedupKey.CanonicalKeyBytes.Span;
                bool duplicate = false;
                int maxOrd = -1;
                foreach ((byte[] existingBytes, int ord) in entries)
                {
                    if (ord > maxOrd)
                    {
                        maxOrd = ord;
                    }

                    if (existingBytes.AsSpan().SequenceEqual(canonicalSpan))
                    {
                        duplicate = true;
                        break;
                    }
                }

                if (duplicate)
                {
                    dupCount++;
                    continue;
                }

                long taskId = await AllocateSingleIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);
                int nextOrd = maxOrd + 1;
                byte[] copy = item.DedupKey.CanonicalKeyBytes.ToArray();
                entries.Add((copy, nextOrd));

                await using (NpgsqlCommand idxCmd = new("""
                    INSERT INTO frontier.key_index (
                        scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at)
                    VALUES (@scope, @hi, @lo, @ord, @key, @task_id, clock_timestamp());
                    """, conn, tx))
                {
                    idxCmd.Parameters.AddWithValue("@scope", scopeKey);
                    idxCmd.Parameters.AddWithValue("@hi", fpHi);
                    idxCmd.Parameters.AddWithValue("@lo", fpLo);
                    idxCmd.Parameters.AddWithValue("@ord", nextOrd);
                    idxCmd.Parameters.AddWithValue("@key", copy);
                    idxCmd.Parameters.AddWithValue("@task_id", taskId);
                    await idxCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, effectiveFingerprint, partitionCount, ct)
                    .ConfigureAwait(false);
            }
            else
            {
                long taskId = await AllocateSingleIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);
                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, item.DedupKey.Fingerprint, partitionCount, ct)
                    .ConfigureAwait(false);
            }
        }

        return (items.Count, dupCount);
    }

    private static async ValueTask InsertSingleTaskRowInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        GlobalTaskId taskId,
        TaskSpec spec,
        UInt128 fingerprint,
        int partitionCount,
        CancellationToken ct)
    {
        int partitionId = partitionCount <= 1 ? 0 : (int)((ulong)fingerprint % (uint)partitionCount);
        DateTimeOffset availableAt = (spec.DueAtUtc ?? DateTimeOffset.UtcNow).ToUniversalTime();
        DateTimeOffset? deadlineAt = spec.DeadlineUtc?.ToUniversalTime();
        byte[] specBytes = TaskSpecJsonCodec.Serialize(spec);

        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.task (
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at, deadline_at, lease_owner, lease_owner_incarnation,
                lease_epoch, lease_until, attempt_count, max_attempts, business_key,
                source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at, updated_at)
            VALUES (
                @task_id, @partition_id, @run_id, @parent_task_id, @task_kind, @ready, @priority_bucket,
                @available_at, @deadline_at, NULL, NULL,
                0, NULL, 0, @max_attempts, @business_key,
                @source_id, @auth_scope, @session_key, @target_name, @schema_id,
                @spec_json, NULL, NULL, NULL, NULL, clock_timestamp(), clock_timestamp());
            """, conn, tx);
        cmd.Parameters.AddWithValue("@task_id", taskId.Value);
        cmd.Parameters.AddWithValue("@partition_id", partitionId);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.Add(new NpgsqlParameter("@parent_task_id", NpgsqlDbType.Bigint) { Value = (object?)spec.ParentTaskId?.Value ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@task_kind", (int)spec.Kind);
        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@priority_bucket", spec.Priority);
        cmd.Parameters.Add(new NpgsqlParameter("@available_at", NpgsqlDbType.TimestampTz) { Value = availableAt });
        cmd.Parameters.Add(new NpgsqlParameter("@deadline_at", NpgsqlDbType.TimestampTz) { Value = (object?)deadlineAt ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@max_attempts", Math.Max(1, spec.RetryPolicy.MaxAttempts));
        cmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)spec.BusinessKey ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@source_id", spec.SourceId);
        cmd.Parameters.AddWithValue("@auth_scope", spec.AuthorizationScope);
        cmd.Parameters.Add(new NpgsqlParameter("@session_key", NpgsqlDbType.Text) { Value = (object?)spec.SessionAffinityKey ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@target_name", spec.TargetName);
        cmd.Parameters.AddWithValue("@schema_id", spec.SchemaId);
        cmd.Parameters.AddWithValue("@spec_json", specBytes);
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.tenant_secret (
                tenant_id, secret_ref, key_id, nonce, tag, ciphertext, updated_at)
            VALUES (
                @tenant_id, @secret_ref, @key_id, @nonce, @tag, @ciphertext, @updated_at)
            ON CONFLICT (tenant_id, secret_ref) DO UPDATE SET
                key_id = EXCLUDED.key_id,
                nonce = EXCLUDED.nonce,
                tag = EXCLUDED.tag,
                ciphertext = EXCLUDED.ciphertext,
                updated_at = EXCLUDED.updated_at;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", record.TenantId.Value);
        cmd.Parameters.AddWithValue("@secret_ref", record.SecretRef);
        cmd.Parameters.AddWithValue("@key_id", record.KeyId);
        cmd.Parameters.AddWithValue("@nonce", record.Nonce);
        cmd.Parameters.AddWithValue("@tag", record.Tag);
        cmd.Parameters.AddWithValue("@ciphertext", record.Ciphertext);
        cmd.Parameters.Add(new NpgsqlParameter("@updated_at", NpgsqlDbType.TimestampTz) { Value = record.UpdatedAtUtc.ToUniversalTime() });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<EncryptedTenantSecretRecord?> GetEncryptedSecretAsync(
        TenantId tenantId,
        string secretRef,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(secretRef);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT tenant_id, secret_ref, key_id, nonce, tag, ciphertext, updated_at
            FROM runtime.tenant_secret
            WHERE tenant_id = @tenant_id
              AND secret_ref = @secret_ref;
            """, conn);
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        cmd.Parameters.AddWithValue("@secret_ref", secretRef);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            reader.GetFieldValue<DateTimeOffset>(6));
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
