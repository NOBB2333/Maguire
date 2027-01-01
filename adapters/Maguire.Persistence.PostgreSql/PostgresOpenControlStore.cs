using System.Collections.Concurrent;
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
    private const int HiLoBlockSize = 64;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly ConcurrentDictionary<string, LocalIdBucket> _idBuckets = new(StringComparer.Ordinal);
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

        // Pre-allocate IDs BEFORE opening the write transaction to avoid serializing on runtime.id_allocator inside the TX.
        long preallocatedInvId = await PreallocateIdAsync("invocation", ct).ConfigureAwait(false);
        long preallocatedRunId = await PreallocateIdAsync("run", ct).ConfigureAwait(false);
        long preallocatedTaskId = await PreallocateIdAsync("task", ct).ConfigureAwait(false);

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
        InvocationId invocationId = new(preallocatedInvId);
        RunId runId = new(preallocatedRunId);
        GlobalTaskId rootTaskId = new(preallocatedTaskId);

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

        await using (NpgsqlCommand runCmd = new("""
            WITH ts AS (SELECT clock_timestamp() AS now)
            INSERT INTO runtime.run (
                run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                discovered_count, duplicate_count, created_at, updated_at,
                started_at, terminal_at, source_kind, plan_id)
            SELECT
                @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @state, NULL, 1, 1, TRUE, NULL,
                1, 0, ts.now, ts.now,
                ts.now, NULL, 'Invoke', NULL
            FROM ts;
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

        if (rootSpec.DedupPolicy.Enabled)
        {
            string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(rootDedupKey.Scope);
            await using NpgsqlCommand keyCmd = new("""
                INSERT INTO frontier.key_index (
                    scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at)
                VALUES (@scope, @hi, @lo, 0, @key, @task_id, clock_timestamp())
                ON CONFLICT (scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal) DO NOTHING;
                """, conn, tx);
            keyCmd.Parameters.AddWithValue("@scope", scopeKey);
            keyCmd.Parameters.AddWithValue("@hi", fpHi);
            keyCmd.Parameters.AddWithValue("@lo", fpLo);
            keyCmd.Parameters.AddWithValue("@key", rootDedupKey.CanonicalKeyBytes.ToArray());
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

        // Pre-allocate run and initial task IDs BEFORE opening the write transaction.
        long preallocatedRunId = await PreallocateIdAsync("run", ct).ConfigureAwait(false);
        int initialTaskCount = request.InitialTasks?.Count ?? 0;
        long preallocatedTaskIdStart = initialTaskCount > 0
            ? await PreallocateIdRangeAsync("task", initialTaskCount, ct).ConfigureAwait(false)
            : 0;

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

        RunId runId = new(preallocatedRunId);
        bool initialSealed = request.SealInput && (request.InitialTasks is null || request.InitialTasks.Count == 0);
        string? runIdemColumn = idemKey is null ? null : $"{request.TenantId.Value}:{idemKey}";
        string? sourceKind = string.IsNullOrWhiteSpace(request.SourceKind) ? null : request.SourceKind.Trim();
        string? planId = string.IsNullOrWhiteSpace(request.PlanId) ? null : request.PlanId.Trim();
        string? routingPolicyJson = string.IsNullOrWhiteSpace(request.RoutingPolicyJson)
            ? null
            : RunRoutingPolicy.Normalize(RunRoutingPolicy.TryParse(request.RoutingPolicyJson)).SerializeOrNull();

        DateTimeOffset createdAt;
        DateTimeOffset updatedAt;
        DateTimeOffset? startedAt;
        await using (NpgsqlCommand runCmd = new("""
            WITH ts AS (SELECT clock_timestamp() AS now)
            INSERT INTO runtime.run (
                run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                discovered_count, duplicate_count, created_at, updated_at,
                started_at, terminal_at, source_kind, plan_id, routing_policy_json)
            SELECT
                @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @state, NULL, 1, 1, @is_input_sealed, @idempotency_key,
                0, 0, ts.now, ts.now,
                CASE WHEN @state = 1 THEN ts.now ELSE NULL END, NULL, @source_kind, @plan_id, @routing_policy_json
            FROM ts
            RETURNING created_at, updated_at, started_at;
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
            runCmd.Parameters.Add(new NpgsqlParameter("@source_kind", NpgsqlDbType.Text) { Value = (object?)sourceKind ?? DBNull.Value });
            runCmd.Parameters.Add(new NpgsqlParameter("@plan_id", NpgsqlDbType.Text) { Value = (object?)planId ?? DBNull.Value });
            runCmd.Parameters.Add(new NpgsqlParameter("@routing_policy_json", NpgsqlDbType.Text) { Value = (object?)routingPolicyJson ?? DBNull.Value });

            await using NpgsqlDataReader reader = await runCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await reader.ReadAsync(ct).ConfigureAwait(false);
            createdAt = reader.GetFieldValue<DateTimeOffset>(0);
            updatedAt = reader.GetFieldValue<DateTimeOffset>(1);
            startedAt = reader.IsDBNull(2) ? null : reader.GetFieldValue<DateTimeOffset>(2);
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
            IReadOnlyList<int>? eligiblePartitions = routingPolicyJson is null || request.PartitionCount <= 1
                ? null
                : await ResolveEligiblePartitionsInTxAsync(conn, tx, routingPolicyJson, ct).ConfigureAwait(false);
            (discoveredCount, duplicateCount) = await InsertInitialRunTasksInTxAsync(
                conn,
                tx,
                runId,
                request.InitialTasks,
                Math.Max(1, request.PartitionCount),
                preallocatedTaskIdStart,
                ct,
                eligiblePartitions).ConfigureAwait(false);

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
            updatedAt,
            startedAt,
            TerminalAtUtc: null,
            sourceKind,
            planId,
            routingPolicyJson);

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
            SELECT t.task_id,
                   t.run_id,
                   CASE
                       WHEN r.state = @run_cancelled AND t.state IN (@blocked, @ready, @retry_wait)
                           THEN @task_cancelled
                       ELSE t.state
                   END AS effective_state,
                   t.lease_epoch,
                   t.spec_json,
                   t.created_at,
                   t.updated_at
            FROM runtime.task t
            INNER JOIN runtime.run r ON r.run_id = t.run_id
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
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@run_cancelled", (int)RunState.Cancelled);
        cmd.Parameters.AddWithValue("@blocked", (int)TaskState.Blocked);
        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
        cmd.Parameters.AddWithValue("@task_cancelled", (int)TaskState.Cancelled);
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
    public async ValueTask<IReadOnlyList<TaskQueryRecord>> QueryRunRootTasksAsync(
        RunId runId,
        int limit = 5000,
        CancellationToken ct = default)
    {
        int clampedLimit = Math.Clamp(limit, 1, 10_000);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT task_id, run_id, state, lease_epoch, spec_json, created_at, updated_at
            FROM runtime.task
            WHERE run_id = @run_id
              AND parent_task_id IS NULL
            ORDER BY task_id ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);
        cmd.Parameters.AddWithValue("@limit", clampedLimit);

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

        TaskState rawPreviousState;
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

            rawPreviousState = (TaskState)reader.GetInt32(0);
            leaseEpoch = reader.GetInt64(1);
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
                    started_at = COALESCE(started_at, clock_timestamp()),
                    terminal_at = NULL,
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
            SELECT worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text,
                   activity_json::text, telemetry_updated_at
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
                reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> GetWorkerAsync(WorkerId workerId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text,
                   activity_json::text, telemetry_updated_at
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
            reader.GetString(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8));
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
            RETURNING worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text,
                      activity_json::text, telemetry_updated_at;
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
            reader.GetString(6),
            reader.IsDBNull(7) ? null : reader.GetString(7),
            reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8));
    }

    /// <inheritdoc />
    public async ValueTask<WorkerNodeRecord?> CompleteWorkerDrainAsync(
        WorkerId workerId,
        long incarnation,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Canonical global lock order: cluster.worker -> cluster.partition -> runtime.run -> runtime.task.
        WorkerNodeRecord? updated = null;
        await using (NpgsqlCommand cmd = new("""
            UPDATE cluster.worker
            SET state = @offline,
                last_seen = clock_timestamp()
            WHERE worker_id = @worker_id
              AND incarnation = @incarnation
              AND state IN (@draining, @offline)
            RETURNING worker_id, incarnation, zone, state, last_seen, telemetry_seq, plugin_versions_json::text,
                      activity_json::text, telemetry_updated_at;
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
                    reader.GetString(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    reader.IsDBNull(8) ? null : reader.GetFieldValue<DateTimeOffset>(8));
            }
        }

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

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return updated;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<RunRecord>> ListPendingBarrierRunsAsync(CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT r.run_id, r.tenant_id, r.solution_id, r.spider_id, r.package_id, r.spider_version, r.content_hash,
                   r.state, r.pause_mode, r.generation, r.command_revision, r.is_input_sealed, r.idempotency_key,
                   (r.discovered_count + COALESCE((SELECT SUM(c.discovered_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS discovered_count,
                   (r.duplicate_count + COALESCE((SELECT SUM(c.duplicate_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS duplicate_count,
                   r.created_at, r.updated_at,
                   r.started_at, r.terminal_at, r.source_kind, r.plan_id, r.routing_policy_json
            FROM runtime.run r
            WHERE r.state IN (@pausing, @cancelling)
            ORDER BY r.run_id ASC;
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
            SELECT r.run_id, r.tenant_id, r.solution_id, r.spider_id, r.package_id, r.spider_version, r.content_hash,
                   r.state, r.pause_mode, r.generation, r.command_revision, r.is_input_sealed, r.idempotency_key,
                   (r.discovered_count + COALESCE((SELECT SUM(c.discovered_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS discovered_count,
                   (r.duplicate_count + COALESCE((SELECT SUM(c.duplicate_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS duplicate_count,
                   r.created_at, r.updated_at,
                   r.started_at, r.terminal_at, r.source_kind, r.plan_id, r.routing_policy_json
            FROM runtime.run r
            WHERE r.state IN (0, 1, 2, 3, 4)
              AND r.run_id > @after_run_id
            ORDER BY r.run_id ASC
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
            reader.GetFieldValue<DateTimeOffset>(16),
            reader.IsDBNull(17) ? null : reader.GetFieldValue<DateTimeOffset>(17),
            reader.IsDBNull(18) ? null : reader.GetFieldValue<DateTimeOffset>(18),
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        // Canonical lock order: cluster.worker -> cluster.partition -> runtime.run -> runtime.task.
        IReadOnlyList<int> eligiblePartitions = normalizedJson is null
            ? Enumerable.Range(0, Math.Max(1, partitionCount)).ToArray()
            : await ResolveEligiblePartitionsInTxAsync(conn, tx, normalizedJson, ct).ConfigureAwait(false);

        RunRecord? currentRun = null;
        await using (NpgsqlCommand lockRunCmd = new("""
            SELECT r.run_id, r.tenant_id, r.solution_id, r.spider_id, r.package_id, r.spider_version, r.content_hash,
                   r.state, r.pause_mode, r.generation, r.command_revision, r.is_input_sealed, r.idempotency_key,
                   (r.discovered_count + COALESCE((SELECT SUM(c.discovered_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS discovered_count,
                   (r.duplicate_count + COALESCE((SELECT SUM(c.duplicate_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS duplicate_count,
                   r.created_at, r.updated_at,
                   r.started_at, r.terminal_at, r.source_kind, r.plan_id, r.routing_policy_json
            FROM runtime.run r
            WHERE r.run_id = @run_id
            FOR UPDATE OF r;
            """, conn, tx))
        {
            lockRunCmd.Parameters.AddWithValue("@run_id", runId.Value);
            await using NpgsqlDataReader reader = await lockRunCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                currentRun = ReadRunRecord(reader);
            }
        }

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

        DateTimeOffset updatedAt;
        await using (NpgsqlCommand updCmd = new("""
            UPDATE runtime.run
            SET routing_policy_json = @routing,
                updated_at = clock_timestamp()
            WHERE run_id = @run_id
            RETURNING updated_at;
            """, conn, tx))
        {
            updCmd.Parameters.Add(new NpgsqlParameter("@routing", NpgsqlDbType.Text) { Value = (object?)normalizedJson ?? DBNull.Value });
            updCmd.Parameters.AddWithValue("@run_id", runId.Value);
            await using NpgsqlDataReader updReader = await updCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            await updReader.ReadAsync(ct).ConfigureAwait(false);
            updatedAt = updReader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime();
        }

        int reassignedCount = 0;
        if (eligiblePartitions.Count > 0)
        {
            int[] eligibleArr = eligiblePartitions.ToArray();
            await using NpgsqlCommand remapCmd = new("""
                UPDATE runtime.task
                SET partition_id = (@eligible_pids)[1 + (mod(abs(task_id), @eligible_len))::int],
                    updated_at = clock_timestamp()
                WHERE run_id = @run_id
                  AND state IN (@ready, @retry_wait)
                  AND partition_id <> (@eligible_pids)[1 + (mod(abs(task_id), @eligible_len))::int];
                """, conn, tx);
            remapCmd.Parameters.Add(new NpgsqlParameter("@eligible_pids", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = eligibleArr });
            remapCmd.Parameters.AddWithValue("@eligible_len", eligibleArr.Length);
            remapCmd.Parameters.AddWithValue("@run_id", runId.Value);
            remapCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            remapCmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
            reassignedCount = await remapCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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
            ct).ConfigureAwait(false);

        await tx.CommitAsync(ct).ConfigureAwait(false);

        RunRecord updatedRun = currentRun with
        {
            RoutingPolicyJson = normalizedJson,
            UpdatedAtUtc = updatedAt,
        };
        return new UpdateRunRoutingResult(updatedRun, reassignedCount, eligiblePartitions);
    }

    private static async ValueTask<IReadOnlyList<int>> ResolveEligiblePartitionsInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string routingPolicyJson,
        CancellationToken ct)
    {
        RunRoutingPolicy? policy = RunRoutingPolicy.TryParse(routingPolicyJson);
        if (policy is null || policy.IsAutoBalanced)
        {
            return [];
        }

        HashSet<string> eligibleWorkerIds = new(StringComparer.Ordinal);
        await using (NpgsqlCommand wCmd = new("""
            SELECT worker_id, zone
            FROM cluster.worker
            WHERE state = @active
            ORDER BY worker_id ASC
            FOR SHARE;
            """, conn, tx))
        {
            wCmd.Parameters.AddWithValue("@active", (int)WorkerState.Active);
            await using NpgsqlDataReader reader = await wCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        await using (NpgsqlCommand pCmd = new("""
            SELECT partition_id
            FROM cluster.partition
            WHERE owner_id = ANY(@worker_ids)
              AND status = 'active'
              AND lease_until IS NOT NULL
              AND lease_until > clock_timestamp()
            ORDER BY partition_id ASC
            FOR SHARE;
            """, conn, tx))
        {
            pCmd.Parameters.Add(new NpgsqlParameter("@worker_ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = eligibleWorkerIds.ToArray() });
            await using NpgsqlDataReader reader = await pCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                partitions.Add(reader.GetInt32(0));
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
    public async ValueTask<TenantId?> GetSubscriptionOwnerTenantAsync(
        string subscriptionId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new(
            "SELECT tenant_id FROM events.subscription_ownership WHERE subscription_id = @id;",
            conn);
        cmd.Parameters.AddWithValue("@id", subscriptionId.Trim());

        object? ownerObj = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return ownerObj is string owner && !string.IsNullOrWhiteSpace(owner)
            ? new TenantId(owner)
            : null;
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        List<RunRecord> runs = [];
        await using (NpgsqlCommand cmd = new("""
            SELECT r.run_id, r.tenant_id, r.solution_id, r.spider_id, r.package_id, r.spider_version, r.content_hash,
                   r.state, r.pause_mode, r.generation, r.command_revision, r.is_input_sealed, r.idempotency_key,
                   (r.discovered_count + COALESCE((SELECT SUM(c.discovered_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS discovered_count,
                   (r.duplicate_count + COALESCE((SELECT SUM(c.duplicate_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS duplicate_count,
                   r.created_at, r.updated_at,
                   r.started_at, r.terminal_at, r.source_kind, r.plan_id, r.routing_policy_json
            FROM runtime.run r
            WHERE (@wildcard OR r.tenant_id = ANY(@allowed_tenants))
              AND (@tenant_id IS NULL OR r.tenant_id = @tenant_id)
              AND (@spider_id IS NULL OR r.spider_id = @spider_id)
              AND (@spider_version IS NULL OR r.spider_version = @spider_version)
              AND (@has_states = FALSE OR r.state = ANY(@states))
              AND (@source_kind IS NULL OR r.source_kind = @source_kind)
              AND (@plan_id IS NULL OR r.plan_id = @plan_id)
              AND (@from_utc IS NULL OR r.created_at >= @from_utc)
              AND (@to_utc IS NULL OR r.created_at < @to_utc)
              AND (@cursor_utc IS NULL OR (r.created_at < @cursor_utc OR (r.created_at = @cursor_utc AND r.run_id < @cursor_id)))
            ORDER BY r.created_at DESC, r.run_id DESC
            LIMIT @limit_plus_one;
            """, conn))
        {
            cmd.Parameters.AddWithValue("@wildcard", wildcard);
            cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
            cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = query.SpiderId.HasValue ? query.SpiderId.Value.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@spider_version", NpgsqlDbType.Text) { Value = (object?)spiderVersion ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@has_states", statesFilter is not null);
            cmd.Parameters.Add(new NpgsqlParameter("@states", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = statesFilter ?? [] });
            cmd.Parameters.Add(new NpgsqlParameter("@source_kind", NpgsqlDbType.Text) { Value = (object?)sourceKind ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@plan_id", NpgsqlDbType.Text) { Value = (object?)planId ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@from_utc", NpgsqlDbType.TimestampTz) { Value = createdFrom.HasValue ? createdFrom.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@to_utc", NpgsqlDbType.TimestampTz) { Value = createdTo.HasValue ? createdTo.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@cursor_utc", NpgsqlDbType.TimestampTz) { Value = cursor.HasValue ? new DateTimeOffset(cursor.Value.CursorTicks, TimeSpan.Zero) : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@cursor_id", NpgsqlDbType.Bigint) { Value = cursor.HasValue ? cursor.Value.CursorId : DBNull.Value });
            cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

            await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

            long[] pageRunIds = runs.Select(static r => r.RunId.Value).ToArray();
            await using NpgsqlCommand cntCmd = new("""
                SELECT run_id, state, COUNT(*)
                FROM runtime.task
                WHERE run_id = ANY(@run_ids)
                GROUP BY run_id, state;
                """, conn);
            cntCmd.Parameters.Add(new NpgsqlParameter("@run_ids", NpgsqlDbType.Array | NpgsqlDbType.Bigint) { Value = pageRunIds });

            await using NpgsqlDataReader cntReader = await cntCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        long totalRunCount = 0;
        long activeRunCount = 0;
        await using (NpgsqlCommand stateCmd = new("""
            SELECT state, COUNT(*)
            FROM runtime.run
            WHERE (@wildcard OR tenant_id = ANY(@allowed_tenants))
              AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
              AND (@spider_id IS NULL OR spider_id = @spider_id)
              AND (@spider_version IS NULL OR spider_version = @spider_version)
              AND (@has_states = FALSE OR state = ANY(@states))
              AND (@source_kind IS NULL OR source_kind = @source_kind)
              AND (@plan_id IS NULL OR plan_id = @plan_id)
              AND (@from_utc IS NULL OR created_at >= @from_utc)
              AND (@to_utc IS NULL OR created_at < @to_utc)
            GROUP BY state;
            """, conn))
        {
            BindRunsSummaryParams(stateCmd, wildcard, allowedTenants, query, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            await using NpgsqlDataReader reader = await stateCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        await using (NpgsqlCommand spiderAggCmd = new("""
            WITH per_spider AS (
                SELECT spider_id,
                       BOOL_OR(state = 1) AS has_running,
                       BOOL_OR(state IN (2, 3)) AS has_paused
                FROM runtime.run
                WHERE (@wildcard OR tenant_id = ANY(@allowed_tenants))
                  AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
                  AND (@spider_id IS NULL OR spider_id = @spider_id)
                  AND (@spider_version IS NULL OR spider_version = @spider_version)
                  AND (@has_states = FALSE OR state = ANY(@states))
                  AND (@source_kind IS NULL OR source_kind = @source_kind)
                  AND (@plan_id IS NULL OR plan_id = @plan_id)
                  AND (@from_utc IS NULL OR created_at >= @from_utc)
                  AND (@to_utc IS NULL OR created_at < @to_utc)
                GROUP BY spider_id
            )
            SELECT
                COUNT(*) FILTER (WHERE has_running),
                COUNT(*) FILTER (WHERE NOT has_running AND has_paused)
            FROM per_spider;
            """, conn))
        {
            BindRunsSummaryParams(spiderAggCmd, wildcard, allowedTenants, query, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            await using NpgsqlDataReader reader = await spiderAggCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            await using NpgsqlCommand rollupCmd = new("""
                WITH filtered AS (
                    SELECT spider_id, run_id, state, started_at, terminal_at, created_at
                    FROM runtime.run
                    WHERE (@wildcard OR tenant_id = ANY(@allowed_tenants))
                      AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
                      AND (@spider_id IS NULL OR spider_id = @spider_id)
                      AND (@spider_version IS NULL OR spider_version = @spider_version)
                      AND (@has_states = FALSE OR state = ANY(@states))
                      AND (@source_kind IS NULL OR source_kind = @source_kind)
                      AND (@plan_id IS NULL OR plan_id = @plan_id)
                      AND (@from_utc IS NULL OR created_at >= @from_utc)
                      AND (@to_utc IS NULL OR created_at < @to_utc)
                      AND (@has_spider_ids = FALSE OR spider_id = ANY(@spider_ids))
                ),
                ranked AS (
                    SELECT spider_id, run_id, state,
                           ROW_NUMBER() OVER (PARTITION BY spider_id ORDER BY created_at DESC, run_id DESC) AS rn
                    FROM filtered
                ),
                agg AS (
                    SELECT spider_id,
                           COUNT(*) AS total_runs,
                           COUNT(*) FILTER (WHERE state = 1) AS active_runs,
                           COUNT(*) FILTER (WHERE state IN (2, 3)) AS paused_runs,
                           MAX(started_at) AS last_started_at,
                           MAX(terminal_at) FILTER (WHERE state = 6) AS last_succeeded_at
                    FROM filtered
                    GROUP BY spider_id
                )
                SELECT a.spider_id, a.total_runs, a.active_runs, a.paused_runs,
                       a.last_started_at, a.last_succeeded_at, r.state, r.run_id
                FROM agg a
                LEFT JOIN ranked r ON r.spider_id = a.spider_id AND r.rn = 1
                ORDER BY a.spider_id ASC;
                """, conn);
            BindRunsSummaryParams(rollupCmd, wildcard, allowedTenants, query, spiderVersion, statesFilter, sourceKind, planId, createdFrom, createdTo);
            rollupCmd.Parameters.AddWithValue("@has_spider_ids", spiderIdsFilter is not null);
            rollupCmd.Parameters.Add(new NpgsqlParameter("@spider_ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = spiderIdsFilter ?? [] });

            await using NpgsqlDataReader reader = await rollupCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                spiderRollups.Add(new SpiderRunSummaryEntry(
                    reader.GetString(0),
                    reader.GetInt64(1),
                    reader.GetInt64(2),
                    reader.GetInt64(3),
                    reader.IsDBNull(4) ? null : reader.GetFieldValue<DateTimeOffset>(4),
                    reader.IsDBNull(5) ? null : reader.GetFieldValue<DateTimeOffset>(5),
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        if (query.Mode == FailureQueryMode.Current)
        {
            List<FailureCatalogEntry> items = [];
            await using (NpgsqlCommand cmd = new("""
                SELECT r.tenant_id, t.run_id, r.spider_id, r.spider_version, t.task_id, t.lease_epoch,
                       a.worker_id, a.worker_incarnation, t.business_key,
                       t.last_error_category, t.last_error_message, t.updated_at
                FROM runtime.task t
                INNER JOIN runtime.run r ON r.run_id = t.run_id
                LEFT JOIN runtime.attempt a ON a.task_id = t.task_id AND a.lease_epoch = t.lease_epoch
                WHERE t.state = @dead
                  AND (@wildcard OR r.tenant_id = ANY(@allowed_tenants))
                  AND (@tenant_id IS NULL OR r.tenant_id = @tenant_id)
                  AND (@run_id IS NULL OR t.run_id = @run_id)
                  AND (@spider_id IS NULL OR r.spider_id = @spider_id)
                  AND (@bk IS NULL OR t.business_key = @bk)
                  AND (@from_utc IS NULL OR t.updated_at >= @from_utc)
                  AND (@to_utc IS NULL OR t.updated_at < @to_utc)
                  AND (@cursor_utc IS NULL OR (t.updated_at < @cursor_utc OR (t.updated_at = @cursor_utc AND t.task_id < @cursor_id)))
                ORDER BY t.updated_at DESC, t.task_id DESC
                LIMIT @limit_plus_one;
                """, conn))
            {
                cmd.Parameters.AddWithValue("@dead", (int)TaskState.Dead);
                BindFailureFilterParams(cmd, wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                cmd.Parameters.Add(new NpgsqlParameter("@cursor_utc", NpgsqlDbType.TimestampTz) { Value = cursor.HasValue ? new DateTimeOffset(cursor.Value.CursorTicks, TimeSpan.Zero) : DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter("@cursor_id", NpgsqlDbType.Bigint) { Value = cursor.HasValue ? cursor.Value.CursorId : DBNull.Value });
                cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

                await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                        reader.GetFieldValue<DateTimeOffset>(11).ToUniversalTime(),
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
                await using NpgsqlCommand sumCmd = new("""
                    SELECT COUNT(*)
                    FROM runtime.task t
                    INNER JOIN runtime.run r ON r.run_id = t.run_id
                    WHERE t.state = @dead
                      AND (@wildcard OR r.tenant_id = ANY(@allowed_tenants))
                      AND (@tenant_id IS NULL OR r.tenant_id = @tenant_id)
                      AND (@run_id IS NULL OR t.run_id = @run_id)
                      AND (@spider_id IS NULL OR r.spider_id = @spider_id)
                      AND (@bk IS NULL OR t.business_key = @bk)
                      AND (@from_utc IS NULL OR t.updated_at >= @from_utc)
                      AND (@to_utc IS NULL OR t.updated_at < @to_utc);
                    """, conn);
                sumCmd.Parameters.AddWithValue("@dead", (int)TaskState.Dead);
                BindFailureFilterParams(sumCmd, wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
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
            await using (NpgsqlCommand covCmd = new(
                "SELECT applied_at FROM runtime.schema_migrations WHERE version = 11;",
                conn))
            {
                await using NpgsqlDataReader covReader = await covCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await covReader.ReadAsync(ct).ConfigureAwait(false) && !covReader.IsDBNull(0))
                {
                    coverageFromUtc = covReader.GetFieldValue<DateTimeOffset>(0).ToUniversalTime();
                }
            }

            List<FailureCatalogEntry> items = [];
            await using (NpgsqlCommand cmd = new("""
                SELECT e.failure_event_id, e.event_kind, e.tenant_id, e.run_id, e.spider_id, e.spider_version,
                       e.task_id, e.attempt_epoch, e.worker_id, e.worker_incarnation, e.business_key,
                       e.error_category, e.error_message, e.occurred_at, t.state
                FROM runtime.task_failure_event e
                LEFT JOIN runtime.task t ON t.task_id = e.task_id
                WHERE (@wildcard OR e.tenant_id = ANY(@allowed_tenants))
                  AND (@tenant_id IS NULL OR e.tenant_id = @tenant_id)
                  AND (@run_id IS NULL OR e.run_id = @run_id)
                  AND (@spider_id IS NULL OR e.spider_id = @spider_id)
                  AND (@bk IS NULL OR e.business_key = @bk)
                  AND (@event_kind IS NULL OR e.event_kind = @event_kind)
                  AND (@from_utc IS NULL OR e.occurred_at >= @from_utc)
                  AND (@to_utc IS NULL OR e.occurred_at < @to_utc)
                  AND (@cursor_utc IS NULL OR (e.occurred_at < @cursor_utc OR (e.occurred_at = @cursor_utc AND e.failure_event_id < @cursor_id)))
                ORDER BY e.occurred_at DESC, e.failure_event_id DESC
                LIMIT @limit_plus_one;
                """, conn))
            {
                BindFailureFilterParams(cmd, wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                cmd.Parameters.Add(new NpgsqlParameter("@event_kind", NpgsqlDbType.Text) { Value = (object?)eventKind ?? DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter("@cursor_utc", NpgsqlDbType.TimestampTz) { Value = cursor.HasValue ? new DateTimeOffset(cursor.Value.CursorTicks, TimeSpan.Zero) : DBNull.Value });
                cmd.Parameters.Add(new NpgsqlParameter("@cursor_id", NpgsqlDbType.Bigint) { Value = cursor.HasValue ? cursor.Value.CursorId : DBNull.Value });
                cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

                await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                        reader.GetFieldValue<DateTimeOffset>(13).ToUniversalTime(),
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
                await using NpgsqlCommand sumCmd = new("""
                    SELECT COUNT(*),
                           COUNT(*) FILTER (WHERE event_kind = 'AttemptFailed'),
                           COUNT(*) FILTER (WHERE event_kind = 'EnteredDead')
                    FROM runtime.task_failure_event e
                    WHERE (@wildcard OR e.tenant_id = ANY(@allowed_tenants))
                      AND (@tenant_id IS NULL OR e.tenant_id = @tenant_id)
                      AND (@run_id IS NULL OR e.run_id = @run_id)
                      AND (@spider_id IS NULL OR e.spider_id = @spider_id)
                      AND (@bk IS NULL OR e.business_key = @bk)
                      AND (@event_kind IS NULL OR e.event_kind = @event_kind)
                      AND (@from_utc IS NULL OR e.occurred_at >= @from_utc)
                      AND (@to_utc IS NULL OR e.occurred_at < @to_utc);
                    """, conn);
                BindFailureFilterParams(sumCmd, wildcard, allowedTenants, query.TenantId, query.RunId, query.SpiderId, businessKey, fromUtc, toUtc);
                sumCmd.Parameters.Add(new NpgsqlParameter("@event_kind", NpgsqlDbType.Text) { Value = (object?)eventKind ?? DBNull.Value });
                await using NpgsqlDataReader reader = await sumCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

    private static void BindRunsSummaryParams(
        NpgsqlCommand cmd,
        bool wildcard,
        string[] allowedTenants,
        RunsSummaryQuery query,
        string? spiderVersion,
        int[]? statesFilter,
        string? sourceKind,
        string? planId,
        DateTimeOffset? createdFrom,
        DateTimeOffset? createdTo)
    {
        cmd.Parameters.AddWithValue("@wildcard", wildcard);
        cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = query.SpiderId.HasValue ? query.SpiderId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@spider_version", NpgsqlDbType.Text) { Value = (object?)spiderVersion ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@has_states", statesFilter is not null);
        cmd.Parameters.Add(new NpgsqlParameter("@states", NpgsqlDbType.Array | NpgsqlDbType.Integer) { Value = statesFilter ?? [] });
        cmd.Parameters.Add(new NpgsqlParameter("@source_kind", NpgsqlDbType.Text) { Value = (object?)sourceKind ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@plan_id", NpgsqlDbType.Text) { Value = (object?)planId ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@from_utc", NpgsqlDbType.TimestampTz) { Value = createdFrom.HasValue ? createdFrom.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@to_utc", NpgsqlDbType.TimestampTz) { Value = createdTo.HasValue ? createdTo.Value : DBNull.Value });
    }

    private static void BindFailureFilterParams(
        NpgsqlCommand cmd,
        bool wildcard,
        string[] allowedTenants,
        TenantId? tenantId,
        RunId? runId,
        SpiderId? spiderId,
        string? businessKey,
        DateTimeOffset? fromUtc,
        DateTimeOffset? toUtc)
    {
        cmd.Parameters.AddWithValue("@wildcard", wildcard);
        cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = tenantId.HasValue ? tenantId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@run_id", NpgsqlDbType.Bigint) { Value = runId.HasValue ? runId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = spiderId.HasValue ? spiderId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@bk", NpgsqlDbType.Text) { Value = (object?)businessKey ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@from_utc", NpgsqlDbType.TimestampTz) { Value = fromUtc.HasValue ? fromUtc.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@to_utc", NpgsqlDbType.TimestampTz) { Value = toUtc.HasValue ? toUtc.Value : DBNull.Value });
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
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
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
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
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

    private ValueTask<long> PreallocateIdAsync(string idNamespace, CancellationToken ct) =>
        PreallocateIdRangeAsync(idNamespace, 1, ct);

    private async ValueTask<long> PreallocateIdRangeAsync(string idNamespace, int count, CancellationToken ct)
    {
        LocalIdBucket bucket = _idBuckets.GetOrAdd(idNamespace, static ns => new LocalIdBucket(ns));
        if (bucket.TryTakeRangeFast(count, out long fastStart))
        {
            return fastStart;
        }

        return await bucket.RefillAndTakeRangeAsync(_dataSource, count, HiLoBlockSize, ct).ConfigureAwait(false);
    }

    private sealed class LocalIdBucket(string idNamespace)
    {
        private readonly string _ns = idNamespace;
        private readonly SemaphoreSlim _gate = new(1, 1);
        private long _next;
        private long _endExclusive;

        public bool TryTakeRangeFast(int count, out long startInclusive)
        {
            while (true)
            {
                long current = Volatile.Read(ref _next);
                long limit = Volatile.Read(ref _endExclusive);
                if (current <= 0 || current + count > limit)
                {
                    startInclusive = 0;
                    return false;
                }

                if (Interlocked.CompareExchange(ref _next, current + count, current) == current)
                {
                    startInclusive = current;
                    return true;
                }
            }
        }

        public async ValueTask<long> RefillAndTakeRangeAsync(NpgsqlDataSource dataSource, int count, int blockSize, CancellationToken ct)
        {
            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (TryTakeRangeFast(count, out long fast))
                {
                    return fast;
                }

                int allocSize = Math.Max(blockSize, count);
                await using NpgsqlConnection conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
                await using NpgsqlCommand cmd = new("""
                    INSERT INTO runtime.id_allocator (namespace, next_id)
                    VALUES (@ns, 1 + @block_size)
                    ON CONFLICT (namespace) DO UPDATE
                        SET next_id = runtime.id_allocator.next_id + @block_size
                    RETURNING next_id - @block_size;
                    """, conn);
                cmd.Parameters.AddWithValue("@ns", _ns);
                cmd.Parameters.AddWithValue("@block_size", (long)allocSize);
                object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                long start = Convert.ToInt64(scalar, CultureInfo.InvariantCulture);

                if (count >= allocSize)
                {
                    return start;
                }

                Volatile.Write(ref _next, start + count);
                Volatile.Write(ref _endExclusive, start + allocSize);
                return start;
            }
            finally
            {
                _gate.Release();
            }
        }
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
            SELECT r.run_id, r.tenant_id, r.solution_id, r.spider_id, r.package_id, r.spider_version, r.content_hash,
                   r.state, r.pause_mode, r.generation, r.command_revision, r.is_input_sealed, r.idempotency_key,
                   (r.discovered_count + COALESCE((SELECT SUM(c.discovered_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS discovered_count,
                   (r.duplicate_count + COALESCE((SELECT SUM(c.duplicate_count) FROM runtime.run_partition_counters c WHERE c.run_id = r.run_id), 0))::BIGINT AS duplicate_count,
                   r.created_at, r.updated_at,
                   r.started_at, r.terminal_at, r.source_kind, r.plan_id, r.routing_policy_json
            FROM runtime.run r
            WHERE r.run_id = @run_id;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@run_id", runId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }

        return ReadRunRecord(reader);
    }

    private static async ValueTask<(long DiscoveredCount, long DuplicateCount)> InsertInitialRunTasksInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        IReadOnlyList<TaskSubmissionItem> items,
        int partitionCount,
        long preallocatedTaskIdStart,
        CancellationToken ct,
        IReadOnlyList<int>? eligiblePartitions = null)
    {
        long dupCount = 0;
        long nextTaskId = preallocatedTaskIdStart;
        Dictionary<(string ScopeKey, long FpHi, long FpLo), List<(byte[] Bytes, int Ordinal)>> seenBuckets = new();

        HashSet<string> initialLockKeySet = new(StringComparer.Ordinal);
        foreach (TaskSubmissionItem item in items)
        {
            if (!item.Task.DedupPolicy.Enabled)
            {
                continue;
            }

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
            initialLockKeySet.Add($"{scopeKey}|{fpHi.ToString(CultureInfo.InvariantCulture)}|{fpLo.ToString(CultureInfo.InvariantCulture)}");
        }

        if (initialLockKeySet.Count > 0)
        {
            await using NpgsqlCommand lockCmd = new("""
                WITH ordered AS MATERIALIZED (
                    SELECT DISTINCT hashtextextended(k, 0) AS lk
                    FROM unnest(@lock_keys) AS u(k)
                    ORDER BY lk ASC
                )
                SELECT pg_advisory_xact_lock(lk)
                FROM ordered;
                """, conn, tx);
            lockCmd.Parameters.Add(new NpgsqlParameter("@lock_keys", NpgsqlDbType.Array | NpgsqlDbType.Text)
            {
                Value = initialLockKeySet.ToArray(),
            });
            await lockCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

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

                long taskId = nextTaskId++;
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

                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, effectiveFingerprint, partitionCount, ct, eligiblePartitions)
                    .ConfigureAwait(false);
            }
            else
            {
                long taskId = nextTaskId++;
                await InsertSingleTaskRowInTxAsync(conn, tx, runId, new GlobalTaskId(taskId), item.Task, item.DedupKey.Fingerprint, partitionCount, ct, eligiblePartitions)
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
        CancellationToken ct,
        IReadOnlyList<int>? eligiblePartitions = null)
    {
        int partitionId = eligiblePartitions is { Count: > 0 }
            ? eligiblePartitions[(int)((ulong)fingerprint % (uint)eligiblePartitions.Count)]
            : partitionCount <= 1 ? 0 : (int)((ulong)fingerprint % (uint)partitionCount);
        DateTimeOffset? availableAt = spec.DueAtUtc?.ToUniversalTime();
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
                COALESCE(@available_at, clock_timestamp()), @deadline_at, NULL, NULL,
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
        cmd.Parameters.Add(new NpgsqlParameter("@available_at", NpgsqlDbType.TimestampTz) { Value = (object?)availableAt ?? DBNull.Value });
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

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            WITH waiting AS (
                SELECT t.state,
                       CASE
                           WHEN t.state = @ready THEN GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - t.available_at)) * 1000.0)
                           ELSE GREATEST(0.0, EXTRACT(EPOCH FROM (clock_timestamp() - LEAST(t.available_at, t.updated_at))) * 1000.0)
                       END AS age_ms
                FROM runtime.task t
                INNER JOIN runtime.run r ON r.run_id = t.run_id
                WHERE t.state IN (@ready, @retry_wait)
                  AND r.state <> @cancelled_run
                  AND (@wildcard OR r.tenant_id = ANY(@allowed_tenants))
                  AND (@tenant_id IS NULL OR r.tenant_id = @tenant_id)
                  AND (@run_id IS NULL OR t.run_id = @run_id)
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
                   COUNT(*) FILTER (WHERE state = @ready) AS ready_cnt,
                   COUNT(*) FILTER (WHERE state = @retry_wait) AS retry_cnt,
                   MAX(age_ms) AS max_age_ms
            FROM bucketed
            GROUP BY bucket_idx
            ORDER BY bucket_idx ASC;
            """, conn);

        cmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
        cmd.Parameters.AddWithValue("@retry_wait", (int)TaskState.RetryWait);
        cmd.Parameters.AddWithValue("@cancelled_run", (int)RunState.Cancelled);
        cmd.Parameters.AddWithValue("@wildcard", wildcard);
        cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@run_id", NpgsqlDbType.Bigint) { Value = query.RunId.HasValue ? query.RunId.Value.Value : DBNull.Value });

        Dictionary<int, (long Total, long Ready, long Retry)> countsByBucket = new();
        long totalWaiting = 0;
        long totalReady = 0;
        long totalRetry = 0;
        double? oldestMs = null;

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        DateTimeOffset? fromUtc = query.FromUtc?.ToUniversalTime();
        DateTimeOffset? toUtc = query.ToUtc?.ToUniversalTime();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);

        List<OutputSchemaSummary> bySchema = [];
        long validRecordCount = 0;
        long totalJsonBytes = 0;

        await using (NpgsqlCommand resCmd = new("""
            SELECT res.schema_id,
                   COUNT(*) AS record_count,
                   COALESCE(SUM(octet_length(res.payload_json)), 0)::BIGINT AS total_json_bytes
            FROM runtime.result res
            INNER JOIN runtime.run r ON r.run_id = res.run_id
            WHERE (@wildcard OR r.tenant_id = ANY(@allowed_tenants))
              AND (@tenant_id IS NULL OR r.tenant_id = @tenant_id)
              AND (@run_id IS NULL OR res.run_id = @run_id)
              AND (@spider_id IS NULL OR r.spider_id = @spider_id)
              AND (@from_utc IS NULL OR res.created_at >= @from_utc)
              AND (@to_utc IS NULL OR res.created_at <= @to_utc)
            GROUP BY res.schema_id
            ORDER BY record_count DESC, res.schema_id ASC;
            """, conn))
        {
            resCmd.Parameters.AddWithValue("@wildcard", wildcard);
            resCmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
            resCmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
            resCmd.Parameters.Add(new NpgsqlParameter("@run_id", NpgsqlDbType.Bigint) { Value = query.RunId.HasValue ? query.RunId.Value.Value : DBNull.Value });
            resCmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = query.SpiderId.HasValue ? query.SpiderId.Value.Value : DBNull.Value });
            resCmd.Parameters.Add(new NpgsqlParameter("@from_utc", NpgsqlDbType.TimestampTz) { Value = fromUtc.HasValue ? fromUtc.Value : DBNull.Value });
            resCmd.Parameters.Add(new NpgsqlParameter("@to_utc", NpgsqlDbType.TimestampTz) { Value = toUtc.HasValue ? toUtc.Value : DBNull.Value });

            await using NpgsqlDataReader reader = await resCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        await using (NpgsqlCommand assetCmd = new("""
            WITH matched_refs AS (
                SELECT ar.reference_id,
                       ar.tenant_id,
                       ar.sha256_digest,
                       ao.length_bytes,
                       COALESCE(NULLIF(ao.content_type, ''), 'application/octet-stream') AS content_type
                FROM assets.reference ar
                INNER JOIN assets.object ao
                  ON ao.tenant_id = ar.tenant_id
                 AND ao.sha256_digest = ar.sha256_digest
                LEFT JOIN runtime.run r ON r.run_id = ar.run_id
                WHERE (@wildcard OR ar.tenant_id = ANY(@allowed_tenants))
                  AND (@tenant_id IS NULL OR ar.tenant_id = @tenant_id)
                  AND (@run_id IS NULL OR ar.run_id = @run_id)
                  AND (@spider_id IS NULL OR r.spider_id = @spider_id)
                  AND (@from_utc IS NULL OR ar.created_at >= @from_utc)
                  AND (@to_utc IS NULL OR ar.created_at <= @to_utc)
            ),
            distinct_objs AS (
                SELECT DISTINCT tenant_id, sha256_digest, length_bytes, content_type
                FROM matched_refs
            ),
            ref_by_ct AS (
                SELECT content_type,
                       COUNT(*)::BIGINT AS ref_count,
                       COALESCE(SUM(length_bytes), 0)::BIGINT AS logical_bytes
                FROM matched_refs
                GROUP BY content_type
            ),
            obj_by_ct AS (
                SELECT content_type,
                       COUNT(*)::BIGINT AS obj_count,
                       COALESCE(SUM(length_bytes), 0)::BIGINT AS physical_bytes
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
            """, conn))
        {
            assetCmd.Parameters.AddWithValue("@wildcard", wildcard);
            assetCmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
            assetCmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
            assetCmd.Parameters.Add(new NpgsqlParameter("@run_id", NpgsqlDbType.Bigint) { Value = query.RunId.HasValue ? query.RunId.Value.Value : DBNull.Value });
            assetCmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = query.SpiderId.HasValue ? query.SpiderId.Value.Value : DBNull.Value });
            assetCmd.Parameters.Add(new NpgsqlParameter("@from_utc", NpgsqlDbType.TimestampTz) { Value = fromUtc.HasValue ? fromUtc.Value : DBNull.Value });
            assetCmd.Parameters.Add(new NpgsqlParameter("@to_utc", NpgsqlDbType.TimestampTz) { Value = toUtc.HasValue ? toUtc.Value : DBNull.Value });

            await using NpgsqlDataReader reader = await assetCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
