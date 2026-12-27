using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL 16 implementation of <see cref="ITriggerStore"/> (<c>TECHNICAL-SPEC.md</c> §8.3, <c>A09</c>, <c>P17</c>).
/// Persists <c>(plan_id, scheduled_fire_utc)</c> uniqueness, enforces <see cref="OverlapPolicy"/>, creates the <c>Run</c>
/// in <c>runtime.run</c>, and advances <c>runtime.plan.next_fire_at</c> in a single database transaction.
/// </summary>
public sealed class PostgresTriggerStore : ITriggerStore, IAsyncDisposable
{
    private const int HiLoBlockSize = 64;
    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private readonly TimeProvider _timeProvider;
    private readonly int _partitionCount;
    private readonly ISpiderPackageExecutor? _embeddedExecutor;
    private readonly ConcurrentDictionary<InMemoryOpKey, (bool IsOpenApi, bool IsRetryable)> _inMemoryOps = new();
    private readonly ConcurrentDictionary<string, LocalIdBucket> _idBuckets = new(StringComparer.Ordinal);
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresTriggerStore"/> creating an owned <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresTriggerStore(
        string connectionString,
        TimeProvider? timeProvider = null,
        int partitionCount = 1,
        ISpiderPackageExecutor? embeddedExecutor = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        ArgumentOutOfRangeException.ThrowIfLessThan(partitionCount, 1);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _partitionCount = partitionCount;
        _embeddedExecutor = embeddedExecutor;
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresTriggerStore"/> wrapping an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresTriggerStore(
        NpgsqlDataSource dataSource,
        TimeProvider? timeProvider = null,
        int partitionCount = 1,
        ISpiderPackageExecutor? embeddedExecutor = null)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentOutOfRangeException.ThrowIfLessThan(partitionCount, 1);
        _dataSource = dataSource;
        _ownsDataSource = false;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _partitionCount = partitionCount;
        _embeddedExecutor = embeddedExecutor;
    }

    /// <summary>
    /// Registers operation metadata for embedded non-packaged execution when <c>runtime.plugin_version</c> is absent.
    /// </summary>
    public void RegisterInMemoryOperationMetadata(
        SpiderVersionId versionId,
        SpiderId spiderId,
        string operationId,
        bool isOpenApi,
        bool isRetryable)
    {
        ArgumentNullException.ThrowIfNull(versionId);
        ArgumentException.ThrowIfNullOrWhiteSpace(operationId);
        _inMemoryOps[new InMemoryOpKey(
            versionId.PackageId,
            versionId.Version,
            versionId.ContentHash,
            spiderId.Value,
            operationId.Trim())] = (isOpenApi, isRetryable);
    }

    /// <summary>
    /// Applies idempotent multi-schema DDL migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public async ValueTask UpsertPlanAsync(
        TriggerPlanSpec plan,
        DateTimeOffset? initialNextFireAtUtc,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentException.ThrowIfNullOrWhiteSpace(plan.PlanId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        SolutionId solutionId = plan.SolutionId ?? new SolutionId("default");
        SpiderVersionId? version = plan.SpiderVersion;
        string excludedJson = SerializeExcludedDates(plan.ExcludedDates);

        string planId = plan.PlanId.Trim();
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        string? ownerTenant;
        await using (NpgsqlCommand checkOwner = new(
            "SELECT tenant_id FROM runtime.plan_ownership WHERE plan_id = @plan_id FOR UPDATE;",
            conn,
            tx))
        {
            checkOwner.Parameters.AddWithValue("@plan_id", planId);
            ownerTenant = await checkOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
        }

        if (ownerTenant is not null &&
            !string.Equals(ownerTenant, plan.TenantId.Value, StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
        }

        if (ownerTenant is null)
        {
            await using NpgsqlCommand checkHistory = new("""
                SELECT 1
                WHERE NOT EXISTS (SELECT 1 FROM runtime.plan WHERE plan_id = @plan_id)
                  AND EXISTS (SELECT 1 FROM runtime.plan_occurrence WHERE plan_id = @plan_id);
                """, conn, tx);
            checkHistory.Parameters.AddWithValue("@plan_id", planId);
            if (await checkHistory.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null)
            {
                throw new InvalidOperationException(
                    $"Plan '{plan.PlanId}' has existing unowned execution history and cannot be claimed.");
            }
        }

        await using NpgsqlCommand cmd = new("""
            INSERT INTO runtime.plan (
                plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                cron_expression, interval_ms, one_shot_at, timezone_id, enabled,
                misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                schedule_revision, idempotency_prefix, next_fire_at, last_fire_at, active_run_id, updated_at,
                target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts)
            VALUES (
                @plan_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                @cron_expression, @interval_ms, @one_shot_at, @timezone_id, @enabled,
                @misfire_policy, @overlap_policy, @max_catchup_count, @excluded_dates_json,
                @schedule_revision, @idempotency_prefix, @next_fire_at, NULL, NULL, @updated_at,
                @target_operation, @input_json, @source_id, @authorization_scope, @seal_input, @root_max_attempts)
            ON CONFLICT (plan_id) DO UPDATE
                SET solution_id = EXCLUDED.solution_id,
                    spider_id = EXCLUDED.spider_id,
                    package_id = EXCLUDED.package_id,
                    spider_version = EXCLUDED.spider_version,
                    content_hash = EXCLUDED.content_hash,
                    cron_expression = EXCLUDED.cron_expression,
                    interval_ms = EXCLUDED.interval_ms,
                    one_shot_at = EXCLUDED.one_shot_at,
                    timezone_id = EXCLUDED.timezone_id,
                    enabled = EXCLUDED.enabled,
                    misfire_policy = EXCLUDED.misfire_policy,
                    overlap_policy = EXCLUDED.overlap_policy,
                    max_catchup_count = EXCLUDED.max_catchup_count,
                    excluded_dates_json = EXCLUDED.excluded_dates_json,
                    schedule_revision = EXCLUDED.schedule_revision,
                    idempotency_prefix = EXCLUDED.idempotency_prefix,
                    next_fire_at = EXCLUDED.next_fire_at,
                    updated_at = EXCLUDED.updated_at,
                    target_operation = EXCLUDED.target_operation,
                    input_json = EXCLUDED.input_json,
                    source_id = EXCLUDED.source_id,
                    authorization_scope = EXCLUDED.authorization_scope,
                    seal_input = EXCLUDED.seal_input,
                    root_max_attempts = EXCLUDED.root_max_attempts
            WHERE runtime.plan.tenant_id = EXCLUDED.tenant_id;
            """, conn, tx);

        cmd.Parameters.AddWithValue("@plan_id", planId);
        cmd.Parameters.AddWithValue("@tenant_id", plan.TenantId.Value);
        cmd.Parameters.AddWithValue("@solution_id", solutionId.Value);
        cmd.Parameters.AddWithValue("@spider_id", plan.SpiderId.Value);
        cmd.Parameters.AddWithValue("@package_id", version?.PackageId ?? string.Empty);
        cmd.Parameters.AddWithValue("@spider_version", version?.Version ?? string.Empty);
        cmd.Parameters.AddWithValue("@content_hash", version?.ContentHash ?? string.Empty);
        cmd.Parameters.Add(new NpgsqlParameter("@cron_expression", NpgsqlDbType.Text) { Value = (object?)plan.CronExpression ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@interval_ms", NpgsqlDbType.Bigint) { Value = plan.Interval.HasValue ? (long)plan.Interval.Value.TotalMilliseconds : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@one_shot_at", NpgsqlDbType.TimestampTz) { Value = plan.OneShotAtUtc.HasValue ? plan.OneShotAtUtc.Value.ToUniversalTime() : DBNull.Value });
        cmd.Parameters.AddWithValue("@timezone_id", plan.TimeZoneId);
        cmd.Parameters.AddWithValue("@enabled", plan.Enabled);
        cmd.Parameters.AddWithValue("@misfire_policy", (int)plan.MisfirePolicy);
        cmd.Parameters.AddWithValue("@overlap_policy", (int)plan.OverlapPolicy);
        cmd.Parameters.AddWithValue("@max_catchup_count", Math.Max(1, plan.MaxCatchUpCount));
        cmd.Parameters.AddWithValue("@excluded_dates_json", excludedJson);
        cmd.Parameters.AddWithValue("@schedule_revision", plan.ScheduleRevision);
        cmd.Parameters.Add(new NpgsqlParameter("@idempotency_prefix", NpgsqlDbType.Text) { Value = (object?)plan.IdempotencyPrefix ?? DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@next_fire_at", NpgsqlDbType.TimestampTz) { Value = initialNextFireAtUtc.HasValue ? initialNextFireAtUtc.Value.ToUniversalTime() : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@updated_at", NpgsqlDbType.TimestampTz) { Value = now });
        cmd.Parameters.Add(new NpgsqlParameter("@target_operation", NpgsqlDbType.Text) { Value = string.IsNullOrWhiteSpace(plan.TargetOperation) ? DBNull.Value : plan.TargetOperation.Trim() });
        cmd.Parameters.Add(new NpgsqlParameter("@input_json", NpgsqlDbType.Bytea) { Value = plan.InputUtf8Json is { IsEmpty: false } mem ? mem.ToArray() : DBNull.Value });
        cmd.Parameters.AddWithValue("@source_id", string.IsNullOrWhiteSpace(plan.SourceId) ? "scheduled" : plan.SourceId.Trim());
        cmd.Parameters.AddWithValue("@authorization_scope", string.IsNullOrWhiteSpace(plan.AuthorizationScope) ? "default" : plan.AuthorizationScope.Trim());
        cmd.Parameters.AddWithValue("@seal_input", plan.SealInput);
        cmd.Parameters.AddWithValue("@root_max_attempts", Math.Max(1, plan.RootMaxAttempts));
        int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        if (rows == 0)
        {
            throw new InvalidOperationException(
                $"Plan '{plan.PlanId}' conflicts with an existing plan owned by another tenant.");
        }

        if (ownerTenant is null)
        {
            int claimed;
            await using (NpgsqlCommand claimOwner = new("""
                INSERT INTO runtime.plan_ownership (plan_id, tenant_id, created_at)
                VALUES (@plan_id, @tenant_id, @now)
                ON CONFLICT (plan_id) DO NOTHING;
                """, conn, tx))
            {
                claimOwner.Parameters.AddWithValue("@plan_id", planId);
                claimOwner.Parameters.AddWithValue("@tenant_id", plan.TenantId.Value);
                claimOwner.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
                claimed = await claimOwner.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (claimed == 0)
            {
                await using NpgsqlCommand recheckOwner = new(
                    "SELECT tenant_id FROM runtime.plan_ownership WHERE plan_id = @plan_id FOR UPDATE;",
                    conn,
                    tx);
                recheckOwner.Parameters.AddWithValue("@plan_id", planId);
                string? racedOwner = await recheckOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
                if (!string.Equals(racedOwner, plan.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
                }
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<TenantId?> GetPlanOwnerTenantAsync(string planId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new(
            "SELECT tenant_id FROM runtime.plan_ownership WHERE plan_id = @plan_id;",
            conn);
        cmd.Parameters.AddWithValue("@plan_id", planId.Trim());

        object? ownerObj = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return ownerObj is string owner && !string.IsNullOrWhiteSpace(owner)
            ? new TenantId(owner)
            : null;
    }

    /// <inheritdoc />
    public async ValueTask<TriggerPlanStateRecord?> GetPlanAsync(string planId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at, last_fire_at, active_run_id, updated_at,
                   target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
            FROM runtime.plan
            WHERE plan_id = @plan_id;
            """, conn);
        cmd.Parameters.AddWithValue("@plan_id", planId.Trim());

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? ReadPlanState(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<TriggerPlanStateRecord>> GetDuePlansAsync(
        DateTimeOffset utcNow,
        int maxPlans = 100,
        CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxPlans);

        DateTimeOffset utc = utcNow.ToUniversalTime();
        List<TriggerPlanStateRecord> results = [];

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at, last_fire_at, active_run_id, updated_at,
                   target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
            FROM runtime.plan
            WHERE enabled = TRUE
              AND next_fire_at IS NOT NULL
              AND next_fire_at <= @utc_now
            ORDER BY next_fire_at ASC, plan_id ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter("@utc_now", NpgsqlDbType.TimestampTz) { Value = utc });
        cmd.Parameters.AddWithValue("@limit", maxPlans);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            results.Add(ReadPlanState(reader));
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<bool> SetPlanEnabledAsync(string planId, bool enabled, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        DateTimeOffset now = _timeProvider.GetUtcNow().ToUniversalTime();
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE runtime.plan
            SET enabled = @enabled,
                updated_at = @now
            WHERE plan_id = @plan_id;
            """, conn);
        cmd.Parameters.AddWithValue("@plan_id", planId.Trim());
        cmd.Parameters.AddWithValue("@enabled", enabled);
        cmd.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = now });
        int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeletePlanAsync(
        string planId,
        TenantId tenantId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM runtime.plan
            WHERE plan_id = @plan_id
              AND tenant_id = @tenant_id;
            """, conn);
        cmd.Parameters.AddWithValue("@plan_id", planId.Trim());
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return rows > 0;
    }

    /// <inheritdoc />
    public async ValueTask<TriggeredOccurrenceRecord?> TryFireOccurrenceAsync(
        TriggerFireRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        DateTimeOffset scheduledUtc = request.ScheduledFireUtc.ToUniversalTime();
        DateTimeOffset firedAtUtc = request.FiredAtUtc.ToUniversalTime();
        DateTimeOffset? nextFireUtc = request.NextFireAtUtc?.ToUniversalTime();

        // Pre-allocate run and seed task IDs BEFORE opening the write transaction to avoid in-TX id_allocator serialization.
        long? preallocatedRunId = request.RunRequest is not null && request.RunRequest.RunId is null
            ? await PreallocateIdAsync("run", ct).ConfigureAwait(false)
            : null;
        long? preallocatedSeedTaskId = request.RunRequest is not null
            ? await PreallocateIdAsync("task", ct).ConfigureAwait(false)
            : null;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        bool enabled;
        long scheduleRev;
        long? activeRunId;
        string planPackageId;
        string planSpiderVersion;
        string planContentHash;
        string? targetOperation;
        byte[]? seedInputJson;
        string planSourceId;
        string planAuthScope;
        bool planSealInput;
        int planRootMaxAttempts;
        await using (NpgsqlCommand lockPlan = new("""
            SELECT enabled, schedule_revision, active_run_id, package_id, spider_version, content_hash,
                   target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
            FROM runtime.plan
            WHERE plan_id = @plan_id
            FOR UPDATE;
            """, conn, tx))
        {
            lockPlan.Parameters.AddWithValue("@plan_id", request.PlanId);
            await using NpgsqlDataReader reader = await lockPlan.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                await reader.CloseAsync().ConfigureAwait(false);
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            enabled = reader.GetBoolean(0);
            scheduleRev = reader.GetInt64(1);
            activeRunId = reader.IsDBNull(2) ? null : reader.GetInt64(2);
            planPackageId = reader.GetString(3);
            planSpiderVersion = reader.GetString(4);
            planContentHash = reader.GetString(5);
            targetOperation = reader.IsDBNull(6) ? null : reader.GetString(6);
            seedInputJson = reader.IsDBNull(7) ? null : reader.GetFieldValue<byte[]>(7);
            planSourceId = reader.GetString(8);
            planAuthScope = reader.GetString(9);
            planSealInput = reader.GetBoolean(10);
            planRootMaxAttempts = Math.Max(1, reader.GetInt32(11));
        }

        if ((!enabled && !request.AllowDisabledPlan) || scheduleRev != request.ExpectedScheduleRevision)
        {
            await tx.RollbackAsync(ct).ConfigureAwait(false);
            return null;
        }

        string fireId = TriggerPlanFireId.Format(request.PlanId, scheduledUtc);

        // Insert occurrence first; PK (plan_id, scheduled_fire_utc) prevents duplicate fires across coordinators.
        await using (NpgsqlCommand insertOcc = new("""
            INSERT INTO runtime.plan_occurrence (
                plan_id, scheduled_fire_utc, run_id, replaced_run_id, status, fired_at, fire_id, reason)
            VALUES (@plan_id, @scheduled_fire_utc, NULL, NULL, 'Pending', @fired_at, @fire_id, NULL)
            ON CONFLICT (plan_id, scheduled_fire_utc) DO NOTHING;
            """, conn, tx))
        {
            insertOcc.Parameters.AddWithValue("@plan_id", request.PlanId);
            insertOcc.Parameters.Add(new NpgsqlParameter("@scheduled_fire_utc", NpgsqlDbType.TimestampTz) { Value = scheduledUtc });
            insertOcc.Parameters.Add(new NpgsqlParameter("@fired_at", NpgsqlDbType.TimestampTz) { Value = firedAtUtc });
            insertOcc.Parameters.AddWithValue("@fire_id", fireId);
            int inserted = await insertOcc.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            if (inserted == 0)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }
        }

        bool hasActiveRun = false;
        if (activeRunId.HasValue)
        {
            await using NpgsqlCommand checkRun = new("""
                SELECT state
                FROM runtime.run
                WHERE run_id = @run_id
                FOR UPDATE;
                """, conn, tx);
            checkRun.Parameters.AddWithValue("@run_id", activeRunId.Value);
            object? stateObj = await checkRun.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (stateObj is int runStateInt)
            {
                RunState runState = (RunState)runStateInt;
                hasActiveRun = runState is RunState.Created or RunState.Running or RunState.Pausing or RunState.Paused;
            }
        }

        RunId? createdRunId = null;
        RunId? replacedRunId = null;
        RunId? nextActiveRunId = activeRunId.HasValue ? new RunId(activeRunId.Value) : null;
        string status;
        string? reason = null;

        if (request.RunRequest is null)
        {
            status = string.IsNullOrWhiteSpace(request.SkipStatus) ? "Skipped" : request.SkipStatus.Trim();
            reason = string.IsNullOrWhiteSpace(request.Reason) ? "MisfireSkipped" : request.Reason.Trim();
        }
        else if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.Forbid)
        {
            status = "Skipped";
            reason = "OverlapActiveRun";
        }
        else
        {
            bool pluginActiveForFire = true;
            bool foundPluginRow = false;
            string? resolvedManifestJson = null;
            string? resolvedOpsMetadataJson = null;
            SpiderVersionId effectiveVersion = request.RunRequest.SpiderVersion;
            bool hasRegisteredVersions = await HasAnyRegisteredSpiderVersionInTxAsync(conn, tx, request.RunRequest.SpiderId, ct)
                .ConfigureAwait(false);
            if (!string.IsNullOrEmpty(planPackageId) &&
                !string.IsNullOrEmpty(planSpiderVersion) &&
                !string.IsNullOrEmpty(planContentHash))
            {
                effectiveVersion = new SpiderVersionId(planPackageId, planSpiderVersion, planContentHash);
                (pluginActiveForFire, foundPluginRow, resolvedManifestJson, resolvedOpsMetadataJson) =
                    await CheckPinnedVersionActiveInTxAsync(conn, tx, effectiveVersion, hasRegisteredVersions, ct).ConfigureAwait(false);
            }
            else
            {
                (SpiderVersionId VersionId, string ManifestJson, string? OpsMetadataJson)? resolved =
                    await TryResolveActiveSpiderVersionInTxAsync(conn, tx, request.RunRequest.SpiderId, ct).ConfigureAwait(false);
                if (resolved is not null)
                {
                    effectiveVersion = resolved.Value.VersionId;
                    resolvedManifestJson = resolved.Value.ManifestJson;
                    resolvedOpsMetadataJson = resolved.Value.OpsMetadataJson;
                    foundPluginRow = true;
                }
                else if (hasRegisteredVersions)
                {
                    pluginActiveForFire = false;
                }
            }

            bool hasSeedOp = !string.IsNullOrWhiteSpace(targetOperation);
            int effectiveRootMaxAttempts = planRootMaxAttempts;
            string? metadataRejectionStatus = null;
            string? metadataRejectionReason = null;

            if (pluginActiveForFire && hasSeedOp)
            {
                string trimmedOp = targetOperation!.Trim();
                bool isPackagedPlugin = hasRegisteredVersions || foundPluginRow || resolvedOpsMetadataJson is not null || resolvedManifestJson is not null;
                if (isPackagedPlugin)
                {
                    OperationMetadataLookup lookup = ResolveOperationMetadataFromPersistence(
                        resolvedOpsMetadataJson,
                        resolvedManifestJson,
                        request.RunRequest.SpiderId.Value,
                        trimmedOp);
                    if (lookup.Kind == OperationMetadataLookupKind.MetadataMissing)
                    {
                        metadataRejectionStatus = "SkippedUnverifiedMetadata";
                        metadataRejectionReason = "OperationMetadataMissing";
                    }
                    else if (lookup.Kind == OperationMetadataLookupKind.OperationMissing)
                    {
                        metadataRejectionStatus = "SkippedOperationNotFound";
                        metadataRejectionReason = "OperationNotFound";
                    }
                    else if (!lookup.IsOpenApi)
                    {
                        metadataRejectionStatus = "SkippedOperationNotOpenApi";
                        metadataRejectionReason = "OperationNotOpenApi";
                    }
                    else
                    {
                        effectiveRootMaxAttempts = !lookup.IsRetryable ? 1 : Math.Max(1, planRootMaxAttempts);
                    }
                }
                else
                {
                    (bool IsOpenApi, bool IsRetryable)? embeddedMeta = null;
                    if (_inMemoryOps.TryGetValue(
                            new InMemoryOpKey(
                                effectiveVersion.PackageId,
                                effectiveVersion.Version,
                                effectiveVersion.ContentHash,
                                request.RunRequest.SpiderId.Value,
                                trimmedOp),
                            out (bool IsOpenApi, bool IsRetryable) inMem))
                    {
                        embeddedMeta = inMem;
                    }
                    else if (_embeddedExecutor is not null)
                    {
                        embeddedMeta = _embeddedExecutor.TryGetOperationMetadata(effectiveVersion, request.RunRequest.SpiderId, trimmedOp);
                    }

                    if (embeddedMeta.HasValue)
                    {
                        if (!embeddedMeta.Value.IsOpenApi)
                        {
                            metadataRejectionStatus = "SkippedOperationNotOpenApi";
                            metadataRejectionReason = "OperationNotOpenApi";
                        }
                        else
                        {
                            effectiveRootMaxAttempts = !embeddedMeta.Value.IsRetryable ? 1 : Math.Max(1, planRootMaxAttempts);
                        }
                    }
                    else if (_embeddedExecutor is not null &&
                             !_embeddedExecutor.IsOperationRetryable(effectiveVersion, request.RunRequest.SpiderId, trimmedOp))
                    {
                        effectiveRootMaxAttempts = 1;
                    }
                }
            }

            if (!pluginActiveForFire)
            {
                status = "SkippedPluginNotActive";
                reason = "PluginVersionNotActive";
            }
            else if (metadataRejectionStatus is not null)
            {
                status = metadataRejectionStatus;
                reason = metadataRejectionReason;
            }
            else
            {
                RunState effectiveInitialState = request.RunRequest.InitialState;
                if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.ReplaceCancelActive && activeRunId.HasValue)
                {
                    await using (NpgsqlCommand cancelRun = new("""
                        UPDATE runtime.run
                        SET state = @cancelled_state,
                            command_revision = command_revision + 1,
                            terminal_at = COALESCE(terminal_at, @now),
                            updated_at = @now
                        WHERE run_id = @run_id;
                        """, conn, tx))
                    {
                        cancelRun.Parameters.AddWithValue("@cancelled_state", (int)RunState.Cancelled);
                        cancelRun.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = firedAtUtc });
                        cancelRun.Parameters.AddWithValue("@run_id", activeRunId.Value);
                        await cancelRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }

                    // O(active) cancel: immediately fence Leased/Running tasks; queued/retry tasks are fenced by
                    // runtime.run.state = Cancelled and lazily swept without locking millions of queued rows.
                    await using (NpgsqlCommand cancelTasks = new("""
                        UPDATE runtime.task
                        SET state = @cancelled_task_state,
                            lease_owner = NULL,
                            lease_owner_incarnation = NULL,
                            lease_partition_epoch = 0,
                            lease_epoch = lease_epoch + 1,
                            lease_until = NULL,
                            updated_at = @now
                        WHERE run_id = @run_id
                          AND state IN (@leased, @running);
                        """, conn, tx))
                    {
                        cancelTasks.Parameters.AddWithValue("@cancelled_task_state", (int)TaskState.Cancelled);
                        cancelTasks.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = firedAtUtc });
                        cancelTasks.Parameters.AddWithValue("@run_id", activeRunId.Value);
                        cancelTasks.Parameters.AddWithValue("@leased", (int)TaskState.Leased);
                        cancelTasks.Parameters.AddWithValue("@running", (int)TaskState.Running);
                        await cancelTasks.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }

                    replacedRunId = new RunId(activeRunId.Value);
                    status = "Replaced";
                    reason = "OverlapReplaced";
                }
                else if (hasActiveRun && request.OverlapPolicy == OverlapPolicy.Queue)
                {
                    effectiveInitialState = RunState.Created;
                    status = "Queued";
                    reason = "OverlapQueued";
                }
                else
                {
                    status = "Fired";
                    if (!string.IsNullOrWhiteSpace(request.Reason))
                    {
                        reason = request.Reason.Trim();
                    }
                }

                RunId allocatedRunId = request.RunRequest.RunId ?? new RunId(preallocatedRunId!.Value);
                string? idem = string.IsNullOrWhiteSpace(request.RunRequest.IdempotencyKey)
                    ? null
                    : request.RunRequest.IdempotencyKey.Trim();
                string effectiveSourceKind = string.IsNullOrWhiteSpace(request.RunRequest.SourceKind)
                    ? "Plan"
                    : request.RunRequest.SourceKind.Trim();
                string effectivePlanId = string.IsNullOrWhiteSpace(request.RunRequest.PlanId)
                    ? request.PlanId
                    : request.RunRequest.PlanId.Trim();

                bool effectiveSealed = request.RunRequest.IsInputSealed || (hasSeedOp && planSealInput);
                long initialDiscovered = hasSeedOp ? 1L : 0L;

                await using NpgsqlCommand insertRun = new("""
                    INSERT INTO runtime.run (
                        run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                        state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                        discovered_count, duplicate_count, created_at, updated_at,
                        started_at, terminal_at, source_kind, plan_id)
                    VALUES (
                        @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                        @state, NULL, @generation, @command_revision, @is_input_sealed, @idempotency_key,
                        @discovered_count, 0, @now, @now,
                        @started_at, NULL, @source_kind, @plan_id);
                    """, conn, tx);
                insertRun.Parameters.AddWithValue("@run_id", allocatedRunId.Value);
                insertRun.Parameters.AddWithValue("@tenant_id", request.RunRequest.TenantId.Value);
                insertRun.Parameters.AddWithValue("@solution_id", request.RunRequest.SolutionId.Value);
                insertRun.Parameters.AddWithValue("@spider_id", request.RunRequest.SpiderId.Value);
                insertRun.Parameters.AddWithValue("@package_id", effectiveVersion.PackageId);
                insertRun.Parameters.AddWithValue("@spider_version", effectiveVersion.Version);
                insertRun.Parameters.AddWithValue("@content_hash", effectiveVersion.ContentHash);
                insertRun.Parameters.AddWithValue("@state", (int)effectiveInitialState);
                insertRun.Parameters.AddWithValue("@generation", RunGeneration.Initial.Value);
                insertRun.Parameters.AddWithValue("@command_revision", 1L);
                insertRun.Parameters.AddWithValue("@is_input_sealed", effectiveSealed);
                insertRun.Parameters.Add(new NpgsqlParameter("@idempotency_key", NpgsqlDbType.Text) { Value = (object?)idem ?? DBNull.Value });
                insertRun.Parameters.AddWithValue("@discovered_count", initialDiscovered);
                insertRun.Parameters.Add(new NpgsqlParameter("@now", NpgsqlDbType.TimestampTz) { Value = firedAtUtc });
                insertRun.Parameters.Add(new NpgsqlParameter("@started_at", NpgsqlDbType.TimestampTz) { Value = effectiveInitialState == RunState.Running ? firedAtUtc : DBNull.Value });
                insertRun.Parameters.AddWithValue("@source_kind", effectiveSourceKind);
                insertRun.Parameters.AddWithValue("@plan_id", effectivePlanId);
                await insertRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                if (hasSeedOp)
                {
                    await InsertScheduledSeedTaskInTxAsync(
                        conn,
                        tx,
                        allocatedRunId,
                        preallocatedSeedTaskId!.Value,
                        request.PlanId,
                        scheduledUtc,
                        firedAtUtc,
                        request.RunRequest,
                        effectiveVersion,
                        targetOperation!.Trim(),
                        seedInputJson,
                        planSourceId,
                        planAuthScope,
                        effectiveRootMaxAttempts,
                        _partitionCount,
                        ct).ConfigureAwait(false);
                }

                createdRunId = allocatedRunId;
                nextActiveRunId = allocatedRunId;
            }
        }

        await using (NpgsqlCommand updateOcc = new("""
            UPDATE runtime.plan_occurrence
            SET run_id = @run_id,
                replaced_run_id = @replaced_run_id,
                status = @status,
                reason = @reason,
                fire_id = @fire_id
            WHERE plan_id = @plan_id AND scheduled_fire_utc = @scheduled_fire_utc;
            """, conn, tx))
        {
            updateOcc.Parameters.AddWithValue("@plan_id", request.PlanId);
            updateOcc.Parameters.Add(new NpgsqlParameter("@scheduled_fire_utc", NpgsqlDbType.TimestampTz) { Value = scheduledUtc });
            updateOcc.Parameters.Add(new NpgsqlParameter("@run_id", NpgsqlDbType.Bigint) { Value = createdRunId.HasValue ? createdRunId.Value.Value : DBNull.Value });
            updateOcc.Parameters.Add(new NpgsqlParameter("@replaced_run_id", NpgsqlDbType.Bigint) { Value = replacedRunId.HasValue ? replacedRunId.Value.Value : DBNull.Value });
            updateOcc.Parameters.AddWithValue("@status", status);
            updateOcc.Parameters.Add(new NpgsqlParameter("@reason", NpgsqlDbType.Text) { Value = (object?)reason ?? DBNull.Value });
            updateOcc.Parameters.AddWithValue("@fire_id", fireId);
            await updateOcc.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (request.AdvancePlanCursor)
        {
            await using NpgsqlCommand updatePlan = new("""
                UPDATE runtime.plan
                SET last_fire_at = @last_fire_at,
                    next_fire_at = @next_fire_at,
                    active_run_id = @active_run_id,
                    enabled = CASE WHEN @mark_completed THEN FALSE ELSE enabled END,
                    updated_at = @updated_at
                WHERE plan_id = @plan_id;
                """, conn, tx);
            updatePlan.Parameters.AddWithValue("@plan_id", request.PlanId);
            updatePlan.Parameters.Add(new NpgsqlParameter("@last_fire_at", NpgsqlDbType.TimestampTz) { Value = scheduledUtc });
            updatePlan.Parameters.Add(new NpgsqlParameter("@next_fire_at", NpgsqlDbType.TimestampTz) { Value = nextFireUtc.HasValue ? nextFireUtc.Value : DBNull.Value });
            updatePlan.Parameters.Add(new NpgsqlParameter("@active_run_id", NpgsqlDbType.Bigint) { Value = nextActiveRunId.HasValue ? nextActiveRunId.Value.Value : DBNull.Value });
            updatePlan.Parameters.AddWithValue("@mark_completed", request.MarkPlanCompleted);
            updatePlan.Parameters.Add(new NpgsqlParameter("@updated_at", NpgsqlDbType.TimestampTz) { Value = firedAtUtc });
            await updatePlan.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        else if (createdRunId.HasValue)
        {
            await using NpgsqlCommand updateActiveRun = new("""
                UPDATE runtime.plan
                SET active_run_id = @active_run_id,
                    updated_at = @updated_at
                WHERE plan_id = @plan_id;
                """, conn, tx);
            updateActiveRun.Parameters.AddWithValue("@plan_id", request.PlanId);
            updateActiveRun.Parameters.AddWithValue("@active_run_id", createdRunId.Value.Value);
            updateActiveRun.Parameters.Add(new NpgsqlParameter("@updated_at", NpgsqlDbType.TimestampTz) { Value = firedAtUtc });
            await updateActiveRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);

        return new TriggeredOccurrenceRecord(
            request.PlanId,
            scheduledUtc,
            firedAtUtc,
            createdRunId,
            replacedRunId,
            status,
            fireId,
            reason);
    }

    /// <inheritdoc />
    public async ValueTask<PagedQueryResult<PlanCatalogEntry>> QueryPlansCatalogAsync(
        PlansCatalogQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        int clampedLimit = Math.Clamp(query.Limit, 1, 200);
        (bool wildcard, string[] allowedTenants) = ResolveTenantScope(query.AllowedTenantIds, query.TenantId);
        string scopeHash = ComputePlansScopeHash(wildcard, allowedTenants, query);
        string? cursorPlanId = DecodePlanCursor(query.Cursor, scopeHash);

        if (!wildcard && allowedTenants.Length == 0)
        {
            return new PagedQueryResult<PlanCatalogEntry>([], null, false);
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        List<TriggerPlanStateRecord> plans = [];
        await using (NpgsqlCommand cmd = new("""
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at, last_fire_at, active_run_id, updated_at,
                   target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
            FROM runtime.plan
            WHERE (@wildcard OR tenant_id = ANY(@allowed_tenants))
              AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
              AND (@spider_id IS NULL OR spider_id = @spider_id)
              AND (@enabled IS NULL OR enabled = @enabled)
              AND (@cursor IS NULL OR plan_id > @cursor)
            ORDER BY plan_id ASC
            LIMIT @limit_plus_one;
            """, conn))
        {
            cmd.Parameters.AddWithValue("@wildcard", wildcard);
            cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
            cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@spider_id", NpgsqlDbType.Text) { Value = query.SpiderId.HasValue ? query.SpiderId.Value.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@enabled", NpgsqlDbType.Boolean) { Value = query.Enabled.HasValue ? query.Enabled.Value : DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@cursor", NpgsqlDbType.Text) { Value = (object?)cursorPlanId ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

            await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                plans.Add(ReadPlanState(reader));
            }
        }

        bool hasMore = plans.Count > clampedLimit;
        if (hasMore)
        {
            plans.RemoveAt(plans.Count - 1);
        }

        Dictionary<string, (string Status, string? Reason, RunId? RunId, DateTimeOffset FiredAt)> latestByPlan = new(StringComparer.Ordinal);
        if (plans.Count > 0)
        {
            string[] pagePlanIds = plans.Select(static p => p.Plan.PlanId).ToArray();
            await using NpgsqlCommand occCmd = new("""
                SELECT DISTINCT ON (plan_id) plan_id, status, reason, run_id, fired_at
                FROM runtime.plan_occurrence
                WHERE plan_id = ANY(@plan_ids)
                ORDER BY plan_id ASC, scheduled_fire_utc DESC;
                """, conn);
            occCmd.Parameters.Add(new NpgsqlParameter("@plan_ids", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = pagePlanIds });

            await using NpgsqlDataReader occReader = await occCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await occReader.ReadAsync(ct).ConfigureAwait(false))
            {
                latestByPlan[occReader.GetString(0)] = (
                    occReader.GetString(1),
                    occReader.IsDBNull(2) ? null : occReader.GetString(2),
                    occReader.IsDBNull(3) ? null : new RunId(occReader.GetInt64(3)),
                    occReader.GetFieldValue<DateTimeOffset>(4).ToUniversalTime());
            }
        }

        List<PlanCatalogEntry> entries = new(plans.Count);
        foreach (TriggerPlanStateRecord p in plans)
        {
            bool hasOcc = latestByPlan.TryGetValue(p.Plan.PlanId, out var occ);
            entries.Add(new PlanCatalogEntry(
                p.Plan,
                p.NextFireAtUtc,
                p.LastFireAtUtc,
                p.ActiveRunId,
                p.UpdatedAtUtc,
                hasOcc ? occ.Status : null,
                hasOcc ? occ.Reason : null,
                hasOcc ? occ.RunId : null,
                hasOcc ? occ.FiredAt : null));
        }

        string? nextCursor = hasMore && entries.Count > 0
            ? EncodePlanCursor(entries[^1].Plan.PlanId, scopeHash)
            : null;
        return new PagedQueryResult<PlanCatalogEntry>(entries, nextCursor, hasMore);
    }

    /// <inheritdoc />
    public async ValueTask<PagedQueryResult<PlanExecutionRecord>> QueryPlanExecutionsPagedAsync(
        string planId,
        DateTimeOffset? fromUtc = null,
        DateTimeOffset? toUtc = null,
        string? cursor = null,
        int limit = 50,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        string trimmedPlanId = planId.Trim();
        int clampedLimit = Math.Clamp(limit, 1, 200);
        DateTimeOffset? from = fromUtc?.ToUniversalTime();
        DateTimeOffset? to = toUtc?.ToUniversalTime();
        string scopeHash = ComputeExecutionsScopeHash(trimmedPlanId, from, to);
        long? cursorTicks = DecodeExecutionCursor(cursor, scopeHash);
        DateTimeOffset? cursorUtc = cursorTicks.HasValue ? new DateTimeOffset(cursorTicks.Value, TimeSpan.Zero) : null;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT plan_id, scheduled_fire_utc, fired_at, status, reason, run_id, replaced_run_id, fire_id
            FROM runtime.plan_occurrence
            WHERE plan_id = @plan_id
              AND (@from_utc IS NULL OR scheduled_fire_utc >= @from_utc)
              AND (@to_utc IS NULL OR scheduled_fire_utc < @to_utc)
              AND (@cursor_utc IS NULL OR scheduled_fire_utc < @cursor_utc)
            ORDER BY scheduled_fire_utc DESC
            LIMIT @limit_plus_one;
            """, conn);
        cmd.Parameters.AddWithValue("@plan_id", trimmedPlanId);
        cmd.Parameters.Add(new NpgsqlParameter("@from_utc", NpgsqlDbType.TimestampTz) { Value = from.HasValue ? from.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@to_utc", NpgsqlDbType.TimestampTz) { Value = to.HasValue ? to.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@cursor_utc", NpgsqlDbType.TimestampTz) { Value = cursorUtc.HasValue ? cursorUtc.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<PlanExecutionRecord> rows = [];
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string rowPlanId = reader.GetString(0);
                DateTimeOffset scheduled = reader.GetFieldValue<DateTimeOffset>(1).ToUniversalTime();
                DateTimeOffset fired = reader.GetFieldValue<DateTimeOffset>(2).ToUniversalTime();
                string rowStatus = reader.GetString(3);
                string? rowReason = reader.IsDBNull(4) ? null : reader.GetString(4);
                RunId? runId = reader.IsDBNull(5) ? null : new RunId(reader.GetInt64(5));
                RunId? replacedId = reader.IsDBNull(6) ? null : new RunId(reader.GetInt64(6));
                string rowFireId = reader.IsDBNull(7) ? TriggerPlanFireId.Format(rowPlanId, scheduled) : reader.GetString(7);

                rows.Add(new PlanExecutionRecord(
                    rowPlanId,
                    rowFireId,
                    scheduled,
                    fired,
                    rowStatus,
                    rowReason,
                    runId,
                    replacedId));
            }
        }

        bool hasMore = rows.Count > clampedLimit;
        if (hasMore)
        {
            rows.RemoveAt(rows.Count - 1);
        }

        string? nextCursor = hasMore && rows.Count > 0
            ? EncodeExecutionCursor(rows[^1].ScheduledAtUtc.UtcTicks, scopeHash)
            : null;
        return new PagedQueryResult<PlanExecutionRecord>(rows, nextCursor, hasMore);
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

    private static string ComputePlansScopeHash(bool wildcard, string[] allowedTenants, PlansCatalogQuery query)
    {
        string raw = string.Join(
            '|',
            wildcard ? "*" : string.Join(',', allowedTenants),
            query.TenantId?.Value ?? string.Empty,
            query.SpiderId?.Value ?? string.Empty,
            query.Enabled?.ToString() ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(raw)));
    }

    private static string ComputeExecutionsScopeHash(string planId, DateTimeOffset? fromUtc, DateTimeOffset? toUtc)
    {
        string raw = string.Join(
            '|',
            planId,
            fromUtc?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? string.Empty,
            toUtc?.UtcTicks.ToString(CultureInfo.InvariantCulture) ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(raw)));
    }

    private static string EncodePlanCursor(string planId, string scopeHash)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(new PlanCursorPayload(planId, scopeHash));
        return Convert.ToBase64String(json).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static string? DecodePlanCursor(string? cursor, string expectedScopeHash)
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

            PlanCursorPayload? payload = JsonSerializer.Deserialize<PlanCursorPayload>(Convert.FromBase64String(b64));
            if (payload is null || !string.Equals(payload.H, expectedScopeHash, StringComparison.Ordinal))
            {
                throw new ArgumentException("Cursor does not match the current query scope and filters.", nameof(cursor));
            }

            return payload.P;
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

    private static string EncodeExecutionCursor(long ticks, string scopeHash)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(new ExecutionCursorPayload(ticks, scopeHash));
        return Convert.ToBase64String(json).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }

    private static long? DecodeExecutionCursor(string? cursor, string expectedScopeHash)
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

            ExecutionCursorPayload? payload = JsonSerializer.Deserialize<ExecutionCursorPayload>(Convert.FromBase64String(b64));
            if (payload is null || !string.Equals(payload.H, expectedScopeHash, StringComparison.Ordinal))
            {
                throw new ArgumentException("Cursor does not match the current plan execution query scope.", nameof(cursor));
            }

            return payload.T;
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

    private sealed record PlanCursorPayload(string P, string H);

    private sealed record ExecutionCursorPayload(long T, string H);

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsDataSource)
        {
            await _dataSource.DisposeAsync().ConfigureAwait(false);
        }
    }

    private async ValueTask<long> PreallocateIdAsync(string idNamespace, CancellationToken ct)
    {
        LocalIdBucket bucket = _idBuckets.GetOrAdd(idNamespace, static ns => new LocalIdBucket(ns));
        if (bucket.TryTakeOneFast(out long fastId))
        {
            return fastId;
        }

        return await bucket.RefillAndTakeOneAsync(_dataSource, HiLoBlockSize, ct).ConfigureAwait(false);
    }

    private sealed class LocalIdBucket(string idNamespace)
    {
        private readonly string _ns = idNamespace;
        private readonly SemaphoreSlim _gate = new(1, 1);
        private long _next;
        private long _endExclusive;

        public bool TryTakeOneFast(out long id)
        {
            while (true)
            {
                long current = Volatile.Read(ref _next);
                long limit = Volatile.Read(ref _endExclusive);
                if (current <= 0 || current >= limit)
                {
                    id = 0;
                    return false;
                }

                if (Interlocked.CompareExchange(ref _next, current + 1, current) == current)
                {
                    id = current;
                    return true;
                }
            }
        }

        public async ValueTask<long> RefillAndTakeOneAsync(NpgsqlDataSource dataSource, int blockSize, CancellationToken ct)
        {
            await _gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (TryTakeOneFast(out long fast))
                {
                    return fast;
                }

                await using NpgsqlConnection conn = await dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
                await using NpgsqlCommand cmd = new("""
                    INSERT INTO runtime.id_allocator (namespace, next_id)
                    VALUES (@ns, 1 + @block_size)
                    ON CONFLICT (namespace) DO UPDATE
                        SET next_id = runtime.id_allocator.next_id + @block_size
                    RETURNING next_id - @block_size;
                    """, conn);
                cmd.Parameters.AddWithValue("@ns", _ns);
                cmd.Parameters.AddWithValue("@block_size", (long)blockSize);
                object? result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                long start = Convert.ToInt64(result, CultureInfo.InvariantCulture);

                Volatile.Write(ref _next, start + 1);
                Volatile.Write(ref _endExclusive, start + blockSize);
                return start;
            }
            finally
            {
                _gate.Release();
            }
        }
    }

    private static async ValueTask<(bool IsActive, bool FoundRow, string? ManifestJson, string? OpsMetadataJson)> CheckPinnedVersionActiveInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SpiderVersionId versionId,
        bool hasRegisteredVersionsForSpider,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT lifecycle_state, manifest_json, operations_metadata_json
            FROM runtime.plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash
            FOR SHARE;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            // Reject missing pinned version whenever the spider has any registered versions in plugin registry.
            return (!hasRegisteredVersionsForSpider, false, null, null);
        }

        PluginLifecycleState state = (PluginLifecycleState)reader.GetInt32(0);
        string manifestJson = reader.GetString(1);
        string? opsMetaJson = reader.IsDBNull(2) ? null : reader.GetString(2);
        return (state == PluginLifecycleState.Active, true, manifestJson, opsMetaJson);
    }

    private static async ValueTask<bool> HasAnyRegisteredSpiderVersionInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SpiderId spiderId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT spider_ids_json
            FROM runtime.plugin_version
            WHERE is_dev_session = FALSE
            FOR SHARE;
            """, conn, tx);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string[]? spiderIds = JsonSerializer.Deserialize<string[]>(reader.GetString(0));
            if (spiderIds is not null &&
                spiderIds.Any(id => string.Equals(id, spiderId.Value, StringComparison.Ordinal)))
            {
                return true;
            }
        }

        return false;
    }

    private static async ValueTask<(SpiderVersionId VersionId, string ManifestJson, string? OpsMetadataJson)?> TryResolveActiveSpiderVersionInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        SpiderId spiderId,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new("""
            SELECT package_id, version, content_hash, spider_ids_json, manifest_json, operations_metadata_json
            FROM runtime.plugin_version
            WHERE lifecycle_state = @active
              AND is_dev_session = FALSE
            ORDER BY is_default_active DESC, revision DESC
            FOR SHARE;
            """, conn, tx);
        cmd.Parameters.AddWithValue("@active", (int)PluginLifecycleState.Active);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string[]? spiderIds = JsonSerializer.Deserialize<string[]>(reader.GetString(3));
            if (spiderIds is not null &&
                spiderIds.Any(id => string.Equals(id, spiderId.Value, StringComparison.Ordinal)))
            {
                return (
                    new SpiderVersionId(reader.GetString(0), reader.GetString(1), reader.GetString(2)),
                    reader.GetString(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5));
            }
        }

        return null;
    }

    private enum OperationMetadataLookupKind
    {
        MetadataMissing = 0,
        OperationMissing = 1,
        Verified = 2,
    }

    private readonly record struct OperationMetadataLookup(
        OperationMetadataLookupKind Kind,
        bool IsOpenApi,
        bool IsRetryable);

    private readonly record struct InMemoryOpKey(
        string PackageId,
        string Version,
        string ContentHash,
        string SpiderId,
        string OperationId);

    private static OperationMetadataLookup ResolveOperationMetadataFromPersistence(
        string? operationsMetadataJson,
        string? manifestJson,
        string spiderId,
        string operationId)
    {
        if (!string.IsNullOrWhiteSpace(operationsMetadataJson))
        {
            try
            {
                using JsonDocument opsDoc = JsonDocument.Parse(operationsMetadataJson);
                if (TryValidateAndSearchMetadataArray(
                        opsDoc.RootElement,
                        spiderId,
                        operationId,
                        spiderAlreadyMatched: false,
                        out bool found,
                        out bool isOpenApi,
                        out bool isRetryable))
                {
                    return found
                        ? new OperationMetadataLookup(OperationMetadataLookupKind.Verified, isOpenApi, isRetryable)
                        : new OperationMetadataLookup(OperationMetadataLookupKind.OperationMissing, IsOpenApi: false, IsRetryable: false);
                }
            }
            catch (JsonException)
            {
            }

            // Fail closed on corrupt/incomplete operations_metadata_json without falling back to manifest_json.
            return new OperationMetadataLookup(OperationMetadataLookupKind.MetadataMissing, IsOpenApi: false, IsRetryable: false);
        }

        if (!string.IsNullOrWhiteSpace(manifestJson))
        {
            try
            {
                using JsonDocument doc = JsonDocument.Parse(manifestJson);
                if (doc.RootElement.TryGetProperty("operationMetadata", out JsonElement rootOpMetas) &&
                    rootOpMetas.ValueKind != JsonValueKind.Null)
                {
                    if (TryValidateAndSearchMetadataArray(
                            rootOpMetas,
                            spiderId,
                            operationId,
                            spiderAlreadyMatched: false,
                            out bool found,
                            out bool isOpenApi,
                            out bool isRetryable))
                    {
                        return found
                            ? new OperationMetadataLookup(OperationMetadataLookupKind.Verified, isOpenApi, isRetryable)
                            : new OperationMetadataLookup(OperationMetadataLookupKind.OperationMissing, IsOpenApi: false, IsRetryable: false);
                    }

                    return new OperationMetadataLookup(OperationMetadataLookupKind.MetadataMissing, IsOpenApi: false, IsRetryable: false);
                }

                if (doc.RootElement.TryGetProperty("spiders", out JsonElement spiders) &&
                    spiders.ValueKind == JsonValueKind.Array)
                {
                    foreach (JsonElement spider in spiders.EnumerateArray())
                    {
                        if (!spider.TryGetProperty("id", out JsonElement idEl) ||
                            !string.Equals(idEl.GetString(), spiderId, StringComparison.Ordinal))
                        {
                            continue;
                        }

                        if (spider.TryGetProperty("operationMetadata", out JsonElement opMetas) &&
                            opMetas.ValueKind != JsonValueKind.Null)
                        {
                            if (TryValidateAndSearchMetadataArray(
                                    opMetas,
                                    spiderId,
                                    operationId,
                                    spiderAlreadyMatched: true,
                                    out bool found,
                                    out bool isOpenApi,
                                    out bool isRetryable))
                            {
                                return found
                                    ? new OperationMetadataLookup(OperationMetadataLookupKind.Verified, isOpenApi, isRetryable)
                                    : new OperationMetadataLookup(OperationMetadataLookupKind.OperationMissing, IsOpenApi: false, IsRetryable: false);
                            }

                            return new OperationMetadataLookup(OperationMetadataLookupKind.MetadataMissing, IsOpenApi: false, IsRetryable: false);
                        }
                    }
                }
            }
            catch (JsonException)
            {
            }
        }

        return new OperationMetadataLookup(
            OperationMetadataLookupKind.MetadataMissing,
            IsOpenApi: false,
            IsRetryable: false);
    }

    private static bool TryValidateAndSearchMetadataArray(
        JsonElement opMetas,
        string spiderId,
        string operationId,
        bool spiderAlreadyMatched,
        out bool found,
        out bool isOpenApi,
        out bool isRetryable)
    {
        found = false;
        isOpenApi = false;
        isRetryable = false;

        if (opMetas.ValueKind != JsonValueKind.Array || opMetas.GetArrayLength() == 0)
        {
            return false;
        }

        HashSet<(string SpiderId, string OperationId)> seenScopedOps = [];
        HashSet<string> seenWildcardOps = new(StringComparer.Ordinal);
        HashSet<string> seenAllOps = new(StringComparer.Ordinal);

        foreach (JsonElement opMeta in opMetas.EnumerateArray())
        {
            if (opMeta.ValueKind != JsonValueKind.Object)
            {
                found = false;
                return false;
            }

            if (!opMeta.TryGetProperty("operationId", out JsonElement opIdEl) ||
                opIdEl.ValueKind != JsonValueKind.String)
            {
                found = false;
                return false;
            }

            string? opName = opIdEl.GetString();
            if (string.IsNullOrWhiteSpace(opName))
            {
                found = false;
                return false;
            }

            string? entrySpiderId = null;
            if (opMeta.TryGetProperty("spiderId", out JsonElement entrySpiderEl))
            {
                if (entrySpiderEl.ValueKind != JsonValueKind.String)
                {
                    found = false;
                    return false;
                }

                entrySpiderId = entrySpiderEl.GetString();
                if (string.IsNullOrWhiteSpace(entrySpiderId))
                {
                    found = false;
                    return false;
                }
            }

            if (spiderAlreadyMatched &&
                entrySpiderId is not null &&
                !string.Equals(entrySpiderId, spiderId, StringComparison.Ordinal))
            {
                found = false;
                return false;
            }

            if (!opMeta.TryGetProperty("isOpenApi", out JsonElement openApiEl) ||
                openApiEl.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
            {
                found = false;
                return false;
            }

            if (!opMeta.TryGetProperty("isRetryable", out JsonElement retryEl) ||
                retryEl.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
            {
                found = false;
                return false;
            }

            if (entrySpiderId is null)
            {
                if (!seenAllOps.Add(opName))
                {
                    found = false;
                    return false;
                }

                seenWildcardOps.Add(opName);
            }
            else
            {
                if (seenWildcardOps.Contains(opName) || !seenScopedOps.Add((entrySpiderId, opName)))
                {
                    found = false;
                    return false;
                }

                seenAllOps.Add(opName);
            }

            bool spiderMatches = spiderAlreadyMatched ||
                entrySpiderId is null ||
                string.Equals(entrySpiderId, spiderId, StringComparison.Ordinal);
            if (!found && spiderMatches && string.Equals(opName, operationId, StringComparison.Ordinal))
            {
                found = true;
                isOpenApi = openApiEl.ValueKind == JsonValueKind.True;
                isRetryable = retryEl.ValueKind == JsonValueKind.True;
            }
        }

        return true;
    }

    private static async ValueTask InsertScheduledSeedTaskInTxAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        RunId runId,
        long taskId,
        string planId,
        DateTimeOffset scheduledUtc,
        DateTimeOffset firedAtUtc,
        CreateRunRequest runRequest,
        SpiderVersionId effectiveVersion,
        string targetOperation,
        byte[]? inputJson,
        string sourceId,
        string authorizationScope,
        int rootMaxAttempts,
        int configuredPartitionCount,
        CancellationToken ct)
    {
        int partitionCount = Math.Max(1, configuredPartitionCount);
        await using (NpgsqlCommand partCmd = new(
            "SELECT COALESCE(MAX(partition_id) + 1, 1) FROM cluster.partition;",
            conn,
            tx))
        {
            object? scalar = await partCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (scalar is not null and not DBNull)
            {
                partitionCount = Math.Max(partitionCount, Convert.ToInt32(scalar, CultureInfo.InvariantCulture));
            }
        }

        int effectiveMaxAttempts = Math.Max(1, rootMaxAttempts);
        RetryPolicy seedRetryPolicy = effectiveMaxAttempts <= 1
            ? RetryPolicy.None
            : new RetryPolicy(
                effectiveMaxAttempts,
                RetryPolicy.Default.InitialDelay,
                RetryPolicy.Default.MaxDelay,
                RetryPolicy.Default.BackoffMultiplier,
                RetryPolicy.Default.RespectRetryAfter);

        ReadOnlyMemory<byte> payload = inputJson is { Length: > 0 } ? inputJson : "{}"u8.ToArray();
        TaskSpec seedSpec = new(
            TaskKind.Operation,
            runRequest.SpiderId,
            effectiveVersion,
            targetOperation,
            "plan.trigger",
            payload,
            largeInputRef: null,
            declarativeRequest: null,
            businessKey: $"plan:{planId}:{scheduledUtc.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture)}",
            tenantId: runRequest.TenantId,
            solutionId: runRequest.SolutionId,
            sourceId: sourceId,
            authorizationScope: authorizationScope,
            dedupPolicy: DedupPolicy.Default,
            retryPolicy: seedRetryPolicy);

        byte[] specBytes = TaskSpecJsonCodec.Serialize(seedSpec);
        DedupKey seedDedupKey = DedupKeyFingerprint.CreateForTask(runId, seedSpec);
        (long fpHi, long fpLo) = TaskSpecJsonCodec.SplitFingerprint(seedDedupKey.Fingerprint);
        int partitionId = partitionCount == 1 ? 0 : (int)((ulong)seedDedupKey.Fingerprint % (uint)partitionCount);

        await using (NpgsqlCommand taskCmd = new("""
            INSERT INTO runtime.task (
                task_id, partition_id, run_id, parent_task_id, task_kind, state, priority_bucket,
                available_at, deadline_at, lease_owner, lease_owner_incarnation,
                lease_epoch, lease_until, attempt_count, max_attempts, business_key,
                source_id, authorization_scope, session_affinity_key, target_name, schema_id,
                spec_json, block_id, block_ordinal, last_error_category, last_error_message, created_at, updated_at)
            VALUES (
                @task_id, @partition_id, @run_id, NULL, @task_kind, @ready, 0,
                LEAST(@now, clock_timestamp()), NULL, NULL, NULL,
                0, NULL, 0, @max_attempts, @business_key,
                @source_id, @auth_scope, NULL, @target_name, 'plan.trigger',
                @spec_json, NULL, NULL, NULL, NULL, @now, @now);
            """, conn, tx))
        {
            taskCmd.Parameters.AddWithValue("@task_id", taskId);
            taskCmd.Parameters.AddWithValue("@partition_id", partitionId);
            taskCmd.Parameters.AddWithValue("@run_id", runId.Value);
            taskCmd.Parameters.AddWithValue("@task_kind", (int)TaskKind.Operation);
            taskCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            taskCmd.Parameters.AddWithValue("@now", firedAtUtc);
            taskCmd.Parameters.AddWithValue("@max_attempts", Math.Max(1, seedSpec.RetryPolicy.MaxAttempts));
            taskCmd.Parameters.Add(new NpgsqlParameter("@business_key", NpgsqlDbType.Text) { Value = (object?)seedSpec.BusinessKey ?? DBNull.Value });
            taskCmd.Parameters.AddWithValue("@source_id", seedSpec.SourceId);
            taskCmd.Parameters.AddWithValue("@auth_scope", seedSpec.AuthorizationScope);
            taskCmd.Parameters.AddWithValue("@target_name", seedSpec.TargetName);
            taskCmd.Parameters.AddWithValue("@spec_json", specBytes);
            await taskCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(seedDedupKey.Scope);

        await using (NpgsqlCommand keyCmd = new("""
            INSERT INTO frontier.key_index (
                scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at)
            VALUES (@scope, @hi, @lo, 0, @key, @task_id, @now)
            ON CONFLICT (scope_key, fingerprint_hi, fingerprint_lo, collision_ordinal) DO NOTHING;
            """, conn, tx))
        {
            keyCmd.Parameters.AddWithValue("@scope", scopeKey);
            keyCmd.Parameters.AddWithValue("@hi", fpHi);
            keyCmd.Parameters.AddWithValue("@lo", fpLo);
            keyCmd.Parameters.AddWithValue("@key", seedDedupKey.CanonicalKeyBytes.ToArray());
            keyCmd.Parameters.AddWithValue("@task_id", taskId);
            keyCmd.Parameters.AddWithValue("@now", firedAtUtc);
            await keyCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static TriggerPlanStateRecord ReadPlanState(NpgsqlDataReader reader)
    {
        string planId = reader.GetString(0);
        TenantId tenantId = new(reader.GetString(1));
        SolutionId solutionId = new(reader.GetString(2));
        SpiderId spiderId = new(reader.GetString(3));
        string pkg = reader.GetString(4);
        string ver = reader.GetString(5);
        string hash = reader.GetString(6);
        SpiderVersionId? version = string.IsNullOrEmpty(pkg) || string.IsNullOrEmpty(ver) || string.IsNullOrEmpty(hash)
            ? null
            : new SpiderVersionId(pkg, ver, hash);
        string? cronExpr = reader.IsDBNull(7) ? null : reader.GetString(7);
        TimeSpan? interval = reader.IsDBNull(8) ? null : TimeSpan.FromMilliseconds(reader.GetInt64(8));
        DateTimeOffset? oneShotAt = reader.IsDBNull(9) ? null : reader.GetFieldValue<DateTimeOffset>(9).ToUniversalTime();
        string tzId = reader.GetString(10);
        bool enabled = reader.GetBoolean(11);
        MisfirePolicy misfire = (MisfirePolicy)reader.GetInt32(12);
        OverlapPolicy overlap = (OverlapPolicy)reader.GetInt32(13);
        int maxCatchUp = reader.GetInt32(14);
        IReadOnlyList<DateOnly>? excludedDates = DeserializeExcludedDates(reader.GetString(15));
        long scheduleRevision = reader.GetInt64(16);
        string? idempotencyPrefix = reader.IsDBNull(17) ? null : reader.GetString(17);
        DateTimeOffset? nextFireAt = reader.IsDBNull(18) ? null : reader.GetFieldValue<DateTimeOffset>(18).ToUniversalTime();
        DateTimeOffset? lastFireAt = reader.IsDBNull(19) ? null : reader.GetFieldValue<DateTimeOffset>(19).ToUniversalTime();
        RunId? activeRunId = reader.IsDBNull(20) ? null : new RunId(reader.GetInt64(20));
        DateTimeOffset updatedAt = reader.GetFieldValue<DateTimeOffset>(21).ToUniversalTime();
        string? targetOperation = reader.IsDBNull(22) ? null : reader.GetString(22);
        ReadOnlyMemory<byte>? inputJson = reader.IsDBNull(23) ? null : reader.GetFieldValue<byte[]>(23);
        string sourceId = reader.GetString(24);
        string authorizationScope = reader.GetString(25);
        bool sealInput = reader.GetBoolean(26);
        int rootMaxAttempts = Math.Max(1, reader.GetInt32(27));

        TriggerPlanSpec spec = new(
            planId,
            tenantId,
            spiderId,
            cronExpr,
            interval,
            tzId,
            enabled,
            solutionId,
            version,
            oneShotAt,
            misfire,
            overlap,
            maxCatchUp,
            excludedDates,
            scheduleRevision,
            idempotencyPrefix,
            targetOperation,
            inputJson,
            sourceId,
            authorizationScope,
            sealInput,
            rootMaxAttempts);

        return new TriggerPlanStateRecord(spec, nextFireAt, lastFireAt, activeRunId, updatedAt);
    }

    private static string SerializeExcludedDates(IReadOnlyList<DateOnly>? dates)
    {
        if (dates is null || dates.Count == 0)
        {
            return "[]";
        }

        string[] strings = dates.Select(static d => d.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture)).ToArray();
        return JsonSerializer.Serialize(strings);
    }

    private static IReadOnlyList<DateOnly>? DeserializeExcludedDates(string json)
    {
        if (string.IsNullOrWhiteSpace(json) || json == "[]")
        {
            return null;
        }

        string[]? raw = JsonSerializer.Deserialize<string[]>(json);
        if (raw is null || raw.Length == 0)
        {
            return null;
        }

        List<DateOnly> list = new(raw.Length);
        foreach (string item in raw)
        {
            if (DateOnly.TryParseExact(item, "yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.None, out DateOnly parsed))
            {
                list.Add(parsed);
            }
        }

        return list;
    }
}
