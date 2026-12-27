using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Lifecycle;
using Maguire.Abstractions.Models;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// Embedded SQLite WAL implementation of <see cref="ITriggerStore"/> (<c>TECHNICAL-SPEC.md</c> §8.3, §11.3, <c>A09</c>).
/// Atomically persists <c>(plan_id, scheduled_fire_unix_ms)</c> uniqueness, creates the <c>Run</c> in <c>runtime_run</c>,
/// and advances <c>next_fire_at_unix_ms</c> in one WAL transaction.
/// </summary>
public sealed class SqliteTriggerStore : ITriggerStore, IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly TimeProvider _timeProvider;
    private readonly int _partitionCount;
    private readonly ISpiderPackageExecutor? _embeddedExecutor;
    private readonly ConcurrentDictionary<InMemoryOpKey, (bool IsOpenApi, bool IsRetryable)> _inMemoryOps = new();
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteTriggerStore"/>.
    /// </summary>
    public SqliteTriggerStore(
        string connectionString,
        TimeProvider? timeProvider = null,
        int partitionCount = 1,
        ISpiderPackageExecutor? embeddedExecutor = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(partitionCount, 1);
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
        _timeProvider = timeProvider ?? TimeProvider.System;
        _partitionCount = partitionCount;
        _embeddedExecutor = embeddedExecutor;
    }

    /// <summary>
    /// Registers operation metadata for embedded non-packaged execution when <c>runtime_plugin_version</c> is absent.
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
    /// Configures WAL pragmas and applies schema migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            string planId = plan.PlanId.Trim();
            string nowIso = FormatIso(now);
            string? existingPlanTenant;
            await using (SqliteCommand checkTenant = conn.CreateCommand())
            {
                checkTenant.Transaction = tx;
                checkTenant.CommandText = "SELECT tenant_id FROM runtime_plan WHERE plan_id = @plan_id;";
                checkTenant.Parameters.AddWithValue("@plan_id", planId);
                existingPlanTenant = await checkTenant.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
                if (existingPlanTenant is not null &&
                    !string.Equals(existingPlanTenant, plan.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
                }
            }

            string? ownerTenant;
            await using (SqliteCommand checkOwner = conn.CreateCommand())
            {
                checkOwner.Transaction = tx;
                checkOwner.CommandText = "SELECT tenant_id FROM runtime_plan_ownership WHERE plan_id = @plan_id;";
                checkOwner.Parameters.AddWithValue("@plan_id", planId);
                ownerTenant = await checkOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
            }

            if (ownerTenant is not null)
            {
                if (!string.Equals(ownerTenant, plan.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
                }
            }
            else
            {
                if (existingPlanTenant is null)
                {
                    await using SqliteCommand checkHistory = conn.CreateCommand();
                    checkHistory.Transaction = tx;
                    checkHistory.CommandText = "SELECT 1 FROM runtime_plan_occurrence WHERE plan_id = @plan_id LIMIT 1;";
                    checkHistory.Parameters.AddWithValue("@plan_id", planId);
                    if (await checkHistory.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null)
                    {
                        throw new InvalidOperationException(
                            $"Plan '{plan.PlanId}' has existing unowned execution history and cannot be claimed.");
                    }
                }

                int claimed;
                await using (SqliteCommand claimOwner = conn.CreateCommand())
                {
                    claimOwner.Transaction = tx;
                    claimOwner.CommandText = """
                        INSERT OR IGNORE INTO runtime_plan_ownership (plan_id, tenant_id, created_at_utc)
                        VALUES (@plan_id, @tenant_id, @now);
                        """;
                    claimOwner.Parameters.AddWithValue("@plan_id", planId);
                    claimOwner.Parameters.AddWithValue("@tenant_id", existingPlanTenant ?? plan.TenantId.Value);
                    claimOwner.Parameters.AddWithValue("@now", nowIso);
                    claimed = await claimOwner.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                if (claimed == 0)
                {
                    await using SqliteCommand recheckOwner = conn.CreateCommand();
                    recheckOwner.Transaction = tx;
                    recheckOwner.CommandText = "SELECT tenant_id FROM runtime_plan_ownership WHERE plan_id = @plan_id;";
                    recheckOwner.Parameters.AddWithValue("@plan_id", planId);
                    string? racedOwner = await recheckOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
                    if (!string.Equals(racedOwner, plan.TenantId.Value, StringComparison.Ordinal))
                    {
                        throw new UnauthorizedAccessException($"Plan '{plan.PlanId}' belongs to another tenant.");
                    }
                }
            }

            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                INSERT INTO runtime_plan (
                    plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                    cron_expression, interval_ms, one_shot_at_unix_ms, timezone_id, enabled,
                    misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                    schedule_revision, idempotency_prefix, next_fire_at_unix_ms, last_fire_at_unix_ms, active_run_id, updated_at_utc,
                    target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts)
                VALUES (
                    @plan_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                    @cron_expression, @interval_ms, @one_shot_at, @timezone_id, @enabled,
                    @misfire_policy, @overlap_policy, @max_catchup_count, @excluded_dates_json,
                    @schedule_revision, @idempotency_prefix, @next_fire_at, NULL, NULL, @updated_at,
                    @target_operation, @input_json, @source_id, @authorization_scope, @seal_input, @root_max_attempts)
                ON CONFLICT (plan_id) DO UPDATE
                    SET solution_id = excluded.solution_id,
                        spider_id = excluded.spider_id,
                        package_id = excluded.package_id,
                        spider_version = excluded.spider_version,
                        content_hash = excluded.content_hash,
                        cron_expression = excluded.cron_expression,
                        interval_ms = excluded.interval_ms,
                        one_shot_at_unix_ms = excluded.one_shot_at_unix_ms,
                        timezone_id = excluded.timezone_id,
                        enabled = excluded.enabled,
                        misfire_policy = excluded.misfire_policy,
                        overlap_policy = excluded.overlap_policy,
                        max_catchup_count = excluded.max_catchup_count,
                        excluded_dates_json = excluded.excluded_dates_json,
                        schedule_revision = excluded.schedule_revision,
                        idempotency_prefix = excluded.idempotency_prefix,
                        next_fire_at_unix_ms = excluded.next_fire_at_unix_ms,
                        updated_at_utc = excluded.updated_at_utc,
                        target_operation = excluded.target_operation,
                        input_json = excluded.input_json,
                        source_id = excluded.source_id,
                        authorization_scope = excluded.authorization_scope,
                        seal_input = excluded.seal_input,
                        root_max_attempts = excluded.root_max_attempts
                WHERE runtime_plan.tenant_id = excluded.tenant_id;
                """;
            cmd.Parameters.AddWithValue("@plan_id", planId);
            cmd.Parameters.AddWithValue("@tenant_id", plan.TenantId.Value);
            cmd.Parameters.AddWithValue("@solution_id", solutionId.Value);
            cmd.Parameters.AddWithValue("@spider_id", plan.SpiderId.Value);
            cmd.Parameters.AddWithValue("@package_id", version?.PackageId ?? string.Empty);
            cmd.Parameters.AddWithValue("@spider_version", version?.Version ?? string.Empty);
            cmd.Parameters.AddWithValue("@content_hash", version?.ContentHash ?? string.Empty);
            cmd.Parameters.AddWithValue("@cron_expression", (object?)plan.CronExpression ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@interval_ms", plan.Interval.HasValue ? (long)plan.Interval.Value.TotalMilliseconds : DBNull.Value);
            cmd.Parameters.AddWithValue("@one_shot_at", plan.OneShotAtUtc.HasValue ? plan.OneShotAtUtc.Value.ToUnixTimeMilliseconds() : DBNull.Value);
            cmd.Parameters.AddWithValue("@timezone_id", plan.TimeZoneId);
            cmd.Parameters.AddWithValue("@enabled", plan.Enabled ? 1 : 0);
            cmd.Parameters.AddWithValue("@misfire_policy", (int)plan.MisfirePolicy);
            cmd.Parameters.AddWithValue("@overlap_policy", (int)plan.OverlapPolicy);
            cmd.Parameters.AddWithValue("@max_catchup_count", Math.Max(1, plan.MaxCatchUpCount));
            cmd.Parameters.AddWithValue("@excluded_dates_json", SerializeExcludedDates(plan.ExcludedDates));
            cmd.Parameters.AddWithValue("@schedule_revision", plan.ScheduleRevision);
            cmd.Parameters.AddWithValue("@idempotency_prefix", (object?)plan.IdempotencyPrefix ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@next_fire_at", initialNextFireAtUtc.HasValue ? initialNextFireAtUtc.Value.ToUnixTimeMilliseconds() : DBNull.Value);
            cmd.Parameters.AddWithValue("@updated_at", nowIso);
            cmd.Parameters.AddWithValue("@target_operation", string.IsNullOrWhiteSpace(plan.TargetOperation) ? DBNull.Value : plan.TargetOperation.Trim());
            cmd.Parameters.AddWithValue("@input_json", plan.InputUtf8Json is { IsEmpty: false } mem ? mem.ToArray() : DBNull.Value);
            cmd.Parameters.AddWithValue("@source_id", string.IsNullOrWhiteSpace(plan.SourceId) ? "scheduled" : plan.SourceId.Trim());
            cmd.Parameters.AddWithValue("@authorization_scope", string.IsNullOrWhiteSpace(plan.AuthorizationScope) ? "default" : plan.AuthorizationScope.Trim());
            cmd.Parameters.AddWithValue("@seal_input", plan.SealInput ? 1 : 0);
            cmd.Parameters.AddWithValue("@root_max_attempts", Math.Max(1, plan.RootMaxAttempts));
            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            if (rows == 0)
            {
                throw new InvalidOperationException(
                    $"Plan '{plan.PlanId}' conflicts with an existing plan owned by another tenant.");
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<TenantId?> GetPlanOwnerTenantAsync(string planId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = "SELECT tenant_id FROM runtime_plan_ownership WHERE plan_id = @plan_id;";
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at_unix_ms, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at_unix_ms, last_fire_at_unix_ms, active_run_id, updated_at_utc,
                   target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
            FROM runtime_plan
            WHERE plan_id = @plan_id;
            """;
        cmd.Parameters.AddWithValue("@plan_id", planId.Trim());

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        long nowMs = utcNow.ToUnixTimeMilliseconds();
        List<TriggerPlanStateRecord> results = [];

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                   cron_expression, interval_ms, one_shot_at_unix_ms, timezone_id, enabled,
                   misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                   schedule_revision, idempotency_prefix, next_fire_at_unix_ms, last_fire_at_unix_ms, active_run_id, updated_at_utc,
                   target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
            FROM runtime_plan
            WHERE enabled = 1
              AND next_fire_at_unix_ms IS NOT NULL
              AND next_fire_at_unix_ms <= @now_ms
            ORDER BY next_fire_at_unix_ms ASC, plan_id ASC
            LIMIT @limit;
            """;
        cmd.Parameters.AddWithValue("@now_ms", nowMs);
        cmd.Parameters.AddWithValue("@limit", maxPlans);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.CommandText = """
                UPDATE runtime_plan
                SET enabled = @enabled,
                    updated_at_utc = @now
                WHERE plan_id = @plan_id;
                """;
            cmd.Parameters.AddWithValue("@plan_id", planId.Trim());
            cmd.Parameters.AddWithValue("@enabled", enabled ? 1 : 0);
            cmd.Parameters.AddWithValue("@now", FormatIso(now));
            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return rows > 0;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeletePlanAsync(
        string planId,
        TenantId tenantId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(planId);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                DELETE FROM runtime_plan
                WHERE plan_id = @plan_id
                  AND tenant_id = @tenant_id;
                """;
            cmd.Parameters.AddWithValue("@plan_id", planId.Trim());
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
            int rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return rows > 0;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<TriggeredOccurrenceRecord?> TryFireOccurrenceAsync(
        TriggerFireRequest request,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        DateTimeOffset scheduledUtc = request.ScheduledFireUtc.ToUniversalTime();
        long scheduledMs = scheduledUtc.ToUnixTimeMilliseconds();
        DateTimeOffset firedAtUtc = request.FiredAtUtc.ToUniversalTime();
        long? nextFireMs = request.NextFireAtUtc?.ToUnixTimeMilliseconds();

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            bool enabled = false;
            long scheduleRev = 0;
            long? activeRunId = null;
            string planPackageId = string.Empty;
            string planSpiderVersion = string.Empty;
            string planContentHash = string.Empty;
            string? targetOperation = null;
            byte[]? seedInputJson = null;
            string planSourceId = "scheduled";
            string planAuthScope = "default";
            bool planSealInput = true;
            int planRootMaxAttempts = 3;

            await using (SqliteCommand selectPlan = conn.CreateCommand())
            {
                selectPlan.Transaction = tx;
                selectPlan.CommandText = """
                    SELECT enabled, schedule_revision, active_run_id, package_id, spider_version, content_hash,
                           target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
                    FROM runtime_plan
                    WHERE plan_id = @plan_id;
                    """;
                selectPlan.Parameters.AddWithValue("@plan_id", request.PlanId);
                await using SqliteDataReader reader = await selectPlan.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (!await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    await reader.CloseAsync().ConfigureAwait(false);
                    await tx.RollbackAsync(ct).ConfigureAwait(false);
                    return null;
                }

                enabled = reader.GetInt32(0) != 0;
                scheduleRev = reader.GetInt64(1);
                activeRunId = reader.IsDBNull(2) ? null : reader.GetInt64(2);
                planPackageId = reader.GetString(3);
                planSpiderVersion = reader.GetString(4);
                planContentHash = reader.GetString(5);
                targetOperation = reader.IsDBNull(6) ? null : reader.GetString(6);
                seedInputJson = reader.IsDBNull(7) ? null : reader.GetFieldValue<byte[]>(7);
                planSourceId = reader.GetString(8);
                planAuthScope = reader.GetString(9);
                planSealInput = reader.GetInt32(10) != 0;
                planRootMaxAttempts = Math.Max(1, reader.GetInt32(11));
            }

            if ((!enabled && !request.AllowDisabledPlan) || scheduleRev != request.ExpectedScheduleRevision)
            {
                await tx.RollbackAsync(ct).ConfigureAwait(false);
                return null;
            }

            string fireId = TriggerPlanFireId.Format(request.PlanId, scheduledUtc);

            await using (SqliteCommand insertOcc = conn.CreateCommand())
            {
                insertOcc.Transaction = tx;
                insertOcc.CommandText = """
                    INSERT OR IGNORE INTO runtime_plan_occurrence (
                        plan_id, scheduled_fire_unix_ms, run_id, replaced_run_id, status, fired_at_utc, fire_id, reason)
                    VALUES (@plan_id, @scheduled_ms, NULL, NULL, 'Pending', @fired_at, @fire_id, NULL);
                    """;
                insertOcc.Parameters.AddWithValue("@plan_id", request.PlanId);
                insertOcc.Parameters.AddWithValue("@scheduled_ms", scheduledMs);
                insertOcc.Parameters.AddWithValue("@fired_at", FormatIso(firedAtUtc));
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
                await using SqliteCommand checkRun = conn.CreateCommand();
                checkRun.Transaction = tx;
                checkRun.CommandText = "SELECT state FROM runtime_run WHERE run_id = @run_id;";
                checkRun.Parameters.AddWithValue("@run_id", activeRunId.Value);
                object? stateObj = await checkRun.ExecuteScalarAsync(ct).ConfigureAwait(false);
                if (stateObj is long stateLong)
                {
                    RunState runState = (RunState)(int)stateLong;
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
                        string firedIso = FormatIso(firedAtUtc);
                        await using (SqliteCommand cancelRun = conn.CreateCommand())
                        {
                            cancelRun.Transaction = tx;
                            cancelRun.CommandText = """
                                UPDATE runtime_run
                                SET state = @cancelled_state,
                                    command_revision = command_revision + 1,
                                    terminal_at = COALESCE(terminal_at, @now),
                                    updated_at_utc = @now
                                WHERE run_id = @run_id;
                                """;
                            cancelRun.Parameters.AddWithValue("@cancelled_state", (int)RunState.Cancelled);
                            cancelRun.Parameters.AddWithValue("@now", firedIso);
                            cancelRun.Parameters.AddWithValue("@run_id", activeRunId.Value);
                            await cancelRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        }

                        // O(active) cancel: immediately fence Leased/Running tasks; queued/retry tasks are fenced by
                        // runtime_run.state = Cancelled and lazily swept without locking millions of queued rows.
                        await using (SqliteCommand cancelTasks = conn.CreateCommand())
                        {
                            cancelTasks.Transaction = tx;
                            cancelTasks.CommandText = """
                                UPDATE runtime_task
                                SET state = @cancelled_task_state,
                                    lease_owner = NULL,
                                    lease_owner_incarnation = NULL,
                                    lease_epoch = lease_epoch + 1,
                                    lease_until_unix_ms = NULL,
                                    updated_at_utc = @now
                                WHERE run_id = @run_id
                                  AND state IN (@leased, @running);
                                """;
                            cancelTasks.Parameters.AddWithValue("@cancelled_task_state", (int)TaskState.Cancelled);
                            cancelTasks.Parameters.AddWithValue("@now", firedIso);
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

                    RunId allocatedRunId = request.RunRequest.RunId ?? new RunId(await AllocateIdInTxAsync(conn, tx, "run", ct).ConfigureAwait(false));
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
                    string nowIso = FormatIso(firedAtUtc);

                    await using SqliteCommand insertRun = conn.CreateCommand();
                    insertRun.Transaction = tx;
                    insertRun.CommandText = """
                        INSERT INTO runtime_run (
                            run_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                            state, pause_mode, generation, command_revision, is_input_sealed, idempotency_key,
                            discovered_count, duplicate_count, created_at_utc, updated_at_utc,
                            started_at, terminal_at, source_kind, plan_id)
                        VALUES (
                            @run_id, @tenant_id, @solution_id, @spider_id, @package_id, @spider_version, @content_hash,
                            @state, NULL, @generation, @command_revision, @is_input_sealed, @idempotency_key,
                            @discovered_count, 0, @now, @now,
                            @started_at, NULL, @source_kind, @plan_id);
                        """;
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
                    insertRun.Parameters.AddWithValue("@is_input_sealed", effectiveSealed ? 1 : 0);
                    insertRun.Parameters.AddWithValue("@idempotency_key", (object?)idem ?? DBNull.Value);
                    insertRun.Parameters.AddWithValue("@discovered_count", initialDiscovered);
                    insertRun.Parameters.AddWithValue("@now", nowIso);
                    insertRun.Parameters.AddWithValue("@started_at", effectiveInitialState == RunState.Running ? nowIso : DBNull.Value);
                    insertRun.Parameters.AddWithValue("@source_kind", effectiveSourceKind);
                    insertRun.Parameters.AddWithValue("@plan_id", effectivePlanId);
                    await insertRun.ExecuteNonQueryAsync(ct).ConfigureAwait(false);

                    if (hasSeedOp)
                    {
                        await InsertScheduledSeedTaskInTxAsync(
                            conn,
                            tx,
                            allocatedRunId,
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

            await using (SqliteCommand updateOcc = conn.CreateCommand())
            {
                updateOcc.Transaction = tx;
                updateOcc.CommandText = """
                    UPDATE runtime_plan_occurrence
                    SET run_id = @run_id,
                        replaced_run_id = @replaced_run_id,
                        status = @status,
                        reason = @reason,
                        fire_id = @fire_id
                    WHERE plan_id = @plan_id AND scheduled_fire_unix_ms = @scheduled_ms;
                    """;
                updateOcc.Parameters.AddWithValue("@plan_id", request.PlanId);
                updateOcc.Parameters.AddWithValue("@scheduled_ms", scheduledMs);
                updateOcc.Parameters.AddWithValue("@run_id", createdRunId.HasValue ? createdRunId.Value.Value : DBNull.Value);
                updateOcc.Parameters.AddWithValue("@replaced_run_id", replacedRunId.HasValue ? replacedRunId.Value.Value : DBNull.Value);
                updateOcc.Parameters.AddWithValue("@status", status);
                updateOcc.Parameters.AddWithValue("@reason", (object?)reason ?? DBNull.Value);
                updateOcc.Parameters.AddWithValue("@fire_id", fireId);
                await updateOcc.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (request.AdvancePlanCursor)
            {
                await using SqliteCommand updatePlan = conn.CreateCommand();
                updatePlan.Transaction = tx;
                updatePlan.CommandText = """
                    UPDATE runtime_plan
                    SET last_fire_at_unix_ms = @last_fire_at,
                        next_fire_at_unix_ms = @next_fire_at,
                        active_run_id = @active_run_id,
                        enabled = CASE WHEN @mark_completed = 1 THEN 0 ELSE enabled END,
                        updated_at_utc = @updated_at
                    WHERE plan_id = @plan_id;
                    """;
                updatePlan.Parameters.AddWithValue("@plan_id", request.PlanId);
                updatePlan.Parameters.AddWithValue("@last_fire_at", scheduledMs);
                updatePlan.Parameters.AddWithValue("@next_fire_at", nextFireMs.HasValue ? nextFireMs.Value : DBNull.Value);
                updatePlan.Parameters.AddWithValue("@active_run_id", nextActiveRunId.HasValue ? nextActiveRunId.Value.Value : DBNull.Value);
                updatePlan.Parameters.AddWithValue("@mark_completed", request.MarkPlanCompleted ? 1 : 0);
                updatePlan.Parameters.AddWithValue("@updated_at", FormatIso(firedAtUtc));
                await updatePlan.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            else if (createdRunId.HasValue)
            {
                await using SqliteCommand updateActiveRun = conn.CreateCommand();
                updateActiveRun.Transaction = tx;
                updateActiveRun.CommandText = """
                    UPDATE runtime_plan
                    SET active_run_id = @active_run_id,
                        updated_at_utc = @updated_at
                    WHERE plan_id = @plan_id;
                    """;
                updateActiveRun.Parameters.AddWithValue("@plan_id", request.PlanId);
                updateActiveRun.Parameters.AddWithValue("@active_run_id", createdRunId.Value.Value);
                updateActiveRun.Parameters.AddWithValue("@updated_at", FormatIso(firedAtUtc));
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
        finally
        {
            _writeGate.Release();
        }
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        List<TriggerPlanStateRecord> plans = [];
        await using (SqliteCommand cmd = conn.CreateCommand())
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

            if (query.TenantId.HasValue)
            {
                where.Add("tenant_id = @tenant_id");
                cmd.Parameters.AddWithValue("@tenant_id", query.TenantId.Value.Value);
            }

            if (query.SpiderId.HasValue)
            {
                where.Add("spider_id = @spider_id");
                cmd.Parameters.AddWithValue("@spider_id", query.SpiderId.Value.Value);
            }

            if (query.Enabled.HasValue)
            {
                where.Add("enabled = @enabled");
                cmd.Parameters.AddWithValue("@enabled", query.Enabled.Value ? 1 : 0);
            }

            if (cursorPlanId is not null)
            {
                where.Add("plan_id > @cursor");
                cmd.Parameters.AddWithValue("@cursor", cursorPlanId);
            }

            string whereSql = where.Count > 0 ? $"WHERE {string.Join(" AND ", where)}" : string.Empty;
            cmd.CommandText = $"""
                SELECT plan_id, tenant_id, solution_id, spider_id, package_id, spider_version, content_hash,
                       cron_expression, interval_ms, one_shot_at_unix_ms, timezone_id, enabled,
                       misfire_policy, overlap_policy, max_catchup_count, excluded_dates_json,
                       schedule_revision, idempotency_prefix, next_fire_at_unix_ms, last_fire_at_unix_ms, active_run_id, updated_at_utc,
                       target_operation, input_json, source_id, authorization_scope, seal_input, root_max_attempts
                FROM runtime_plan
                {whereSql}
                ORDER BY plan_id ASC
                LIMIT @limit_plus_one;
                """;
            cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

            await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            await using SqliteCommand occCmd = conn.CreateCommand();
            List<string> inParams = new(plans.Count);
            for (int i = 0; i < plans.Count; i++)
            {
                string pName = $"@pid{i}";
                inParams.Add(pName);
                occCmd.Parameters.AddWithValue(pName, plans[i].Plan.PlanId);
            }

            occCmd.CommandText = $"""
                SELECT plan_id, status, reason, run_id, fired_at_utc
                FROM (
                    SELECT plan_id, status, reason, run_id, fired_at_utc,
                           ROW_NUMBER() OVER (PARTITION BY plan_id ORDER BY scheduled_fire_unix_ms DESC) AS rn
                    FROM runtime_plan_occurrence
                    WHERE plan_id IN ({string.Join(", ", inParams)})
                )
                WHERE rn = 1;
                """;

            await using SqliteDataReader occReader = await occCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await occReader.ReadAsync(ct).ConfigureAwait(false))
            {
                latestByPlan[occReader.GetString(0)] = (
                    occReader.GetString(1),
                    occReader.IsDBNull(2) ? null : occReader.GetString(2),
                    occReader.IsDBNull(3) ? null : new RunId(occReader.GetInt64(3)),
                    DateTimeOffset.Parse(occReader.GetString(4), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime());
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
        long? cursorMs = DecodeExecutionCursor(cursor, scopeHash);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT plan_id, scheduled_fire_unix_ms, fired_at_utc, status, reason, run_id, replaced_run_id, fire_id
            FROM runtime_plan_occurrence
            WHERE plan_id = @plan_id
              AND (@from_ms IS NULL OR scheduled_fire_unix_ms >= @from_ms)
              AND (@to_ms IS NULL OR scheduled_fire_unix_ms < @to_ms)
              AND (@cursor_ms IS NULL OR scheduled_fire_unix_ms < @cursor_ms)
            ORDER BY scheduled_fire_unix_ms DESC
            LIMIT @limit_plus_one;
            """;
        cmd.Parameters.AddWithValue("@plan_id", trimmedPlanId);
        cmd.Parameters.AddWithValue("@from_ms", from.HasValue ? from.Value.ToUnixTimeMilliseconds() : DBNull.Value);
        cmd.Parameters.AddWithValue("@to_ms", to.HasValue ? to.Value.ToUnixTimeMilliseconds() : DBNull.Value);
        cmd.Parameters.AddWithValue("@cursor_ms", cursorMs.HasValue ? cursorMs.Value : DBNull.Value);
        cmd.Parameters.AddWithValue("@limit_plus_one", clampedLimit + 1);

        List<PlanExecutionRecord> rows = [];
        await using (SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                string rowPlanId = reader.GetString(0);
                DateTimeOffset scheduled = DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(1)).ToUniversalTime();
                DateTimeOffset fired = DateTimeOffset.Parse(reader.GetString(2), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind).ToUniversalTime();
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
            ? EncodeExecutionCursor(rows[^1].ScheduledAtUtc.ToUnixTimeMilliseconds(), scopeHash)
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
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
    }

    private static string ComputeExecutionsScopeHash(string planId, DateTimeOffset? fromUtc, DateTimeOffset? toUtc)
    {
        string raw = string.Join(
            '|',
            planId,
            fromUtc?.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture) ?? string.Empty,
            toUtc?.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture) ?? string.Empty);
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(raw)));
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

    private static string EncodeExecutionCursor(long ms, string scopeHash)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(new ExecutionCursorPayload(ms, scopeHash));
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
    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _writeGate.Dispose();
        }

        return ValueTask.CompletedTask;
    }

    private async ValueTask<SqliteConnection> OpenConfiguredConnectionAsync(CancellationToken ct)
    {
        SqliteConnection conn = new(_connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await SqliteDatabaseMigrator.ConfigureConnectionPragmasAsync(conn, ct).ConfigureAwait(false);
        return conn;
    }

    private static async ValueTask<long> AllocateIdInTxAsync(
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
        object? result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(result, CultureInfo.InvariantCulture);
    }

    private static async ValueTask<(bool IsActive, bool FoundRow, string? ManifestJson, string? OpsMetadataJson)> CheckPinnedVersionActiveInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        SpiderVersionId versionId,
        bool hasRegisteredVersionsForSpider,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT lifecycle_state, manifest_json, operations_metadata_json
            FROM runtime_plugin_version
            WHERE package_id = @package_id
              AND version = @version
              AND content_hash = @content_hash;
            """;
        cmd.Parameters.AddWithValue("@package_id", versionId.PackageId);
        cmd.Parameters.AddWithValue("@version", versionId.Version);
        cmd.Parameters.AddWithValue("@content_hash", versionId.ContentHash);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return (!hasRegisteredVersionsForSpider, false, null, null);
        }

        PluginLifecycleState state = (PluginLifecycleState)reader.GetInt32(0);
        string manifestJson = reader.GetString(1);
        string? opsMetaJson = reader.IsDBNull(2) ? null : reader.GetString(2);
        return (state == PluginLifecycleState.Active, true, manifestJson, opsMetaJson);
    }

    private static async ValueTask<bool> HasAnyRegisteredSpiderVersionInTxAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        SpiderId spiderId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT spider_ids_json
            FROM runtime_plugin_version
            WHERE is_dev_session = 0;
            """;

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        SqliteConnection conn,
        SqliteTransaction tx,
        SpiderId spiderId,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            SELECT package_id, version, content_hash, spider_ids_json, manifest_json, operations_metadata_json
            FROM runtime_plugin_version
            WHERE lifecycle_state = @active
              AND is_dev_session = 0
            ORDER BY is_default_active DESC, revision DESC;
            """;
        cmd.Parameters.AddWithValue("@active", (int)PluginLifecycleState.Active);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
        SqliteConnection conn,
        SqliteTransaction tx,
        RunId runId,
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
        long taskId = await AllocateIdInTxAsync(conn, tx, "task", ct).ConfigureAwait(false);
        int partitionCount = Math.Max(1, configuredPartitionCount);
        await using (SqliteCommand partCmd = conn.CreateCommand())
        {
            partCmd.Transaction = tx;
            partCmd.CommandText = "SELECT COALESCE(MAX(partition_id) + 1, 1) FROM cluster_partition;";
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
        string nowIso = FormatIso(firedAtUtc);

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
                    0, NULL, 0, @max_attempts, @business_key,
                    @source_id, @auth_scope, NULL, @target_name, 'plan.trigger',
                    @spec_json, NULL, NULL, NULL, NULL, @now_iso, @now_iso);
                """;
            taskCmd.Parameters.AddWithValue("@task_id", taskId);
            taskCmd.Parameters.AddWithValue("@partition_id", partitionId);
            taskCmd.Parameters.AddWithValue("@run_id", runId.Value);
            taskCmd.Parameters.AddWithValue("@task_kind", (int)TaskKind.Operation);
            taskCmd.Parameters.AddWithValue("@ready", (int)TaskState.Ready);
            taskCmd.Parameters.AddWithValue("@now_ms", firedAtUtc.ToUnixTimeMilliseconds());
            taskCmd.Parameters.AddWithValue("@max_attempts", Math.Max(1, seedSpec.RetryPolicy.MaxAttempts));
            taskCmd.Parameters.AddWithValue("@business_key", (object?)seedSpec.BusinessKey ?? DBNull.Value);
            taskCmd.Parameters.AddWithValue("@source_id", seedSpec.SourceId);
            taskCmd.Parameters.AddWithValue("@auth_scope", seedSpec.AuthorizationScope);
            taskCmd.Parameters.AddWithValue("@target_name", seedSpec.TargetName);
            taskCmd.Parameters.AddWithValue("@spec_json", specBytes);
            taskCmd.Parameters.AddWithValue("@now_iso", nowIso);
            await taskCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        string scopeKey = TaskSpecJsonCodec.EncodeDedupScope(seedDedupKey.Scope);

        await using (SqliteCommand keyCmd = conn.CreateCommand())
        {
            keyCmd.Transaction = tx;
            keyCmd.CommandText = """
                INSERT OR IGNORE INTO frontier_key_index (
                    scope_hash, fingerprint_hi, fingerprint_lo, collision_ordinal, canonical_key, task_id, created_at_utc)
                VALUES (@scope, @hi, @lo, 0, @key, @task_id, @now_iso);
                """;
            keyCmd.Parameters.AddWithValue("@scope", scopeKey);
            keyCmd.Parameters.AddWithValue("@hi", fpHi);
            keyCmd.Parameters.AddWithValue("@lo", fpLo);
            keyCmd.Parameters.AddWithValue("@key", seedDedupKey.CanonicalKeyBytes.ToArray());
            keyCmd.Parameters.AddWithValue("@task_id", taskId);
            keyCmd.Parameters.AddWithValue("@now_iso", nowIso);
            await keyCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
    }

    private static TriggerPlanStateRecord ReadPlanState(SqliteDataReader reader)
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
        DateTimeOffset? oneShotAt = reader.IsDBNull(9) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(9));
        string tzId = reader.GetString(10);
        bool enabled = reader.GetInt32(11) != 0;
        MisfirePolicy misfire = (MisfirePolicy)reader.GetInt32(12);
        OverlapPolicy overlap = (OverlapPolicy)reader.GetInt32(13);
        int maxCatchUp = reader.GetInt32(14);
        IReadOnlyList<DateOnly>? excludedDates = DeserializeExcludedDates(reader.GetString(15));
        long scheduleRevision = reader.GetInt64(16);
        string? idempotencyPrefix = reader.IsDBNull(17) ? null : reader.GetString(17);
        DateTimeOffset? nextFireAt = reader.IsDBNull(18) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(18));
        DateTimeOffset? lastFireAt = reader.IsDBNull(19) ? null : DateTimeOffset.FromUnixTimeMilliseconds(reader.GetInt64(19));
        RunId? activeRunId = reader.IsDBNull(20) ? null : new RunId(reader.GetInt64(20));
        DateTimeOffset updatedAt = DateTimeOffset.Parse(reader.GetString(21), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);
        string? targetOperation = reader.IsDBNull(22) ? null : reader.GetString(22);
        ReadOnlyMemory<byte>? inputJson = reader.IsDBNull(23) ? null : reader.GetFieldValue<byte[]>(23);
        string sourceId = reader.GetString(24);
        string authorizationScope = reader.GetString(25);
        bool sealInput = reader.GetInt32(26) != 0;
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

    private static string FormatIso(DateTimeOffset value) =>
        value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);

    private static string SerializeExcludedDates(IReadOnlyList<DateOnly>? dates)
    {
        if (dates is null || dates.Count == 0)
        {
            return "[]";
        }

        string[] strings = dates.Select(static d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)).ToArray();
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
            if (DateOnly.TryParseExact(item, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out DateOnly parsed))
            {
                list.Add(parsed);
            }
        }

        return list;
    }
}
