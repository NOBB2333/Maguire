using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Npgsql;
using NpgsqlTypes;

namespace Maguire.Persistence.PostgreSql;

/// <summary>
/// Authoritative PostgreSQL 16 implementation of <see cref="IOutboxStore"/>, <see cref="IInboxStore"/>,
/// and <see cref="ISubscriptionStore"/> backed by <c>events.outbox</c>, <c>events.inbox</c>,
/// <c>events.subscription</c>, and <c>events.delivery</c> (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class PostgresDeliveryStore : IOutboxStore, IInboxStore, ISubscriptionStore, IAsyncDisposable
{
    private static readonly TimeSpan ClaimLeaseDuration = TimeSpan.FromSeconds(30);

    private readonly NpgsqlDataSource _dataSource;
    private readonly bool _ownsDataSource;
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="PostgresDeliveryStore"/>.
    /// </summary>
    public PostgresDeliveryStore(string connectionString)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _ownsDataSource = true;
    }

    /// <summary>
    /// Initializes a new <see cref="PostgresDeliveryStore"/> wrapping an existing <see cref="NpgsqlDataSource"/>.
    /// </summary>
    public PostgresDeliveryStore(NpgsqlDataSource dataSource)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        _dataSource = dataSource;
        _ownsDataSource = false;
    }

    /// <inheritdoc />
    public bool SupportsPerSubscriptionTracking => true;

    /// <inheritdoc />
    public bool SupportsTwoPhaseProcessing => true;

    /// <summary>
    /// Applies idempotent Schema V10 migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        PostgresDatabaseMigrator.MigrateAsync(_dataSource, ct);

    /// <inheritdoc />
    public ValueTask EnqueueAsync(
        EventId eventId,
        RunId runId,
        GlobalTaskId taskId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        CancellationToken ct = default) =>
        EnqueueAsync(eventId, runId, taskId, eventType, payloadUtf8Json, tenantId: null, ct);

    /// <inheritdoc />
    public async ValueTask EnqueueAsync(
        EventId eventId,
        RunId runId,
        GlobalTaskId taskId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        TenantId? tenantId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);

        string? explicitTenant = tenantId is { } t && !string.IsNullOrWhiteSpace(t.Value)
            ? t.Value
            : null;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        string? runTenantId = null;
        await using (NpgsqlCommand runCmd = new("""
            SELECT tenant_id
            FROM runtime.run
            WHERE run_id = @run_id
            FOR SHARE;
            """, conn, tx))
        {
            runCmd.Parameters.AddWithValue("@run_id", runId.Value);
            object? runObj = await runCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (runObj is string runTenantStr && !string.IsNullOrWhiteSpace(runTenantStr))
            {
                runTenantId = runTenantStr;
            }
        }

        string? effectiveTenant;
        if (runTenantId is not null)
        {
            if (explicitTenant is not null &&
                !string.Equals(explicitTenant, runTenantId, StringComparison.Ordinal))
            {
                throw new UnauthorizedAccessException(
                    $"Explicit outbox tenantId '{explicitTenant}' conflicts with authoritative runtime.run tenant '{runTenantId}'.");
            }

            effectiveTenant = runTenantId;
        }
        else
        {
            effectiveTenant = explicitTenant;
        }

        await using (NpgsqlCommand cmd = new("""
            INSERT INTO events.outbox (
                event_id, run_id, task_id, tenant_id, event_type, payload_json, delivery_state, attempts, available_at, created_at, claim_epoch)
            VALUES (
                @event_id, @run_id, @task_id, @tenant_id,
                @event_type, @payload, 0, 0, clock_timestamp(), clock_timestamp(), 0)
            ON CONFLICT (event_id) DO NOTHING;
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@event_id", eventId.Value);
            cmd.Parameters.AddWithValue("@run_id", runId.Value);
            cmd.Parameters.AddWithValue("@task_id", taskId.Value);
            cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = (object?)effectiveTenant ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@event_type", eventType.Trim());
            cmd.Parameters.AddWithValue("@payload", payloadUtf8Json.ToArray());
            await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask<IReadOnlyList<OutboxEventRecord>> ClaimDueAsync(
        int maxBatch,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        ClaimDueAsync(maxBatch, utcNow, ClaimLeaseDuration, ct);

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<OutboxEventRecord>> ClaimDueAsync(
        int maxBatch,
        DateTimeOffset utcNow,
        TimeSpan claimLeaseDuration,
        CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatch);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(claimLeaseDuration, TimeSpan.Zero);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            WITH due AS (
                SELECT o.event_id
                FROM events.outbox o
                WHERE (o.delivery_state IN (0, 2) OR (o.delivery_state = 4 AND o.available_at <= clock_timestamp()))
                  AND o.available_at <= clock_timestamp()
                ORDER BY o.available_at ASC, o.event_id ASC
                LIMIT @max_batch
                FOR UPDATE OF o SKIP LOCKED
            ),
            claimed AS (
                UPDATE events.outbox o
                SET delivery_state = 4,
                    available_at = clock_timestamp() + @lease_duration,
                    claim_epoch = o.claim_epoch + 1,
                    updated_at = clock_timestamp()
                FROM due
                WHERE o.event_id = due.event_id
                RETURNING o.event_id, o.run_id, o.task_id, o.event_type, o.payload_json,
                          o.delivery_state, o.attempts, o.available_at, o.created_at, o.last_error, o.tenant_id, o.claim_epoch
            )
            SELECT c.event_id, c.run_id, c.task_id, c.event_type, c.payload_json,
                   c.delivery_state, c.attempts, c.available_at, c.created_at, c.last_error,
                   CASE
                       WHEN r.tenant_id IS NOT NULL THEN
                           CASE WHEN c.tenant_id IS NOT NULL AND c.tenant_id <> r.tenant_id THEN NULL ELSE r.tenant_id END
                       ELSE c.tenant_id
                   END AS resolved_tenant_id,
                   c.claim_epoch
            FROM claimed c
            LEFT JOIN runtime.run r ON r.run_id = c.run_id
            ORDER BY c.event_id ASC;
            """, conn, tx);
        cmd.Parameters.Add(new NpgsqlParameter("@lease_duration", NpgsqlDbType.Interval) { Value = claimLeaseDuration });
        cmd.Parameters.AddWithValue("@max_batch", maxBatch);

        List<OutboxEventRecord> list = [];
        await using (NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false))
        {
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                list.Add(MapOutbox(reader));
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return list;
    }

    /// <inheritdoc />
    public async ValueTask<bool> IsClaimActiveAsync(
        EventId eventId,
        long claimEpoch,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT 1
            FROM events.outbox
            WHERE event_id = @event_id
              AND claim_epoch = @claim_epoch
              AND delivery_state = 4
              AND available_at > clock_timestamp();
            """, conn);
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        cmd.Parameters.AddWithValue("@claim_epoch", claimEpoch);
        object? result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is not null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyDictionary<string, OutboxSubscriptionTargetState>> GetSubscriptionStatesAsync(
        EventId eventId,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT subscription_id, delivery_state, attempts, available_at, last_error
            FROM events.outbox_target
            WHERE event_id = @event_id;
            """, conn);
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);

        Dictionary<string, OutboxSubscriptionTargetState> states = new(StringComparer.Ordinal);
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string subId = reader.GetString(0);
            states[subId] = new OutboxSubscriptionTargetState(
                subId,
                (OutboxDeliveryState)reader.GetInt32(1),
                reader.GetInt32(2),
                reader.GetFieldValue<DateTimeOffset>(3),
                reader.IsDBNull(4) ? null : reader.GetString(4));
        }

        return states;
    }

    /// <inheritdoc />
    public ValueTask RecordSubscriptionAttemptAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        DateTimeOffset? nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        RecordSubscriptionAttemptCoreAsync(
            eventId,
            expectedClaimEpoch: null,
            subscriptionId,
            attemptNumber,
            status,
            nextRetryAtUtc,
            errorMessage,
            utcNow,
            ct);

    /// <inheritdoc />
    public ValueTask RecordSubscriptionAttemptAsync(
        EventId eventId,
        long claimEpoch,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        DateTimeOffset? nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        RecordSubscriptionAttemptCoreAsync(
            eventId,
            expectedClaimEpoch: claimEpoch,
            subscriptionId,
            attemptNumber,
            status,
            nextRetryAtUtc,
            errorMessage,
            utcNow,
            ct);

    private async ValueTask RecordSubscriptionAttemptCoreAsync(
        EventId eventId,
        long? expectedClaimEpoch,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        DateTimeOffset? nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        TimeSpan retryDelay = ComputeNonNegativeRetryDelay(utcNow, nextRetryAtUtc);
        OutboxDeliveryState targetState = status switch
        {
            DeliveryAttemptStatus.Succeeded => OutboxDeliveryState.Succeeded,
            DeliveryAttemptStatus.DeadLettered => OutboxDeliveryState.DeadLetter,
            _ => OutboxDeliveryState.RetryWait,
        };

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand lockCmd = new("""
            SELECT claim_epoch, delivery_state
            FROM events.outbox
            WHERE event_id = @event_id
            FOR UPDATE;
            """, conn, tx))
        {
            lockCmd.Parameters.AddWithValue("@event_id", eventId.Value);
            await using NpgsqlDataReader reader = await lockCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            if (!await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                return;
            }

            long currentEpoch = reader.GetInt64(0);
            int currentState = reader.GetInt32(1);
            if (expectedClaimEpoch.HasValue)
            {
                if (currentState != (int)OutboxDeliveryState.InFlight || currentEpoch != expectedClaimEpoch.Value)
                {
                    return;
                }
            }
            else if (currentState == (int)OutboxDeliveryState.Succeeded)
            {
                return;
            }
        }

        int targetRows;
        await using (NpgsqlCommand cmd = new("""
            INSERT INTO events.outbox_target (
                event_id, subscription_id, delivery_state, attempts, available_at, last_error, updated_at)
            VALUES (
                @event_id, @sub_id, @state, @attempts, clock_timestamp() + @delay, @err, clock_timestamp())
            ON CONFLICT (event_id, subscription_id) DO UPDATE SET
                delivery_state = EXCLUDED.delivery_state,
                attempts = EXCLUDED.attempts,
                available_at = EXCLUDED.available_at,
                last_error = EXCLUDED.last_error,
                updated_at = EXCLUDED.updated_at
            WHERE events.outbox_target.delivery_state <> 1;
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@event_id", eventId.Value);
            cmd.Parameters.AddWithValue("@sub_id", subscriptionId);
            cmd.Parameters.AddWithValue("@state", (int)targetState);
            cmd.Parameters.AddWithValue("@attempts", attemptNumber);
            cmd.Parameters.Add(new NpgsqlParameter("@delay", NpgsqlDbType.Interval) { Value = retryDelay });
            cmd.Parameters.Add(new NpgsqlParameter("@err", NpgsqlDbType.Text) { Value = (object?)errorMessage ?? DBNull.Value });
            targetRows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (targetRows > 0)
        {
            await InsertDeliveryAuditAsync(
                conn,
                tx,
                eventId,
                subscriptionId,
                attemptNumber,
                status,
                nextRetryAtUtc.HasValue ? retryDelay : null,
                errorMessage,
                ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask FinalizeDispatchPassAsync(
        EventId eventId,
        OutboxDeliveryState targetState,
        string summarySubscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        FinalizeDispatchPassCoreAsync(
            eventId,
            expectedClaimEpoch: null,
            targetState,
            summarySubscriptionId,
            attemptNumber,
            nextRetryAtUtc,
            errorMessage,
            utcNow,
            ct);

    /// <inheritdoc />
    public ValueTask FinalizeDispatchPassAsync(
        EventId eventId,
        long claimEpoch,
        OutboxDeliveryState targetState,
        string summarySubscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        FinalizeDispatchPassCoreAsync(
            eventId,
            expectedClaimEpoch: claimEpoch,
            targetState,
            summarySubscriptionId,
            attemptNumber,
            nextRetryAtUtc,
            errorMessage,
            utcNow,
            ct);

    private async ValueTask FinalizeDispatchPassCoreAsync(
        EventId eventId,
        long? expectedClaimEpoch,
        OutboxDeliveryState targetState,
        string summarySubscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct)
    {
        TimeSpan retryDelay = ComputeNonNegativeRetryDelay(utcNow, nextRetryAtUtc);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        int rows;
        if (targetState == OutboxDeliveryState.Succeeded)
        {
            await using NpgsqlCommand upd = new(expectedClaimEpoch.HasValue
                ? """
                  UPDATE events.outbox
                  SET delivery_state = 1,
                      attempts = @attempts,
                      last_error = NULL,
                      updated_at = clock_timestamp()
                  WHERE event_id = @event_id
                    AND claim_epoch = @claim_epoch
                    AND delivery_state = 4;
                  """
                : """
                  UPDATE events.outbox
                  SET delivery_state = 1,
                      attempts = @attempts,
                      last_error = NULL,
                      updated_at = clock_timestamp()
                  WHERE event_id = @event_id
                    AND delivery_state <> 1;
                  """, conn, tx);
            upd.Parameters.AddWithValue("@attempts", attemptNumber);
            upd.Parameters.AddWithValue("@event_id", eventId.Value);
            if (expectedClaimEpoch.HasValue)
            {
                upd.Parameters.AddWithValue("@claim_epoch", expectedClaimEpoch.Value);
            }

            rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }
        else
        {
            await using NpgsqlCommand upd = new(expectedClaimEpoch.HasValue
                ? """
                  UPDATE events.outbox
                  SET delivery_state = @state,
                      attempts = @attempts,
                      available_at = clock_timestamp() + @delay,
                      last_error = @err,
                      updated_at = clock_timestamp()
                  WHERE event_id = @event_id
                    AND claim_epoch = @claim_epoch
                    AND delivery_state = 4;
                  """
                : """
                  UPDATE events.outbox
                  SET delivery_state = @state,
                      attempts = @attempts,
                      available_at = clock_timestamp() + @delay,
                      last_error = @err,
                      updated_at = clock_timestamp()
                  WHERE event_id = @event_id
                    AND delivery_state <> 1;
                  """, conn, tx);
            upd.Parameters.AddWithValue("@state", (int)targetState);
            upd.Parameters.AddWithValue("@attempts", attemptNumber);
            upd.Parameters.Add(new NpgsqlParameter("@delay", NpgsqlDbType.Interval) { Value = retryDelay });
            upd.Parameters.Add(new NpgsqlParameter("@err", NpgsqlDbType.Text) { Value = (object?)(errorMessage ?? "Delivery failed.") });
            upd.Parameters.AddWithValue("@event_id", eventId.Value);
            if (expectedClaimEpoch.HasValue)
            {
                upd.Parameters.AddWithValue("@claim_epoch", expectedClaimEpoch.Value);
            }

            rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (rows == 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return;
        }

        if (summarySubscriptionId.StartsWith("__", StringComparison.Ordinal))
        {
            DeliveryAttemptStatus status = targetState switch
            {
                OutboxDeliveryState.Succeeded => DeliveryAttemptStatus.Succeeded,
                OutboxDeliveryState.DeadLetter => DeliveryAttemptStatus.DeadLettered,
                _ => DeliveryAttemptStatus.FailedRetryable,
            };

            await InsertDeliveryAuditAsync(
                conn,
                tx,
                eventId,
                summarySubscriptionId,
                attemptNumber,
                status,
                targetState == OutboxDeliveryState.RetryWait ? retryDelay : null,
                targetState == OutboxDeliveryState.Succeeded ? null : (errorMessage ?? "Delivery failed."),
                ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask MarkSucceededAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        int rows;
        await using (NpgsqlCommand upd = new("""
            UPDATE events.outbox
            SET delivery_state = 1,
                attempts = @attempts,
                last_error = NULL,
                updated_at = clock_timestamp()
            WHERE event_id = @event_id
              AND delivery_state <> 1;
            """, conn, tx))
        {
            upd.Parameters.AddWithValue("@attempts", attemptNumber);
            upd.Parameters.AddWithValue("@event_id", eventId.Value);
            rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (rows > 0)
        {
            await InsertDeliveryAuditAsync(
                conn,
                tx,
                eventId,
                subscriptionId,
                attemptNumber,
                DeliveryAttemptStatus.Succeeded,
                nextRetryDelay: null,
                errorMessage: null,
                ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask MarkFailedAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        bool moveToDeadLetter,
        string errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        TimeSpan retryDelay = ComputeNonNegativeRetryDelay(utcNow, nextRetryAtUtc);
        OutboxDeliveryState nextState = moveToDeadLetter ? OutboxDeliveryState.DeadLetter : OutboxDeliveryState.RetryWait;
        DeliveryAttemptStatus auditStatus = moveToDeadLetter ? DeliveryAttemptStatus.DeadLettered : DeliveryAttemptStatus.FailedRetryable;

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        int rows;
        await using (NpgsqlCommand upd = new("""
            UPDATE events.outbox
            SET delivery_state = @state,
                attempts = @attempts,
                available_at = clock_timestamp() + @delay,
                last_error = @err,
                updated_at = clock_timestamp()
            WHERE event_id = @event_id
              AND delivery_state <> 1;
            """, conn, tx))
        {
            upd.Parameters.AddWithValue("@state", (int)nextState);
            upd.Parameters.AddWithValue("@attempts", attemptNumber);
            upd.Parameters.Add(new NpgsqlParameter("@delay", NpgsqlDbType.Interval) { Value = retryDelay });
            upd.Parameters.AddWithValue("@err", errorMessage);
            upd.Parameters.AddWithValue("@event_id", eventId.Value);
            rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (rows > 0)
        {
            await InsertDeliveryAuditAsync(
                conn,
                tx,
                eventId,
                subscriptionId,
                attemptNumber,
                auditStatus,
                moveToDeadLetter ? null : retryDelay,
                errorMessage,
                ct).ConfigureAwait(false);
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReplayDeadLetterAsync(
        EventId eventId,
        string actor,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        int rows;
        await using (NpgsqlCommand upd = new("""
            UPDATE events.outbox
            SET delivery_state = 0,
                attempts = 0,
                available_at = clock_timestamp(),
                last_error = NULL,
                updated_at = clock_timestamp()
            WHERE event_id = @event_id
              AND delivery_state = 3;
            """, conn, tx))
        {
            upd.Parameters.AddWithValue("@event_id", eventId.Value);
            rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (rows == 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return false;
        }

        await using (NpgsqlCommand resetTargets = new("""
            UPDATE events.outbox_target
            SET delivery_state = 0,
                attempts = 0,
                available_at = clock_timestamp(),
                last_error = NULL,
                updated_at = clock_timestamp()
            WHERE event_id = @event_id
              AND delivery_state <> 1;
            """, conn, tx))
        {
            resetTargets.Parameters.AddWithValue("@event_id", eventId.Value);
            await resetTargets.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        await InsertDeliveryAuditAsync(
            conn,
            tx,
            eventId,
            $"replay:{actor.Trim()}",
            attemptNumber: 0,
            DeliveryAttemptStatus.FailedRetryable,
            nextRetryDelay: TimeSpan.Zero,
            errorMessage: $"Replayed from DeadLetter by {actor.Trim()}",
            ct).ConfigureAwait(false);

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return true;
    }

    /// <inheritdoc />
    public async ValueTask<OutboxEventRecord?> GetEventAsync(EventId eventId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT o.event_id, o.run_id, o.task_id, o.event_type, o.payload_json, o.delivery_state, o.attempts,
                   o.available_at, o.created_at, o.last_error,
                   CASE
                       WHEN r.tenant_id IS NOT NULL THEN
                           CASE WHEN o.tenant_id IS NOT NULL AND o.tenant_id <> r.tenant_id THEN NULL ELSE r.tenant_id END
                       ELSE o.tenant_id
                   END AS resolved_tenant_id,
                   o.claim_epoch
            FROM events.outbox o
            LEFT JOIN runtime.run r ON r.run_id = o.run_id
            WHERE o.event_id = @event_id;
            """, conn);
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);

        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapOutbox(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliveryAttemptRecord>> GetDeliveriesAsync(EventId eventId, CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT delivery_id, event_id, subscription_id, attempt_number, status, attempted_at, next_retry_at, error_message
            FROM events.delivery
            WHERE event_id = @event_id
            ORDER BY delivery_id ASC;
            """, conn);
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);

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
                reader.GetFieldValue<DateTimeOffset>(5),
                reader.IsDBNull(6) ? null : reader.GetFieldValue<DateTimeOffset>(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<long> CountByTypeAsync(string eventType, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT COUNT(*)
            FROM events.outbox
            WHERE event_type = @event_type;
            """, conn);
        cmd.Parameters.AddWithValue("@event_type", eventType.Trim());
        return (long)(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false))!;
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryExecuteIdempotentAsync(
        string consumerId,
        EventId eventId,
        Func<CancellationToken, ValueTask> handler,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentNullException.ThrowIfNull(handler);

        string trimmed = consumerId.Trim();
        InboxProcessingClaim claim = await TryBeginProcessingAsync(trimmed, eventId, ClaimLeaseDuration, ct)
            .ConfigureAwait(false);

        if (claim.Outcome == InboxClaimOutcome.AlreadyCompleted)
        {
            return false;
        }

        if (claim.Outcome == InboxClaimOutcome.CurrentlyInProgress)
        {
            throw new InboxLeaseConflictException(
                $"Event '{eventId}' is currently being processed under an active lease for consumer '{trimmed}'.");
        }

        try
        {
            await handler(ct).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                _ = await TryAbortProcessingAsync(trimmed, eventId, claim.ProcessingEpoch, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch
            {
            }

            throw;
        }

        bool completed = await CompleteProcessingAsync(trimmed, eventId, claim.ProcessingEpoch, ct)
            .ConfigureAwait(false);
        if (!completed)
        {
            throw new InboxLeaseConflictException(
                $"Inbox processing lease epoch {claim.ProcessingEpoch} for ({trimmed}, {eventId}) was lost before completion.");
        }

        return true;
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryRecordAsync(
        string consumerId,
        EventId eventId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        string trimmed = consumerId.Trim();
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        int affected;
        await using (NpgsqlCommand cmd = new("""
            INSERT INTO events.inbox (consumer_id, event_id, processed_at, status, processing_epoch, lease_until_utc)
            VALUES (@consumer_id, @event_id, clock_timestamp(), 1, 1, NULL)
            ON CONFLICT (consumer_id, event_id) DO UPDATE SET
                status = 1,
                processing_epoch = events.inbox.processing_epoch + 1,
                lease_until_utc = NULL,
                processed_at = clock_timestamp()
            WHERE events.inbox.status = 0
              AND events.inbox.lease_until_utc IS NOT NULL
              AND events.inbox.lease_until_utc <= clock_timestamp();
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@consumer_id", trimmed);
            cmd.Parameters.AddWithValue("@event_id", eventId.Value);
            affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (affected > 0)
        {
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return true;
        }

        int existingStatus;
        await using (NpgsqlCommand check = new("""
            SELECT status
            FROM events.inbox
            WHERE consumer_id = @consumer_id AND event_id = @event_id;
            """, conn, tx))
        {
            check.Parameters.AddWithValue("@consumer_id", trimmed);
            check.Parameters.AddWithValue("@event_id", eventId.Value);
            object? obj = await check.ExecuteScalarAsync(ct).ConfigureAwait(false);
            existingStatus = obj is int s ? s : 0;
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        if (existingStatus == 0)
        {
            throw new InboxLeaseConflictException(
                $"Event '{eventId}' is currently being processed under an active lease for consumer '{trimmed}'.");
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask<InboxProcessingClaim> TryBeginProcessingAsync(
        string consumerId,
        EventId eventId,
        TimeSpan leaseDuration,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), "Lease duration must be positive.");
        }

        string trimmed = consumerId.Trim();
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        await using (NpgsqlCommand upsert = new("""
            INSERT INTO events.inbox (consumer_id, event_id, processed_at, status, processing_epoch, lease_until_utc)
            VALUES (@consumer_id, @event_id, clock_timestamp(), 0, 1, clock_timestamp() + @lease_ttl)
            ON CONFLICT (consumer_id, event_id) DO UPDATE SET
                status = 0,
                processing_epoch = events.inbox.processing_epoch + 1,
                lease_until_utc = clock_timestamp() + @lease_ttl,
                processed_at = clock_timestamp()
            WHERE events.inbox.status = 0
              AND events.inbox.lease_until_utc IS NOT NULL
              AND events.inbox.lease_until_utc <= clock_timestamp()
            RETURNING processing_epoch;
            """, conn, tx))
        {
            upsert.Parameters.AddWithValue("@consumer_id", trimmed);
            upsert.Parameters.AddWithValue("@event_id", eventId.Value);
            upsert.Parameters.AddWithValue("@lease_ttl", leaseDuration);
            object? epochObj = await upsert.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (epochObj is long epoch)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new InboxProcessingClaim(InboxClaimOutcome.Acquired, epoch);
            }
        }

        int existingStatus;
        await using (NpgsqlCommand check = new("""
            SELECT status
            FROM events.inbox
            WHERE consumer_id = @consumer_id AND event_id = @event_id;
            """, conn, tx))
        {
            check.Parameters.AddWithValue("@consumer_id", trimmed);
            check.Parameters.AddWithValue("@event_id", eventId.Value);
            object? statusObj = await check.ExecuteScalarAsync(ct).ConfigureAwait(false);
            existingStatus = statusObj is int s ? s : 0;
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
        return existingStatus == 1
            ? new InboxProcessingClaim(InboxClaimOutcome.AlreadyCompleted, 0)
            : new InboxProcessingClaim(InboxClaimOutcome.CurrentlyInProgress, 0);
    }

    /// <inheritdoc />
    public async ValueTask<bool> TryAbortProcessingAsync(
        string consumerId,
        EventId eventId,
        long processingEpoch,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(processingEpoch);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM events.inbox
            WHERE consumer_id = @consumer_id
              AND event_id = @event_id
              AND status = 0
              AND processing_epoch = @epoch;
            """, conn);
        cmd.Parameters.AddWithValue("@consumer_id", consumerId.Trim());
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        cmd.Parameters.AddWithValue("@epoch", processingEpoch);
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    /// <inheritdoc />
    public async ValueTask<bool> CompleteProcessingAsync(
        string consumerId,
        EventId eventId,
        long processingEpoch,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(processingEpoch);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            UPDATE events.inbox
            SET status = 1,
                lease_until_utc = NULL,
                processed_at = clock_timestamp()
            WHERE consumer_id = @consumer_id
              AND event_id = @event_id
              AND status = 0
              AND processing_epoch = @epoch;
            """, conn);
        cmd.Parameters.AddWithValue("@consumer_id", consumerId.Trim());
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        cmd.Parameters.AddWithValue("@epoch", processingEpoch);
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    /// <inheritdoc />
    public async ValueTask<bool> HasProcessedAsync(string consumerId, EventId eventId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT 1
            FROM events.inbox
            WHERE consumer_id = @consumer_id
              AND event_id = @event_id
              AND status = 1;
            """, conn);
        cmd.Parameters.AddWithValue("@consumer_id", consumerId.Trim());
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        object? res = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return res is not null;
    }

    /// <inheritdoc />
    public async ValueTask UpsertSubscriptionAsync(DeliverySubscription subscription, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);

        string subId = subscription.SubscriptionId.Trim();
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlTransaction tx = await conn.BeginTransactionAsync(ct).ConfigureAwait(false);

        string? ownerTenant;
        await using (NpgsqlCommand checkOwner = new(
            "SELECT tenant_id FROM events.subscription_ownership WHERE subscription_id = @sub_id FOR UPDATE;",
            conn,
            tx))
        {
            checkOwner.Parameters.AddWithValue("@sub_id", subId);
            ownerTenant = await checkOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
        }

        if (ownerTenant is not null &&
            !string.Equals(ownerTenant, subscription.TenantId.Value, StringComparison.Ordinal))
        {
            throw new UnauthorizedAccessException(
                $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
        }

        if (ownerTenant is null)
        {
            await using NpgsqlCommand checkHistory = new("""
                SELECT 1
                WHERE NOT EXISTS (SELECT 1 FROM events.subscription WHERE subscription_id = @sub_id)
                  AND (EXISTS (SELECT 1 FROM events.delivery WHERE subscription_id = @sub_id)
                    OR EXISTS (SELECT 1 FROM events.outbox_target WHERE subscription_id = @sub_id));
                """, conn, tx);
            checkHistory.Parameters.AddWithValue("@sub_id", subId);
            if (await checkHistory.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null)
            {
                throw new InvalidOperationException(
                    $"Subscription '{subscription.SubscriptionId}' has existing unowned delivery history and cannot be claimed.");
            }
        }

        int rows;
        await using (NpgsqlCommand cmd = new("""
            INSERT INTO events.subscription (
                subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at)
            VALUES (
                @sub_id, @tenant_id, @kind, @dest, @secret, @filter, @active, @created_at)
            ON CONFLICT (subscription_id) DO UPDATE SET
                kind = EXCLUDED.kind,
                destination = EXCLUDED.destination,
                secret_ref = EXCLUDED.secret_ref,
                event_type_filter = EXCLUDED.event_type_filter,
                is_active = EXCLUDED.is_active
            WHERE events.subscription.tenant_id = EXCLUDED.tenant_id;
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("@sub_id", subId);
            cmd.Parameters.AddWithValue("@tenant_id", subscription.TenantId.Value);
            cmd.Parameters.AddWithValue("@kind", (int)subscription.Kind);
            cmd.Parameters.AddWithValue("@dest", subscription.Destination);
            cmd.Parameters.Add(new NpgsqlParameter("@secret", NpgsqlDbType.Text) { Value = (object?)subscription.SecretRef ?? DBNull.Value });
            cmd.Parameters.Add(new NpgsqlParameter("@filter", NpgsqlDbType.Text) { Value = (object?)subscription.EventTypeFilter ?? DBNull.Value });
            cmd.Parameters.AddWithValue("@active", subscription.IsActive);
            cmd.Parameters.AddWithValue("@created_at", subscription.CreatedAtUtc.ToUniversalTime());
            rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        if (rows == 0)
        {
            throw new UnauthorizedAccessException(
                $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
        }

        if (ownerTenant is null)
        {
            int claimed;
            await using (NpgsqlCommand claimOwner = new("""
                INSERT INTO events.subscription_ownership (subscription_id, tenant_id, created_at)
                VALUES (@sub_id, @tenant_id, @created_at)
                ON CONFLICT (subscription_id) DO NOTHING;
                """, conn, tx))
            {
                claimOwner.Parameters.AddWithValue("@sub_id", subId);
                claimOwner.Parameters.AddWithValue("@tenant_id", subscription.TenantId.Value);
                claimOwner.Parameters.AddWithValue("@created_at", subscription.CreatedAtUtc.ToUniversalTime());
                claimed = await claimOwner.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (claimed == 0)
            {
                await using NpgsqlCommand recheckOwner = new(
                    "SELECT tenant_id FROM events.subscription_ownership WHERE subscription_id = @sub_id FOR UPDATE;",
                    conn,
                    tx);
                recheckOwner.Parameters.AddWithValue("@sub_id", subId);
                string? racedOwner = await recheckOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
                if (!string.Equals(racedOwner, subscription.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException(
                        $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
                }
            }
        }

        await tx.CommitAsync(ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliverySubscription>> GetActiveSubscriptionsAsync(
        TenantId? tenantId = null,
        string? eventType = null,
        CancellationToken ct = default)
    {
        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at
            FROM events.subscription
            WHERE is_active = TRUE
              AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
            ORDER BY subscription_id ASC;
            """, conn);
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text)
        {
            Value = tenantId.HasValue ? tenantId.Value.Value : DBNull.Value,
        });

        List<DeliverySubscription> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string? filter = reader.IsDBNull(5) ? null : reader.GetString(5);
            if (!string.IsNullOrWhiteSpace(eventType) &&
                !string.IsNullOrWhiteSpace(filter) &&
                !eventType.StartsWith(filter, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            list.Add(new DeliverySubscription(
                reader.GetString(0),
                new TenantId(reader.GetString(1)),
                (SubscriptionKind)reader.GetInt32(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                filter,
                reader.GetBoolean(6),
                reader.GetFieldValue<DateTimeOffset>(7)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<OutboxEventRecord>> QueryEventsAsync(
        OutboxEventsQuery query,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        int clampedLimit = Math.Clamp(query.Limit, 1, 200);
        bool wildcard = query.AllowedTenantIds is null ||
                        query.AllowedTenantIds.Any(static t => string.Equals(t?.Trim(), "*", StringComparison.Ordinal));
        string[] allowedTenants = wildcard
            ? []
            : query.AllowedTenantIds!
                .Where(static t => !string.IsNullOrWhiteSpace(t))
                .Select(static t => t.Trim())
                .Distinct(StringComparer.Ordinal)
                .ToArray();

        if (!wildcard && allowedTenants.Length == 0)
        {
            return Array.Empty<OutboxEventRecord>();
        }

        string? subFilter = string.IsNullOrWhiteSpace(query.SubscriptionId) ? null : query.SubscriptionId.Trim();

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT o.event_id, o.run_id, o.task_id, o.event_type, o.payload_json, o.delivery_state, o.attempts,
                   o.available_at, o.created_at, o.last_error,
                   COALESCE(r.tenant_id, o.tenant_id) AS resolved_tenant_id,
                   o.claim_epoch
            FROM events.outbox o
            LEFT JOIN runtime.run r ON r.run_id = o.run_id
            WHERE (@wildcard OR COALESCE(r.tenant_id, o.tenant_id) = ANY(@allowed_tenants))
              AND (@tenant_id IS NULL OR COALESCE(r.tenant_id, o.tenant_id) = @tenant_id)
              AND (@state IS NULL OR o.delivery_state = @state)
              AND (
                  @sub_id IS NULL
                  OR EXISTS (
                      SELECT 1 FROM events.outbox_target t
                      WHERE t.event_id = o.event_id AND t.subscription_id = @sub_id
                  )
                  OR EXISTS (
                      SELECT 1 FROM events.delivery d
                      WHERE d.event_id = o.event_id AND d.subscription_id = @sub_id
                  )
              )
            ORDER BY o.created_at DESC, o.event_id DESC
            LIMIT @limit;
            """, conn);

        cmd.Parameters.AddWithValue("@wildcard", wildcard);
        cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = query.TenantId.HasValue ? query.TenantId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@state", NpgsqlDbType.Integer) { Value = query.State.HasValue ? (int)query.State.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@sub_id", NpgsqlDbType.Text) { Value = (object?)subFilter ?? DBNull.Value });
        cmd.Parameters.AddWithValue("@limit", clampedLimit);

        List<OutboxEventRecord> results = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            results.Add(MapOutbox(reader));
        }

        return results;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliverySubscription>> ListSubscriptionsAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        TenantId? tenantId = null,
        bool? isActive = null,
        SubscriptionKind? kind = null,
        int limit = 100,
        CancellationToken ct = default)
    {
        int clampedLimit = Math.Clamp(limit, 1, 200);
        bool wildcard = allowedTenantIds is null ||
                        allowedTenantIds.Any(static t => string.Equals(t?.Trim(), "*", StringComparison.Ordinal));
        string[] allowedTenants = wildcard
            ? []
            : allowedTenantIds!
                .Where(static t => !string.IsNullOrWhiteSpace(t))
                .Select(static t => t.Trim())
                .Distinct(StringComparer.Ordinal)
                .ToArray();

        if (!wildcard && allowedTenants.Length == 0)
        {
            return Array.Empty<DeliverySubscription>();
        }

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            SELECT subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at
            FROM events.subscription
            WHERE (@wildcard OR tenant_id = ANY(@allowed_tenants))
              AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
              AND (@is_active IS NULL OR is_active = @is_active)
              AND (@kind IS NULL OR kind = @kind)
            ORDER BY subscription_id ASC
            LIMIT @limit;
            """, conn);
        cmd.Parameters.AddWithValue("@wildcard", wildcard);
        cmd.Parameters.Add(new NpgsqlParameter("@allowed_tenants", NpgsqlDbType.Array | NpgsqlDbType.Text) { Value = allowedTenants });
        cmd.Parameters.Add(new NpgsqlParameter("@tenant_id", NpgsqlDbType.Text) { Value = tenantId.HasValue ? tenantId.Value.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@is_active", NpgsqlDbType.Boolean) { Value = isActive.HasValue ? isActive.Value : DBNull.Value });
        cmd.Parameters.Add(new NpgsqlParameter("@kind", NpgsqlDbType.Integer) { Value = kind.HasValue ? (int)kind.Value : DBNull.Value });
        cmd.Parameters.AddWithValue("@limit", clampedLimit);

        List<DeliverySubscription> list = [];
        await using NpgsqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new DeliverySubscription(
                reader.GetString(0),
                new TenantId(reader.GetString(1)),
                (SubscriptionKind)reader.GetInt32(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.GetBoolean(6),
                reader.GetFieldValue<DateTimeOffset>(7)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<bool> DeleteSubscriptionAsync(
        string subscriptionId,
        TenantId tenantId,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);

        await using NpgsqlConnection conn = await _dataSource.OpenConnectionAsync(ct).ConfigureAwait(false);
        await using NpgsqlCommand cmd = new("""
            DELETE FROM events.subscription
            WHERE subscription_id = @sub_id
              AND tenant_id = @tenant_id;
            """, conn);
        cmd.Parameters.AddWithValue("@sub_id", subscriptionId.Trim());
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
        int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return affected > 0;
    }

    private static OutboxEventRecord MapOutbox(NpgsqlDataReader reader) =>
        new(
            new EventId(reader.GetInt64(0)),
            new RunId(reader.GetInt64(1)),
            new GlobalTaskId(reader.GetInt64(2)),
            reader.GetString(3),
            reader.GetFieldValue<byte[]>(4),
            (OutboxDeliveryState)reader.GetInt32(5),
            reader.GetInt32(6),
            reader.GetFieldValue<DateTimeOffset>(7),
            reader.GetFieldValue<DateTimeOffset>(8),
            reader.IsDBNull(9) ? null : reader.GetString(9),
            reader.IsDBNull(10) || string.IsNullOrWhiteSpace(reader.GetString(10))
                ? null
                : new TenantId(reader.GetString(10)),
            reader.GetInt64(11));

    private static TimeSpan ComputeNonNegativeRetryDelay(DateTimeOffset referenceNowUtc, DateTimeOffset? targetUtc)
    {
        if (!targetUtc.HasValue)
        {
            return TimeSpan.Zero;
        }

        TimeSpan delta = targetUtc.Value.ToUniversalTime() - referenceNowUtc.ToUniversalTime();
        return delta > TimeSpan.Zero ? delta : TimeSpan.Zero;
    }

    private static async ValueTask InsertDeliveryAuditAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        TimeSpan? nextRetryDelay,
        string? errorMessage,
        CancellationToken ct)
    {
        await using NpgsqlCommand cmd = new(nextRetryDelay.HasValue
            ? """
              INSERT INTO events.delivery (
                  event_id, subscription_id, attempt_number, status, next_retry_at, error_message, attempted_at)
              VALUES (
                  @event_id, @sub_id, @attempt_num, @status, clock_timestamp() + @retry_delay, @err, clock_timestamp());
              """
            : """
              INSERT INTO events.delivery (
                  event_id, subscription_id, attempt_number, status, next_retry_at, error_message, attempted_at)
              VALUES (
                  @event_id, @sub_id, @attempt_num, @status, NULL, @err, clock_timestamp());
              """, conn, tx);
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        cmd.Parameters.AddWithValue("@sub_id", subscriptionId);
        cmd.Parameters.AddWithValue("@attempt_num", attemptNumber);
        cmd.Parameters.AddWithValue("@status", (int)status);
        if (nextRetryDelay.HasValue)
        {
            cmd.Parameters.Add(new NpgsqlParameter("@retry_delay", NpgsqlDbType.Interval) { Value = nextRetryDelay.Value });
        }

        cmd.Parameters.Add(new NpgsqlParameter("@err", NpgsqlDbType.Text) { Value = (object?)errorMessage ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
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
}
