using System.Data;
using System.Globalization;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Microsoft.Data.Sqlite;

namespace Maguire.Persistence.Sqlite;

/// <summary>
/// SQLite WAL implementation of <see cref="IOutboxStore"/>, <see cref="IInboxStore"/>,
/// and <see cref="ISubscriptionStore"/> (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class SqliteDeliveryStore : IOutboxStore, IInboxStore, ISubscriptionStore, IAsyncDisposable
{
    private static readonly TimeSpan ClaimLeaseDuration = TimeSpan.FromSeconds(30);

    private readonly string _connectionString;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private bool _disposed;

    /// <summary>
    /// Initializes a new <see cref="SqliteDeliveryStore"/>.
    /// </summary>
    public SqliteDeliveryStore(string connectionString, TimeProvider? timeProvider = null)
    {
        _connectionString = SqliteDatabaseMigrator.NormalizeWalConnectionString(connectionString);
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public bool SupportsPerSubscriptionTracking => true;

    /// <inheritdoc />
    public bool SupportsTwoPhaseProcessing => true;

    /// <summary>
    /// Applies idempotent Schema V10 WAL migrations.
    /// </summary>
    public ValueTask InitializeAsync(CancellationToken ct = default) =>
        SqliteDatabaseMigrator.MigrateAsync(_connectionString, ct);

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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            string nowIso = FormatIso(_timeProvider.GetUtcNow());

            string? runTenantId = null;
            await using (SqliteCommand runCmd = conn.CreateCommand())
            {
                runCmd.Transaction = tx;
                runCmd.CommandText = """
                    SELECT tenant_id
                    FROM runtime_run
                    WHERE run_id = @run_id;
                    """;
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

            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    INSERT INTO events_outbox (
                        event_id, run_id, task_id, tenant_id, event_type, payload_json, delivery_state, attempts, available_at_utc, created_at_utc, claim_epoch)
                    VALUES (
                        @event_id, @run_id, @task_id, @tenant_id,
                        @event_type, @payload, 0, 0, @now, @now, 0)
                    ON CONFLICT (event_id) DO NOTHING;
                    """;
                cmd.Parameters.AddWithValue("@event_id", eventId.Value);
                cmd.Parameters.AddWithValue("@run_id", runId.Value);
                cmd.Parameters.AddWithValue("@task_id", taskId.Value);
                cmd.Parameters.AddWithValue("@tenant_id", (object?)effectiveTenant ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@event_type", eventType.Trim());
                cmd.Parameters.AddWithValue("@payload", payloadUtf8Json.ToArray());
                cmd.Parameters.AddWithValue("@now", nowIso);
                await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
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
        DateTimeOffset now = utcNow.ToUniversalTime();
        DateTimeOffset leaseUntil = now + claimLeaseDuration;
        string nowIso = FormatIso(now);
        string leaseUntilIso = FormatIso(leaseUntil);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            List<OutboxEventRecord> claimed = [];
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    SELECT o.event_id, o.run_id, o.task_id, o.event_type, o.payload_json,
                           o.delivery_state, o.attempts, o.available_at_utc, o.created_at_utc, o.last_error,
                           CASE
                               WHEN r.tenant_id IS NOT NULL THEN
                                   CASE WHEN o.tenant_id IS NOT NULL AND o.tenant_id <> r.tenant_id THEN NULL ELSE r.tenant_id END
                               ELSE o.tenant_id
                           END AS resolved_tenant_id,
                           o.claim_epoch
                    FROM events_outbox o
                    LEFT JOIN runtime_run r ON r.run_id = o.run_id
                    WHERE (o.delivery_state IN (0, 2) OR (o.delivery_state = 4 AND o.available_at_utc <= @now))
                      AND o.available_at_utc <= @now
                    ORDER BY o.available_at_utc ASC, o.event_id ASC
                    LIMIT @max_batch;
                    """;
                cmd.Parameters.AddWithValue("@now", nowIso);
                cmd.Parameters.AddWithValue("@max_batch", maxBatch);

                await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    OutboxEventRecord row = MapOutbox(reader);
                    claimed.Add(row with
                    {
                        DeliveryState = OutboxDeliveryState.InFlight,
                        AvailableAtUtc = leaseUntil,
                        ClaimEpoch = row.ClaimEpoch + 1,
                    });
                }
            }

            if (claimed.Count > 0)
            {
                foreach (OutboxEventRecord row in claimed)
                {
                    await using SqliteCommand upd = conn.CreateCommand();
                    upd.Transaction = tx;
                    upd.CommandText = """
                        UPDATE events_outbox
                        SET delivery_state = 4,
                            available_at_utc = @lease_until,
                            claim_epoch = @new_epoch,
                            updated_at_utc = @now
                        WHERE event_id = @event_id;
                        """;
                    upd.Parameters.AddWithValue("@lease_until", leaseUntilIso);
                    upd.Parameters.AddWithValue("@new_epoch", row.ClaimEpoch);
                    upd.Parameters.AddWithValue("@now", nowIso);
                    upd.Parameters.AddWithValue("@event_id", row.EventId.Value);
                    await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return claimed;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> IsClaimActiveAsync(
        EventId eventId,
        long claimEpoch,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        string nowIso = FormatIso(utcNow);
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT 1
            FROM events_outbox
            WHERE event_id = @event_id
              AND claim_epoch = @claim_epoch
              AND delivery_state = 4
              AND available_at_utc > @now;
            """;
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        cmd.Parameters.AddWithValue("@claim_epoch", claimEpoch);
        cmd.Parameters.AddWithValue("@now", nowIso);
        object? result = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return result is not null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyDictionary<string, OutboxSubscriptionTargetState>> GetSubscriptionStatesAsync(
        EventId eventId,
        CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT subscription_id, delivery_state, attempts, available_at_utc, last_error
            FROM events_outbox_target
            WHERE event_id = @event_id;
            """;
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);

        Dictionary<string, OutboxSubscriptionTargetState> states = new(StringComparer.Ordinal);
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            string subId = reader.GetString(0);
            states[subId] = new OutboxSubscriptionTargetState(
                subId,
                (OutboxDeliveryState)reader.GetInt32(1),
                reader.GetInt32(2),
                ParseIso(reader.GetString(3)),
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
        string nowIso = FormatIso(utcNow);
        string availableAtIso = FormatIso(nextRetryAtUtc ?? utcNow);
        string? nextRetryIso = nextRetryAtUtc.HasValue ? FormatIso(nextRetryAtUtc.Value) : null;
        OutboxDeliveryState targetState = status switch
        {
            DeliveryAttemptStatus.Succeeded => OutboxDeliveryState.Succeeded,
            DeliveryAttemptStatus.DeadLettered => OutboxDeliveryState.DeadLetter,
            _ => OutboxDeliveryState.RetryWait,
        };

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            await using (SqliteCommand checkCmd = conn.CreateCommand())
            {
                checkCmd.Transaction = tx;
                checkCmd.CommandText = """
                    SELECT claim_epoch, delivery_state
                    FROM events_outbox
                    WHERE event_id = @event_id;
                    """;
                checkCmd.Parameters.AddWithValue("@event_id", eventId.Value);
                await using SqliteDataReader reader = await checkCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    INSERT INTO events_outbox_target (
                        event_id, subscription_id, delivery_state, attempts, available_at_utc, last_error, updated_at_utc)
                    VALUES (
                        @event_id, @sub_id, @state, @attempts, @available_at, @err, @now)
                    ON CONFLICT (event_id, subscription_id) DO UPDATE SET
                        delivery_state = excluded.delivery_state,
                        attempts = excluded.attempts,
                        available_at_utc = excluded.available_at_utc,
                        last_error = excluded.last_error,
                        updated_at_utc = excluded.updated_at_utc
                    WHERE events_outbox_target.delivery_state <> 1;
                    """;
                cmd.Parameters.AddWithValue("@event_id", eventId.Value);
                cmd.Parameters.AddWithValue("@sub_id", subscriptionId);
                cmd.Parameters.AddWithValue("@state", (int)targetState);
                cmd.Parameters.AddWithValue("@attempts", attemptNumber);
                cmd.Parameters.AddWithValue("@available_at", availableAtIso);
                cmd.Parameters.AddWithValue("@err", (object?)errorMessage ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@now", nowIso);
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
                    nextRetryIso,
                    errorMessage,
                    nowIso,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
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
        string nowIso = FormatIso(utcNow);
        string nextRetryIso = FormatIso(nextRetryAtUtc);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            int rows;
            if (targetState == OutboxDeliveryState.Succeeded)
            {
                await using SqliteCommand upd = conn.CreateCommand();
                upd.Transaction = tx;
                upd.CommandText = expectedClaimEpoch.HasValue
                    ? """
                      UPDATE events_outbox
                      SET delivery_state = 1,
                          attempts = @attempts,
                          last_error = NULL,
                          updated_at_utc = @now
                      WHERE event_id = @event_id
                        AND claim_epoch = @claim_epoch
                        AND delivery_state = 4;
                      """
                    : """
                      UPDATE events_outbox
                      SET delivery_state = 1,
                          attempts = @attempts,
                          last_error = NULL,
                          updated_at_utc = @now
                      WHERE event_id = @event_id
                        AND delivery_state <> 1;
                      """;
                upd.Parameters.AddWithValue("@attempts", attemptNumber);
                upd.Parameters.AddWithValue("@now", nowIso);
                upd.Parameters.AddWithValue("@event_id", eventId.Value);
                if (expectedClaimEpoch.HasValue)
                {
                    upd.Parameters.AddWithValue("@claim_epoch", expectedClaimEpoch.Value);
                }

                rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }
            else
            {
                await using SqliteCommand upd = conn.CreateCommand();
                upd.Transaction = tx;
                upd.CommandText = expectedClaimEpoch.HasValue
                    ? """
                      UPDATE events_outbox
                      SET delivery_state = @state,
                          attempts = @attempts,
                          available_at_utc = @next_retry,
                          last_error = @err,
                          updated_at_utc = @now
                      WHERE event_id = @event_id
                        AND claim_epoch = @claim_epoch
                        AND delivery_state = 4;
                      """
                    : """
                      UPDATE events_outbox
                      SET delivery_state = @state,
                          attempts = @attempts,
                          available_at_utc = @next_retry,
                          last_error = @err,
                          updated_at_utc = @now
                      WHERE event_id = @event_id
                        AND delivery_state <> 1;
                      """;
                upd.Parameters.AddWithValue("@state", (int)targetState);
                upd.Parameters.AddWithValue("@attempts", attemptNumber);
                upd.Parameters.AddWithValue("@next_retry", nextRetryIso);
                upd.Parameters.AddWithValue("@err", errorMessage ?? "Delivery failed.");
                upd.Parameters.AddWithValue("@now", nowIso);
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
                    targetState == OutboxDeliveryState.RetryWait ? nextRetryIso : null,
                    targetState == OutboxDeliveryState.Succeeded ? null : (errorMessage ?? "Delivery failed."),
                    nowIso,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask MarkSucceededAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        string nowIso = FormatIso(utcNow);
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            int rows;
            await using (SqliteCommand upd = conn.CreateCommand())
            {
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE events_outbox
                    SET delivery_state = 1,
                        attempts = @attempts,
                        last_error = NULL,
                        updated_at_utc = @now
                    WHERE event_id = @event_id
                      AND delivery_state <> 1;
                    """;
                upd.Parameters.AddWithValue("@attempts", attemptNumber);
                upd.Parameters.AddWithValue("@now", nowIso);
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
                    nextRetryAtIso: null,
                    errorMessage: null,
                    nowIso,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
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
        string nowIso = FormatIso(utcNow);
        string nextRetryIso = FormatIso(nextRetryAtUtc);
        OutboxDeliveryState nextState = moveToDeadLetter ? OutboxDeliveryState.DeadLetter : OutboxDeliveryState.RetryWait;
        DeliveryAttemptStatus auditStatus = moveToDeadLetter ? DeliveryAttemptStatus.DeadLettered : DeliveryAttemptStatus.FailedRetryable;

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            int rows;
            await using (SqliteCommand upd = conn.CreateCommand())
            {
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE events_outbox
                    SET delivery_state = @state,
                        attempts = @attempts,
                        available_at_utc = @next_retry,
                        last_error = @err,
                        updated_at_utc = @now
                    WHERE event_id = @event_id
                      AND delivery_state <> 1;
                    """;
                upd.Parameters.AddWithValue("@state", (int)nextState);
                upd.Parameters.AddWithValue("@attempts", attemptNumber);
                upd.Parameters.AddWithValue("@next_retry", nextRetryIso);
                upd.Parameters.AddWithValue("@err", errorMessage);
                upd.Parameters.AddWithValue("@now", nowIso);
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
                    moveToDeadLetter ? null : nextRetryIso,
                    errorMessage,
                    nowIso,
                    ct).ConfigureAwait(false);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<bool> ReplayDeadLetterAsync(
        EventId eventId,
        string actor,
        DateTimeOffset utcNow,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actor);
        string nowIso = FormatIso(utcNow);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            int rows;
            await using (SqliteCommand upd = conn.CreateCommand())
            {
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE events_outbox
                    SET delivery_state = 0,
                        attempts = 0,
                        available_at_utc = @now,
                        last_error = NULL,
                        updated_at_utc = @now
                    WHERE event_id = @event_id
                      AND delivery_state = 3;
                    """;
                upd.Parameters.AddWithValue("@now", nowIso);
                upd.Parameters.AddWithValue("@event_id", eventId.Value);
                rows = await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (rows == 0)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            await using (SqliteCommand resetTargets = conn.CreateCommand())
            {
                resetTargets.Transaction = tx;
                resetTargets.CommandText = """
                    UPDATE events_outbox_target
                    SET delivery_state = 0,
                        attempts = 0,
                        available_at_utc = @now,
                        last_error = NULL,
                        updated_at_utc = @now
                    WHERE event_id = @event_id
                      AND delivery_state <> 1;
                    """;
                resetTargets.Parameters.AddWithValue("@now", nowIso);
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
                nowIso,
                $"Replayed from DeadLetter by {actor.Trim()}",
                nowIso,
                ct).ConfigureAwait(false);

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return true;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<OutboxEventRecord?> GetEventAsync(EventId eventId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT o.event_id, o.run_id, o.task_id, o.event_type, o.payload_json, o.delivery_state, o.attempts,
                   o.available_at_utc, o.created_at_utc, o.last_error,
                   CASE
                       WHEN r.tenant_id IS NOT NULL THEN
                           CASE WHEN o.tenant_id IS NOT NULL AND o.tenant_id <> r.tenant_id THEN NULL ELSE r.tenant_id END
                       ELSE o.tenant_id
                   END AS resolved_tenant_id,
                   o.claim_epoch
            FROM events_outbox o
            LEFT JOIN runtime_run r ON r.run_id = o.run_id
            WHERE o.event_id = @event_id;
            """;
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);

        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        return await reader.ReadAsync(ct).ConfigureAwait(false) ? MapOutbox(reader) : null;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliveryAttemptRecord>> GetDeliveriesAsync(EventId eventId, CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT delivery_id, event_id, subscription_id, attempt_number, status, attempted_at_utc, next_retry_at_utc, error_message
            FROM events_delivery
            WHERE event_id = @event_id
            ORDER BY delivery_id ASC;
            """;
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);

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
                ParseIso(reader.GetString(5)),
                reader.IsDBNull(6) ? null : ParseIso(reader.GetString(6)),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return list;
    }

    /// <inheritdoc />
    public async ValueTask<long> CountByTypeAsync(string eventType, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(eventType);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(*)
            FROM events_outbox
            WHERE event_type = @event_type;
            """;
        cmd.Parameters.AddWithValue("@event_type", eventType.Trim());
        object? scalar = await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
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
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            string nowIso = FormatIso(_timeProvider.GetUtcNow());

            int? existingStatus = null;
            long existingEpoch = 0;
            string? existingLeaseUntil = null;

            await using (SqliteCommand check = conn.CreateCommand())
            {
                check.Transaction = tx;
                check.CommandText = """
                    SELECT status, processing_epoch, lease_until_utc
                    FROM events_inbox
                    WHERE consumer_id = @consumer_id AND event_id = @event_id;
                    """;
                check.Parameters.AddWithValue("@consumer_id", trimmed);
                check.Parameters.AddWithValue("@event_id", eventId.Value);
                await using SqliteDataReader reader = await check.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existingStatus = reader.GetInt32(0);
                    existingEpoch = reader.GetInt64(1);
                    existingLeaseUntil = reader.IsDBNull(2) ? null : reader.GetString(2);
                }
            }

            if (!existingStatus.HasValue)
            {
                await using SqliteCommand ins = conn.CreateCommand();
                ins.Transaction = tx;
                ins.CommandText = """
                    INSERT INTO events_inbox (consumer_id, event_id, processed_at_utc, status, processing_epoch, lease_until_utc)
                    VALUES (@consumer_id, @event_id, @now, 1, 1, NULL);
                    """;
                ins.Parameters.AddWithValue("@consumer_id", trimmed);
                ins.Parameters.AddWithValue("@event_id", eventId.Value);
                ins.Parameters.AddWithValue("@now", nowIso);
                await ins.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return true;
            }

            if (existingStatus.Value == 1)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return false;
            }

            if (existingLeaseUntil is not null &&
                string.Compare(existingLeaseUntil, nowIso, StringComparison.Ordinal) <= 0)
            {
                await using SqliteCommand upd = conn.CreateCommand();
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE events_inbox
                    SET status = 1,
                        processing_epoch = @next_epoch,
                        lease_until_utc = NULL,
                        processed_at_utc = @now
                    WHERE consumer_id = @consumer_id
                      AND event_id = @event_id
                      AND status = 0;
                    """;
                upd.Parameters.AddWithValue("@next_epoch", existingEpoch + 1);
                upd.Parameters.AddWithValue("@now", nowIso);
                upd.Parameters.AddWithValue("@consumer_id", trimmed);
                upd.Parameters.AddWithValue("@event_id", eventId.Value);
                await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return true;
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            throw new InboxLeaseConflictException(
                $"Event '{eventId}' is currently being processed under an active lease for consumer '{trimmed}'.");
        }
        finally
        {
            _writeGate.Release();
        }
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
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            DateTimeOffset now = _timeProvider.GetUtcNow();
            string nowIso = FormatIso(now);
            string leaseUntilIso = FormatIso(now + leaseDuration);

            int? existingStatus = null;
            long existingEpoch = 0;
            string? existingLeaseUntil = null;

            await using (SqliteCommand check = conn.CreateCommand())
            {
                check.Transaction = tx;
                check.CommandText = """
                    SELECT status, processing_epoch, lease_until_utc
                    FROM events_inbox
                    WHERE consumer_id = @consumer_id AND event_id = @event_id;
                    """;
                check.Parameters.AddWithValue("@consumer_id", trimmed);
                check.Parameters.AddWithValue("@event_id", eventId.Value);
                await using SqliteDataReader reader = await check.ExecuteReaderAsync(ct).ConfigureAwait(false);
                if (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    existingStatus = reader.GetInt32(0);
                    existingEpoch = reader.GetInt64(1);
                    existingLeaseUntil = reader.IsDBNull(2) ? null : reader.GetString(2);
                }
            }

            if (!existingStatus.HasValue)
            {
                await using SqliteCommand ins = conn.CreateCommand();
                ins.Transaction = tx;
                ins.CommandText = """
                    INSERT INTO events_inbox (consumer_id, event_id, processed_at_utc, status, processing_epoch, lease_until_utc)
                    VALUES (@consumer_id, @event_id, @now, 0, 1, @lease_until);
                    """;
                ins.Parameters.AddWithValue("@consumer_id", trimmed);
                ins.Parameters.AddWithValue("@event_id", eventId.Value);
                ins.Parameters.AddWithValue("@now", nowIso);
                ins.Parameters.AddWithValue("@lease_until", leaseUntilIso);
                await ins.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new InboxProcessingClaim(InboxClaimOutcome.Acquired, 1);
            }

            if (existingStatus.Value == 1)
            {
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new InboxProcessingClaim(InboxClaimOutcome.AlreadyCompleted, 0);
            }

            if (existingLeaseUntil is not null &&
                string.Compare(existingLeaseUntil, nowIso, StringComparison.Ordinal) <= 0)
            {
                long nextEpoch = existingEpoch + 1;
                await using SqliteCommand upd = conn.CreateCommand();
                upd.Transaction = tx;
                upd.CommandText = """
                    UPDATE events_inbox
                    SET status = 0,
                        processing_epoch = @next_epoch,
                        lease_until_utc = @lease_until,
                        processed_at_utc = @now
                    WHERE consumer_id = @consumer_id
                      AND event_id = @event_id
                      AND status = 0;
                    """;
                upd.Parameters.AddWithValue("@next_epoch", nextEpoch);
                upd.Parameters.AddWithValue("@lease_until", leaseUntilIso);
                upd.Parameters.AddWithValue("@now", nowIso);
                upd.Parameters.AddWithValue("@consumer_id", trimmed);
                upd.Parameters.AddWithValue("@event_id", eventId.Value);
                await upd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                await tx.CommitAsync(ct).ConfigureAwait(false);
                return new InboxProcessingClaim(InboxClaimOutcome.Acquired, nextEpoch);
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
            return new InboxProcessingClaim(InboxClaimOutcome.CurrentlyInProgress, 0);
        }
        finally
        {
            _writeGate.Release();
        }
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                DELETE FROM events_inbox
                WHERE consumer_id = @consumer_id
                  AND event_id = @event_id
                  AND status = 0
                  AND processing_epoch = @epoch;
                """;
            cmd.Parameters.AddWithValue("@consumer_id", consumerId.Trim());
            cmd.Parameters.AddWithValue("@event_id", eventId.Value);
            cmd.Parameters.AddWithValue("@epoch", processingEpoch);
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
    public async ValueTask<bool> CompleteProcessingAsync(
        string consumerId,
        EventId eventId,
        long processingEpoch,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(processingEpoch);

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                UPDATE events_inbox
                SET status = 1,
                    lease_until_utc = NULL,
                    processed_at_utc = @now
                WHERE consumer_id = @consumer_id
                  AND event_id = @event_id
                  AND status = 0
                  AND processing_epoch = @epoch;
                """;
            cmd.Parameters.AddWithValue("@now", FormatIso(_timeProvider.GetUtcNow()));
            cmd.Parameters.AddWithValue("@consumer_id", consumerId.Trim());
            cmd.Parameters.AddWithValue("@event_id", eventId.Value);
            cmd.Parameters.AddWithValue("@epoch", processingEpoch);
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
    public async ValueTask<bool> HasProcessedAsync(string consumerId, EventId eventId, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT 1
            FROM events_inbox
            WHERE consumer_id = @consumer_id
              AND event_id = @event_id
              AND status = 1;
            """;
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
        string createdIso = FormatIso(subscription.CreatedAtUtc);
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);

            string? existingSubTenant;
            await using (SqliteCommand checkSub = conn.CreateCommand())
            {
                checkSub.Transaction = tx;
                checkSub.CommandText = "SELECT tenant_id FROM events_subscription WHERE subscription_id = @sub_id;";
                checkSub.Parameters.AddWithValue("@sub_id", subId);
                existingSubTenant = await checkSub.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
                if (existingSubTenant is not null &&
                    !string.Equals(existingSubTenant, subscription.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException(
                        $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
                }
            }

            string? ownerTenant;
            await using (SqliteCommand checkOwner = conn.CreateCommand())
            {
                checkOwner.Transaction = tx;
                checkOwner.CommandText = "SELECT tenant_id FROM events_subscription_ownership WHERE subscription_id = @sub_id;";
                checkOwner.Parameters.AddWithValue("@sub_id", subId);
                ownerTenant = await checkOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
            }

            if (ownerTenant is not null)
            {
                if (!string.Equals(ownerTenant, subscription.TenantId.Value, StringComparison.Ordinal))
                {
                    throw new UnauthorizedAccessException(
                        $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
                }
            }
            else
            {
                if (existingSubTenant is null)
                {
                    await using SqliteCommand checkHistory = conn.CreateCommand();
                    checkHistory.Transaction = tx;
                    checkHistory.CommandText = """
                        SELECT 1
                        WHERE EXISTS (SELECT 1 FROM events_delivery WHERE subscription_id = @sub_id)
                           OR EXISTS (SELECT 1 FROM events_outbox_target WHERE subscription_id = @sub_id);
                        """;
                    checkHistory.Parameters.AddWithValue("@sub_id", subId);
                    if (await checkHistory.ExecuteScalarAsync(ct).ConfigureAwait(false) is not null)
                    {
                        throw new InvalidOperationException(
                            $"Subscription '{subscription.SubscriptionId}' has existing unowned delivery history and cannot be claimed.");
                    }
                }

                int claimed;
                await using (SqliteCommand claimOwner = conn.CreateCommand())
                {
                    claimOwner.Transaction = tx;
                    claimOwner.CommandText = """
                        INSERT OR IGNORE INTO events_subscription_ownership (subscription_id, tenant_id, created_at_utc)
                        VALUES (@sub_id, @tenant_id, @created_at);
                        """;
                    claimOwner.Parameters.AddWithValue("@sub_id", subId);
                    claimOwner.Parameters.AddWithValue("@tenant_id", existingSubTenant ?? subscription.TenantId.Value);
                    claimOwner.Parameters.AddWithValue("@created_at", createdIso);
                    claimed = await claimOwner.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }

                if (claimed == 0)
                {
                    await using SqliteCommand recheckOwner = conn.CreateCommand();
                    recheckOwner.Transaction = tx;
                    recheckOwner.CommandText = "SELECT tenant_id FROM events_subscription_ownership WHERE subscription_id = @sub_id;";
                    recheckOwner.Parameters.AddWithValue("@sub_id", subId);
                    string? racedOwner = await recheckOwner.ExecuteScalarAsync(ct).ConfigureAwait(false) as string;
                    if (!string.Equals(racedOwner, subscription.TenantId.Value, StringComparison.Ordinal))
                    {
                        throw new UnauthorizedAccessException(
                            $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
                    }
                }
            }

            int rows;
            await using (SqliteCommand cmd = conn.CreateCommand())
            {
                cmd.Transaction = tx;
                cmd.CommandText = """
                    INSERT INTO events_subscription (
                        subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at_utc)
                    VALUES (
                        @sub_id, @tenant_id, @kind, @dest, @secret, @filter, @active, @created_at)
                    ON CONFLICT (subscription_id) DO UPDATE SET
                        kind = excluded.kind,
                        destination = excluded.destination,
                        secret_ref = excluded.secret_ref,
                        event_type_filter = excluded.event_type_filter,
                        is_active = excluded.is_active
                    WHERE events_subscription.tenant_id = excluded.tenant_id;
                    """;
                cmd.Parameters.AddWithValue("@sub_id", subId);
                cmd.Parameters.AddWithValue("@tenant_id", subscription.TenantId.Value);
                cmd.Parameters.AddWithValue("@kind", (int)subscription.Kind);
                cmd.Parameters.AddWithValue("@dest", subscription.Destination);
                cmd.Parameters.AddWithValue("@secret", (object?)subscription.SecretRef ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@filter", (object?)subscription.EventTypeFilter ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@active", subscription.IsActive ? 1 : 0);
                cmd.Parameters.AddWithValue("@created_at", createdIso);
                rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            }

            if (rows == 0)
            {
                throw new UnauthorizedAccessException(
                    $"Subscription '{subscription.SubscriptionId}' belongs to another tenant and cannot be overwritten.");
            }

            await tx.CommitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _writeGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<DeliverySubscription>> GetActiveSubscriptionsAsync(
        TenantId? tenantId = null,
        string? eventType = null,
        CancellationToken ct = default)
    {
        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at_utc
            FROM events_subscription
            WHERE is_active = 1
              AND (@tenant_id IS NULL OR tenant_id = @tenant_id)
            ORDER BY subscription_id ASC;
            """;
        cmd.Parameters.AddWithValue("@tenant_id", tenantId.HasValue ? tenantId.Value.Value : DBNull.Value);

        List<DeliverySubscription> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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
                reader.GetInt32(6) != 0,
                ParseIso(reader.GetString(7))));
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        List<string> where = ["1 = 1"];

        if (!wildcard)
        {
            string[] tenantParams = new string[allowedTenants.Length];
            for (int i = 0; i < allowedTenants.Length; i++)
            {
                string pName = $"@at_{i.ToString(CultureInfo.InvariantCulture)}";
                tenantParams[i] = pName;
                cmd.Parameters.AddWithValue(pName, allowedTenants[i]);
            }

            where.Add($"COALESCE(r.tenant_id, o.tenant_id) IN ({string.Join(", ", tenantParams)})");
        }

        if (query.TenantId.HasValue)
        {
            where.Add("COALESCE(r.tenant_id, o.tenant_id) = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", query.TenantId.Value.Value);
        }

        if (query.State.HasValue)
        {
            where.Add("o.delivery_state = @state");
            cmd.Parameters.AddWithValue("@state", (int)query.State.Value);
        }

        if (!string.IsNullOrWhiteSpace(query.SubscriptionId))
        {
            where.Add("""
                (EXISTS (SELECT 1 FROM events_outbox_target t WHERE t.event_id = o.event_id AND t.subscription_id = @sub_id)
                 OR EXISTS (SELECT 1 FROM events_delivery d WHERE d.event_id = o.event_id AND d.subscription_id = @sub_id))
                """);
            cmd.Parameters.AddWithValue("@sub_id", query.SubscriptionId.Trim());
        }

        cmd.Parameters.AddWithValue("@limit", clampedLimit);
        cmd.CommandText = $"""
            SELECT o.event_id, o.run_id, o.task_id, o.event_type, o.payload_json, o.delivery_state, o.attempts,
                   o.available_at_utc, o.created_at_utc, o.last_error,
                   COALESCE(r.tenant_id, o.tenant_id) AS resolved_tenant_id,
                   o.claim_epoch
            FROM events_outbox o
            LEFT JOIN runtime_run r ON r.run_id = o.run_id
            WHERE {string.Join(" AND ", where)}
            ORDER BY o.created_at_utc DESC, o.event_id DESC
            LIMIT @limit;
            """;

        List<OutboxEventRecord> results = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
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

        await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
        await using SqliteCommand cmd = conn.CreateCommand();
        List<string> where = ["1 = 1"];

        if (!wildcard)
        {
            string[] tenantParams = new string[allowedTenants.Length];
            for (int i = 0; i < allowedTenants.Length; i++)
            {
                string pName = $"@at_{i.ToString(CultureInfo.InvariantCulture)}";
                tenantParams[i] = pName;
                cmd.Parameters.AddWithValue(pName, allowedTenants[i]);
            }

            where.Add($"tenant_id IN ({string.Join(", ", tenantParams)})");
        }

        if (tenantId.HasValue)
        {
            where.Add("tenant_id = @tenant_id");
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value.Value);
        }

        if (isActive.HasValue)
        {
            where.Add("is_active = @is_active");
            cmd.Parameters.AddWithValue("@is_active", isActive.Value ? 1 : 0);
        }

        if (kind.HasValue)
        {
            where.Add("kind = @kind");
            cmd.Parameters.AddWithValue("@kind", (int)kind.Value);
        }

        cmd.Parameters.AddWithValue("@limit", clampedLimit);
        cmd.CommandText = $"""
            SELECT subscription_id, tenant_id, kind, destination, secret_ref, event_type_filter, is_active, created_at_utc
            FROM events_subscription
            WHERE {string.Join(" AND ", where)}
            ORDER BY subscription_id ASC
            LIMIT @limit;
            """;

        List<DeliverySubscription> list = [];
        await using SqliteDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            list.Add(new DeliverySubscription(
                reader.GetString(0),
                new TenantId(reader.GetString(1)),
                (SubscriptionKind)reader.GetInt32(2),
                reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.GetInt32(6) != 0,
                ParseIso(reader.GetString(7))));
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

        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using SqliteConnection conn = await OpenConfiguredConnectionAsync(ct).ConfigureAwait(false);
            await using SqliteTransaction tx = conn.BeginTransaction(IsolationLevel.Unspecified, deferred: false);
            await using SqliteCommand cmd = conn.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText = """
                DELETE FROM events_subscription
                WHERE subscription_id = @sub_id
                  AND tenant_id = @tenant_id;
                """;
            cmd.Parameters.AddWithValue("@sub_id", subscriptionId.Trim());
            cmd.Parameters.AddWithValue("@tenant_id", tenantId.Value);
            int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            await tx.CommitAsync(ct).ConfigureAwait(false);
            return affected > 0;
        }
        finally
        {
            _writeGate.Release();
        }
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

    private static OutboxEventRecord MapOutbox(SqliteDataReader reader) =>
        new(
            new EventId(reader.GetInt64(0)),
            new RunId(reader.GetInt64(1)),
            new GlobalTaskId(reader.GetInt64(2)),
            reader.GetString(3),
            reader.GetFieldValue<byte[]>(4),
            (OutboxDeliveryState)reader.GetInt32(5),
            reader.GetInt32(6),
            ParseIso(reader.GetString(7)),
            ParseIso(reader.GetString(8)),
            reader.IsDBNull(9) ? null : reader.GetString(9),
            reader.IsDBNull(10) || string.IsNullOrWhiteSpace(reader.GetString(10))
                ? null
                : new TenantId(reader.GetString(10)),
            reader.GetInt64(11));

    private static async ValueTask InsertDeliveryAuditAsync(
        SqliteConnection conn,
        SqliteTransaction tx,
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        string? nextRetryAtIso,
        string? errorMessage,
        string attemptedAtIso,
        CancellationToken ct)
    {
        await using SqliteCommand cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = """
            INSERT INTO events_delivery (
                event_id, subscription_id, attempt_number, status, next_retry_at_utc, error_message, attempted_at_utc)
            VALUES (
                @event_id, @sub_id, @attempt_num, @status, @next_retry, @err, @attempted_at);
            """;
        cmd.Parameters.AddWithValue("@event_id", eventId.Value);
        cmd.Parameters.AddWithValue("@sub_id", subscriptionId);
        cmd.Parameters.AddWithValue("@attempt_num", attemptNumber);
        cmd.Parameters.AddWithValue("@status", (int)status);
        cmd.Parameters.AddWithValue("@next_retry", (object?)nextRetryAtIso ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@err", (object?)errorMessage ?? DBNull.Value);
        cmd.Parameters.AddWithValue("@attempted_at", attemptedAtIso);
        await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
    }

    private static string FormatIso(DateTimeOffset dto) => dto.UtcDateTime.ToString("O", CultureInfo.InvariantCulture);

    private static DateTimeOffset ParseIso(string raw) => DateTimeOffset.Parse(raw, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind);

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
}
