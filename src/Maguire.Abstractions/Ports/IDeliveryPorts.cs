using Maguire.Abstractions.Identifiers;

namespace Maguire.Abstractions.Ports;

/// <summary>
/// Delivery lifecycle state for a transactional <c>events.outbox</c> row (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public enum OutboxDeliveryState
{
    /// <summary>
    /// Event is awaiting initial dispatch.
    /// </summary>
    Pending = 0,

    /// <summary>
    /// Event has been explicitly confirmed by all target transports.
    /// </summary>
    Succeeded = 1,

    /// <summary>
    /// Event delivery failed transiently and is scheduled for retry with backoff.
    /// </summary>
    RetryWait = 2,

    /// <summary>
    /// Event exceeded retry budget or failed permanently and awaits audited replay.
    /// </summary>
    DeadLetter = 3,

    /// <summary>
    /// Event is currently claimed and leased for in-flight dispatch by a worker.
    /// </summary>
    InFlight = 4,
}

/// <summary>
/// Durable transactional outbox event record.
/// </summary>
/// <param name="EventId">Idempotent event identifier.</param>
/// <param name="RunId">Owning Run identifier.</param>
/// <param name="TaskId">Producing Task identifier.</param>
/// <param name="EventType">Versioned event type name.</param>
/// <param name="PayloadUtf8Json">Compact metadata/reference JSON payload (never raw HTTP response bodies).</param>
/// <param name="DeliveryState">Current outbox delivery state.</param>
/// <param name="Attempts">Total delivery attempts recorded.</param>
/// <param name="AvailableAtUtc">Earliest UTC timestamp when next delivery attempt is due.</param>
/// <param name="CreatedAtUtc">UTC creation timestamp.</param>
/// <param name="LastError">Optional sanitized error summary from the latest failed attempt.</param>
/// <param name="TenantId">Optional owning tenant identifier for strict multi-tenant routing.</param>
/// <param name="ClaimEpoch">Monotonic fencing epoch incremented on each lease claim.</param>
public sealed record OutboxEventRecord(
    EventId EventId,
    RunId RunId,
    GlobalTaskId TaskId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    OutboxDeliveryState DeliveryState,
    int Attempts,
    DateTimeOffset AvailableAtUtc,
    DateTimeOffset CreatedAtUtc,
    string? LastError = null,
    TenantId? TenantId = null,
    long ClaimEpoch = 0);

/// <summary>
/// Per-subscription delivery tracking state for an outbox event (<c>events.outbox_target</c>).
/// </summary>
/// <param name="SubscriptionId">Target subscription identifier.</param>
/// <param name="State">Current per-subscription delivery state.</param>
/// <param name="Attempts">Total delivery attempts recorded for this subscription.</param>
/// <param name="AvailableAtUtc">Earliest UTC timestamp when next retry for this subscription is due.</param>
/// <param name="LastError">Optional sanitized error summary from the latest failed attempt.</param>
public sealed record OutboxSubscriptionTargetState(
    string SubscriptionId,
    OutboxDeliveryState State,
    int Attempts,
    DateTimeOffset AvailableAtUtc,
    string? LastError);

/// <summary>
/// Supported external delivery target kinds.
/// </summary>
public enum SubscriptionKind
{
    /// <summary>
    /// Signed HTTP webhook POST delivery.
    /// </summary>
    Webhook = 0,

    /// <summary>
    /// RabbitMQ durable exchange/routing-key delivery.
    /// </summary>
    RabbitMq = 1,

    /// <summary>
    /// Kafka partitioned topic event delivery.
    /// </summary>
    Kafka = 2,
}

/// <summary>
/// Durable event delivery subscription persisted in <c>events.subscription</c>.
/// </summary>
/// <param name="SubscriptionId">Unique subscription identifier.</param>
/// <param name="TenantId">Owning tenant identifier.</param>
/// <param name="Kind">Target transport kind.</param>
/// <param name="Destination">Webhook URL, RabbitMQ exchange/routing key, or Kafka topic.</param>
/// <param name="SecretRef">Optional secret reference or signing key identifier (never logged).</param>
/// <param name="EventTypeFilter">Optional event type prefix or exact filter (<see langword="null"/> matches all).</param>
/// <param name="IsActive">Whether the subscription is active.</param>
/// <param name="CreatedAtUtc">UTC creation timestamp.</param>
public sealed record DeliverySubscription(
    string SubscriptionId,
    TenantId TenantId,
    SubscriptionKind Kind,
    string Destination,
    string? SecretRef,
    string? EventTypeFilter,
    bool IsActive,
    DateTimeOffset CreatedAtUtc);

/// <summary>
/// Outcome status for an individual <c>events.delivery</c> audit attempt.
/// </summary>
public enum DeliveryAttemptStatus
{
    /// <summary>
    /// Explicit ACK / Publisher Confirm received.
    /// </summary>
    Succeeded = 0,

    /// <summary>
    /// Transient failure or lost confirm; scheduled for retry.
    /// </summary>
    FailedRetryable = 1,

    /// <summary>
    /// Permanent failure or retry exhaustion; moved to dead letter.
    /// </summary>
    DeadLettered = 2,
}

/// <summary>
/// Audit record of a single delivery attempt in <c>events.delivery</c>.
/// </summary>
/// <param name="DeliveryId">Monotonic delivery audit identifier.</param>
/// <param name="EventId">Target outbox event identifier.</param>
/// <param name="SubscriptionId">Target subscription identifier.</param>
/// <param name="AttemptNumber">1-based attempt number.</param>
/// <param name="Status">Recorded attempt status.</param>
/// <param name="AttemptedAtUtc">UTC timestamp of attempt.</param>
/// <param name="NextRetryAtUtc">Scheduled retry timestamp when retryable.</param>
/// <param name="ErrorMessage">Sanitized error message when failed.</param>
public sealed record DeliveryAttemptRecord(
    long DeliveryId,
    EventId EventId,
    string SubscriptionId,
    int AttemptNumber,
    DeliveryAttemptStatus Status,
    DateTimeOffset AttemptedAtUtc,
    DateTimeOffset? NextRetryAtUtc,
    string? ErrorMessage);

/// <summary>
/// Compact metadata/object-reference message dispatched to external delivery transports (<c>TECHNICAL-SPEC.md</c> §11.3).
/// </summary>
/// <param name="EventId">Idempotent event identifier.</param>
/// <param name="RunId">Owning Run identifier.</param>
/// <param name="TaskId">Producing Task identifier.</param>
/// <param name="EventType">Versioned event type name.</param>
/// <param name="PayloadUtf8Json">Compact UTF-8 JSON metadata/object reference payload.</param>
/// <param name="OccurredAtUtc">UTC occurrence timestamp.</param>
/// <param name="PartitionKey">Optional deterministic partition routing key.</param>
public sealed record DeliveryMessage(
    EventId EventId,
    RunId RunId,
    GlobalTaskId TaskId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    DateTimeOffset OccurredAtUtc,
    string? PartitionKey = null);

/// <summary>
/// Transport delivery outcome indicating explicit confirmation or retry/permanent failure classification.
/// </summary>
/// <param name="Delivered"><see langword="true"/> ONLY when explicit publisher confirm / 2xx ACK was observed.</param>
/// <param name="IsPermanentFailure"><see langword="true"/> if retrying cannot succeed.</param>
/// <param name="ErrorMessage">Sanitized failure summary when <paramref name="Delivered"/> is <see langword="false"/>.</param>
public readonly record struct DeliveryResult(
    bool Delivered,
    bool IsPermanentFailure,
    string? ErrorMessage = null);

/// <summary>
/// Filter specification for querying durable transactional outbox events (<c>GET /v1/outbox</c>).
/// </summary>
/// <param name="AllowedTenantIds">Authorized tenant identifiers (<see langword="null"/> for operator admins).</param>
/// <param name="TenantId">Optional explicit tenant filter.</param>
/// <param name="State">Optional delivery state filter (e.g., <see cref="OutboxDeliveryState.DeadLetter"/>).</param>
/// <param name="SubscriptionId">Optional target subscription identifier filter.</param>
/// <param name="Limit">Maximum rows to return (clamped to [1, 200]).</param>
public sealed record OutboxEventsQuery(
    IReadOnlyList<string>? AllowedTenantIds = null,
    TenantId? TenantId = null,
    OutboxDeliveryState? State = null,
    string? SubscriptionId = null,
    int Limit = 100);

/// <summary>
/// Authoritative transactional outbox store port (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public interface IOutboxStore
{
    /// <summary>
    /// Enqueues an outbox event idempotently.
    /// </summary>
    ValueTask EnqueueAsync(
        EventId eventId,
        RunId runId,
        GlobalTaskId taskId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        CancellationToken ct = default);

    /// <summary>
    /// Claims due <see cref="OutboxDeliveryState.Pending"/> or <see cref="OutboxDeliveryState.RetryWait"/> events.
    /// </summary>
    ValueTask<IReadOnlyList<OutboxEventRecord>> ClaimDueAsync(
        int maxBatch,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Marks an outbox event as <see cref="OutboxDeliveryState.Succeeded"/> and records delivery audit state.
    /// Must ONLY be called after explicit broker Publisher Confirm or HTTP 2xx ACK.
    /// </summary>
    ValueTask MarkSucceededAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Records a failed delivery attempt, incrementing attempts and moving to <see cref="OutboxDeliveryState.RetryWait"/>
    /// or <see cref="OutboxDeliveryState.DeadLetter"/> while preserving the event for audited replay.
    /// </summary>
    ValueTask MarkFailedAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        bool moveToDeadLetter,
        string errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Audits and resets a <see cref="OutboxDeliveryState.DeadLetter"/> event back to <see cref="OutboxDeliveryState.Pending"/>
    /// for controlled replay.
    /// </summary>
    ValueTask<bool> ReplayDeadLetterAsync(
        EventId eventId,
        string actor,
        DateTimeOffset utcNow,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves an outbox event record by <see cref="EventId"/>.
    /// </summary>
    ValueTask<OutboxEventRecord?> GetEventAsync(
        EventId eventId,
        CancellationToken ct = default);

    /// <summary>
    /// Retrieves all recorded <c>events.delivery</c> audit rows for <paramref name="eventId"/>.
    /// </summary>
    ValueTask<IReadOnlyList<DeliveryAttemptRecord>> GetDeliveriesAsync(
        EventId eventId,
        CancellationToken ct = default);

    /// <summary>
    /// Counts outbox events matching <paramref name="eventType"/>.
    /// </summary>
    ValueTask<long> CountByTypeAsync(
        string eventType,
        CancellationToken ct = default);

    /// <summary>
    /// Gets whether this store durably persists per-subscription fan-out states across retries.
    /// </summary>
    bool SupportsPerSubscriptionTracking => false;

    /// <summary>
    /// Enqueues an outbox event idempotently with explicit tenant attribution.
    /// </summary>
    ValueTask EnqueueAsync(
        EventId eventId,
        RunId runId,
        GlobalTaskId taskId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        TenantId? tenantId,
        CancellationToken ct = default) =>
        EnqueueAsync(eventId, runId, taskId, eventType, payloadUtf8Json, ct);

    /// <summary>
    /// Retrieves current per-subscription delivery states for <paramref name="eventId"/>.
    /// </summary>
    async ValueTask<IReadOnlyDictionary<string, OutboxSubscriptionTargetState>> GetSubscriptionStatesAsync(
        EventId eventId,
        CancellationToken ct = default)
    {
        IReadOnlyList<DeliveryAttemptRecord> deliveries = await GetDeliveriesAsync(eventId, ct).ConfigureAwait(false);
        if (deliveries.Count == 0)
        {
            return new Dictionary<string, OutboxSubscriptionTargetState>(StringComparer.Ordinal);
        }

        Dictionary<string, OutboxSubscriptionTargetState> states = new(StringComparer.Ordinal);
        foreach (IGrouping<string, DeliveryAttemptRecord> group in deliveries.GroupBy(static d => d.SubscriptionId, StringComparer.Ordinal))
        {
            DeliveryAttemptRecord? latest = null;
            bool anySucceeded = false;
            int count = 0;

            foreach (DeliveryAttemptRecord attempt in group)
            {
                count++;
                if (attempt.Status == DeliveryAttemptStatus.Succeeded)
                {
                    anySucceeded = true;
                }

                if (latest is null || attempt.DeliveryId >= latest.DeliveryId)
                {
                    latest = attempt;
                }
            }

            if (latest is null)
            {
                continue;
            }

            OutboxDeliveryState state = anySucceeded
                ? OutboxDeliveryState.Succeeded
                : latest.Status == DeliveryAttemptStatus.DeadLettered
                    ? OutboxDeliveryState.DeadLetter
                    : OutboxDeliveryState.RetryWait;

            states[group.Key] = new OutboxSubscriptionTargetState(
                group.Key,
                state,
                count,
                latest.NextRetryAtUtc ?? latest.AttemptedAtUtc,
                latest.ErrorMessage);
        }

        return states;
    }

    /// <summary>
    /// Records an individual subscription delivery attempt without prematurely overwriting the parent outbox event state.
    /// </summary>
    ValueTask RecordSubscriptionAttemptAsync(
        EventId eventId,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        DateTimeOffset? nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        ValueTask.CompletedTask;

    /// <summary>
    /// Claims due <see cref="OutboxDeliveryState.Pending"/>, <see cref="OutboxDeliveryState.RetryWait"/>,
    /// or lease-expired <see cref="OutboxDeliveryState.InFlight"/> events with an explicit lease duration.
    /// </summary>
    ValueTask<IReadOnlyList<OutboxEventRecord>> ClaimDueAsync(
        int maxBatch,
        DateTimeOffset utcNow,
        TimeSpan claimLeaseDuration,
        CancellationToken ct = default) =>
        ClaimDueAsync(maxBatch, utcNow, ct);

    /// <summary>
    /// Checks whether <paramref name="claimEpoch"/> is still the active <see cref="OutboxDeliveryState.InFlight"/> lease for <paramref name="eventId"/>.
    /// </summary>
    ValueTask<bool> IsClaimActiveAsync(
        EventId eventId,
        long claimEpoch,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        ValueTask.FromResult(true);

    /// <summary>
    /// Records an individual subscription delivery attempt fenced by <paramref name="claimEpoch"/>.
    /// </summary>
    ValueTask RecordSubscriptionAttemptAsync(
        EventId eventId,
        long claimEpoch,
        string subscriptionId,
        int attemptNumber,
        DeliveryAttemptStatus status,
        DateTimeOffset? nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        RecordSubscriptionAttemptAsync(
            eventId,
            subscriptionId,
            attemptNumber,
            status,
            nextRetryAtUtc,
            errorMessage,
            utcNow,
            ct);

    /// <summary>
    /// Finalizes the aggregate <c>events.outbox</c> state fenced by <paramref name="claimEpoch"/>.
    /// </summary>
    ValueTask FinalizeDispatchPassAsync(
        EventId eventId,
        long claimEpoch,
        OutboxDeliveryState targetState,
        string summarySubscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        FinalizeDispatchPassAsync(
            eventId,
            targetState,
            summarySubscriptionId,
            attemptNumber,
            nextRetryAtUtc,
            errorMessage,
            utcNow,
            ct);

    /// <summary>
    /// Finalizes the aggregate <c>events.outbox</c> state at the end of a fan-out dispatch pass.
    /// </summary>
    ValueTask FinalizeDispatchPassAsync(
        EventId eventId,
        OutboxDeliveryState targetState,
        string summarySubscriptionId,
        int attemptNumber,
        DateTimeOffset nextRetryAtUtc,
        string? errorMessage,
        DateTimeOffset utcNow,
        CancellationToken ct = default) =>
        targetState == OutboxDeliveryState.Succeeded
            ? MarkSucceededAsync(eventId, summarySubscriptionId, attemptNumber, utcNow, ct)
            : MarkFailedAsync(
                eventId,
                summarySubscriptionId,
                attemptNumber,
                nextRetryAtUtc,
                moveToDeadLetter: targetState == OutboxDeliveryState.DeadLetter,
                errorMessage ?? "Delivery failed.",
                utcNow,
                ct);

    /// <summary>
    /// Queries durable outbox events filtered by tenant scope, delivery state, and optional subscription identifier.
    /// </summary>
    ValueTask<IReadOnlyList<OutboxEventRecord>> QueryEventsAsync(
        OutboxEventsQuery query,
        CancellationToken ct = default) =>
        throw new NotSupportedException("QueryEventsAsync is not implemented by this IOutboxStore.");
}

/// <summary>
/// Outcome of attempting to acquire a two-phase processing lease in <c>events.inbox</c>.
/// </summary>
public enum InboxClaimOutcome
{
    /// <summary>
    /// Caller acquired the <c>Processing</c> lease with a monotonic <see cref="InboxProcessingClaim.ProcessingEpoch"/>.
    /// </summary>
    Acquired = 0,

    /// <summary>
    /// Event was already <c>Completed</c> for this consumer; caller should skip duplicate side effects.
    /// </summary>
    AlreadyCompleted = 1,

    /// <summary>
    /// Event is currently <c>Processing</c> under another unexpired lease; caller should retry later without skipping.
    /// </summary>
    CurrentlyInProgress = 2,
}

/// <summary>
/// Result of <see cref="IInboxStore.TryBeginProcessingAsync"/> carrying the fenced monotonic epoch.
/// </summary>
/// <param name="Outcome">Claim acquisition outcome.</param>
/// <param name="ProcessingEpoch">Monotonic fencing epoch assigned when <see cref="Outcome"/> is <see cref="InboxClaimOutcome.Acquired"/>.</param>
public readonly record struct InboxProcessingClaim(
    InboxClaimOutcome Outcome,
    long ProcessingEpoch = 0);

/// <summary>
/// Transient concurrency exception thrown when an <see cref="IInboxStore"/> entry is currently held under
/// another worker's active unexpired <c>Processing</c> lease or its monotonic <c>ProcessingEpoch</c> was lost.
/// Callers (e.g., RabbitMQ/Kafka consumers) MUST treat this as a transient conflict (requeue/retry) rather than
/// dead-lettering or silently deduplicating the event (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class InboxLeaseConflictException : IOException
{
    /// <summary>
    /// Initializes a new <see cref="InboxLeaseConflictException"/>.
    /// </summary>
    public InboxLeaseConflictException(string message, Exception? innerException = null)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Idempotent consumer inbox port keyed by <c>(consumer_id, event_id)</c> (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// Supports both single-phase compatible execution and crash-safe two-phase <c>Processing</c> leases with monotonic
/// <c>ProcessingEpoch</c> fencing.
/// </summary>
public interface IInboxStore
{
    /// <summary>
    /// Gets whether this store implements crash-safe two-phase <c>Processing</c> leases
    /// (<see cref="TryBeginProcessingAsync"/>, <see cref="TryAbortProcessingAsync"/>, <see cref="CompleteProcessingAsync"/>).
    /// </summary>
    bool SupportsTwoPhaseProcessing => false;

    /// <summary>
    /// Atomically executes <paramref name="handler"/> and persists <c>(consumerId, eventId)</c> into <c>events.inbox</c>
    /// so duplicate deliveries produce zero duplicate business side effects.
    /// </summary>
    /// <returns><see langword="true"/> if executed for the first time; <see langword="false"/> if already processed.</returns>
    ValueTask<bool> TryExecuteIdempotentAsync(
        string consumerId,
        EventId eventId,
        Func<CancellationToken, ValueTask> handler,
        CancellationToken ct = default);

    /// <summary>
    /// Single-phase compatibility helper recording <c>(consumerId, eventId)</c> directly as completed.
    /// Returns <see langword="true"/> if newly recorded; <see langword="false"/> if already present.
    /// </summary>
    ValueTask<bool> TryRecordAsync(
        string consumerId,
        EventId eventId,
        CancellationToken ct = default) =>
        TryExecuteIdempotentAsync(consumerId, eventId, static _ => ValueTask.CompletedTask, ct);

    /// <summary>
    /// Acquires (or reclaims after lease expiry) a fenced two-phase <c>Processing</c> lease for <c>(consumerId, eventId)</c>.
    /// </summary>
    ValueTask<InboxProcessingClaim> TryBeginProcessingAsync(
        string consumerId,
        EventId eventId,
        TimeSpan leaseDuration,
        CancellationToken ct = default) =>
        throw new NotSupportedException("This IInboxStore does not support two-phase processing leases.");

    /// <summary>
    /// Fenced abort removing an in-progress row ONLY when it is still in <c>Processing</c> state and matches
    /// <paramref name="processingEpoch"/> (never deleting a newer worker's lease or a <c>Completed</c> row).
    /// </summary>
    ValueTask<bool> TryAbortProcessingAsync(
        string consumerId,
        EventId eventId,
        long processingEpoch,
        CancellationToken ct = default) =>
        ValueTask.FromResult(false);

    /// <summary>
    /// Fenced commit transitioning an in-progress row matching <paramref name="processingEpoch"/> to <c>Completed</c>.
    /// </summary>
    ValueTask<bool> CompleteProcessingAsync(
        string consumerId,
        EventId eventId,
        long processingEpoch,
        CancellationToken ct = default) =>
        ValueTask.FromResult(false);

    /// <summary>
    /// Checks whether <c>(consumerId, eventId)</c> has already been completed in <c>events.inbox</c>.
    /// </summary>
    ValueTask<bool> HasProcessedAsync(
        string consumerId,
        EventId eventId,
        CancellationToken ct = default);
}

/// <summary>
/// Store managing durable delivery subscriptions (<c>events.subscription</c>).
/// </summary>
public interface ISubscriptionStore
{
    /// <summary>
    /// Creates or updates a delivery subscription.
    /// </summary>
    ValueTask UpsertSubscriptionAsync(
        DeliverySubscription subscription,
        CancellationToken ct = default);

    /// <summary>
    /// Lists active delivery subscriptions matching optional tenant and event type filters.
    /// </summary>
    ValueTask<IReadOnlyList<DeliverySubscription>> GetActiveSubscriptionsAsync(
        TenantId? tenantId = null,
        string? eventType = null,
        CancellationToken ct = default);

    /// <summary>
    /// Lists delivery subscriptions (active and inactive) filtered by authorized tenants, active status, and transport kind.
    /// </summary>
    ValueTask<IReadOnlyList<DeliverySubscription>> ListSubscriptionsAsync(
        IReadOnlyList<string>? allowedTenantIds = null,
        TenantId? tenantId = null,
        bool? isActive = null,
        SubscriptionKind? kind = null,
        int limit = 100,
        CancellationToken ct = default) =>
        throw new NotSupportedException("ListSubscriptionsAsync is not implemented by this ISubscriptionStore.");

    /// <summary>
    /// Deletes a tenant-owned delivery subscription by identifier.
    /// </summary>
    /// <returns><see langword="true"/> if deleted; <see langword="false"/> if no matching tenant-owned row existed.</returns>
    ValueTask<bool> DeleteSubscriptionAsync(
        string subscriptionId,
        TenantId tenantId,
        CancellationToken ct = default) =>
        throw new NotSupportedException("DeleteSubscriptionAsync is not implemented by this ISubscriptionStore.");
}

/// <summary>
/// External event delivery transport port (Webhook, RabbitMQ, or Kafka).
/// </summary>
public interface IDeliveryTransport
{
    /// <summary>
    /// Gets the subscription transport kind handled by this implementation.
    /// </summary>
    SubscriptionKind Kind { get; }

    /// <summary>
    /// Delivers a single compact <see cref="DeliveryMessage"/> to <paramref name="subscription"/>
    /// and returns explicit confirmation status.
    /// </summary>
    ValueTask<DeliveryResult> DeliverAsync(
        DeliverySubscription subscription,
        DeliveryMessage message,
        CancellationToken ct = default);
}
