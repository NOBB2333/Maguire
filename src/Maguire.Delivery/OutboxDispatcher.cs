using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Delivery;

/// <summary>
/// Configuration options for <see cref="OutboxDispatcher"/> (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class OutboxDispatcherOptions
{
    /// <summary>
    /// Gets the maximum number of due outbox events claimed per dispatch batch (defaults to 64).
    /// </summary>
    public int BatchSize { get; init; } = 64;

    /// <summary>
    /// Gets the maximum delivery attempts before moving an event to <see cref="OutboxDeliveryState.DeadLetter"/> (defaults to 5).
    /// </summary>
    public int MaxAttempts { get; init; } = 5;

    /// <summary>
    /// Gets the maximum permitted metadata/reference payload bytes per outbox message (defaults to 256 KiB; never full HTTP response bodies).
    /// </summary>
    public int MaxPayloadBytes { get; init; } = 256 * 1024;

    /// <summary>
    /// Gets the base retry delay before exponential backoff (defaults to 100ms).
    /// </summary>
    public TimeSpan BaseRetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Gets the maximum retry delay ceiling (defaults to 30s).
    /// </summary>
    public TimeSpan MaxRetryDelay { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the maximum additive jitter applied to retry delays (defaults to 25ms).
    /// </summary>
    public TimeSpan MaxJitter { get; init; } = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// Gets the lease duration applied when claiming due outbox events (defaults to 30s).
    /// </summary>
    public TimeSpan ClaimLeaseDuration { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for timestamps and retry scheduling.
    /// </summary>
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

/// <summary>
/// Summary of a single <see cref="OutboxDispatcher.DispatchDueOnceAsync"/> pass.
/// </summary>
/// <param name="Claimed">Total due outbox events evaluated.</param>
/// <param name="Succeeded">Events explicitly confirmed and marked <see cref="OutboxDeliveryState.Succeeded"/>.</param>
/// <param name="Retrying">Events scheduled for retry with exponential backoff + jitter.</param>
/// <param name="DeadLettered">Events transitioned to <see cref="OutboxDeliveryState.DeadLetter"/>.</param>
public readonly record struct OutboxDispatchSummary(
    int Claimed,
    int Succeeded,
    int Retrying,
    int DeadLettered);

/// <summary>
/// Transactional outbox dispatcher batching due metadata/reference events, verifying explicit Publisher Confirm / 2xx ACK,
/// and driving bounded exponential backoff + jitter + DLQ transitions (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class OutboxDispatcher
{
    private readonly IOutboxStore _outboxStore;
    private readonly ISubscriptionStore _subscriptionStore;
    private readonly IReadOnlyDictionary<SubscriptionKind, IDeliveryTransport> _transports;
    private readonly OutboxDispatcherOptions _options;

    /// <summary>
    /// Initializes a new <see cref="OutboxDispatcher"/>.
    /// </summary>
    public OutboxDispatcher(
        IOutboxStore outboxStore,
        ISubscriptionStore subscriptionStore,
        IEnumerable<IDeliveryTransport> transports,
        OutboxDispatcherOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(outboxStore);
        ArgumentNullException.ThrowIfNull(subscriptionStore);
        ArgumentNullException.ThrowIfNull(transports);

        _outboxStore = outboxStore;
        _subscriptionStore = subscriptionStore;
        _transports = transports.ToDictionary(static t => t.Kind);
        _options = options ?? new OutboxDispatcherOptions();

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxAttempts);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(_options.MaxPayloadBytes);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(_options.ClaimLeaseDuration, TimeSpan.Zero);
    }

    /// <summary>
    /// Claims due outbox events and dispatches them to matching active subscriptions,
    /// marking <see cref="OutboxDeliveryState.Succeeded"/> ONLY after explicit confirmation.
    /// </summary>
    public async ValueTask<OutboxDispatchSummary> DispatchDueOnceAsync(CancellationToken ct = default)
    {
        DateTimeOffset now = _options.TimeProvider.GetUtcNow().ToUniversalTime();
        DateTimeOffset claimDeadlineUtc = now + _options.ClaimLeaseDuration;
        IReadOnlyList<OutboxEventRecord> due = await _outboxStore
            .ClaimDueAsync(_options.BatchSize, now, _options.ClaimLeaseDuration, ct)
            .ConfigureAwait(false);

        int succeeded = 0;
        int retrying = 0;
        int deadLettered = 0;

        foreach (OutboxEventRecord ev in due)
        {
            int nextAttempt = ev.Attempts + 1;

            if (ev.PayloadUtf8Json.Length > _options.MaxPayloadBytes)
            {
                await _outboxStore.FinalizeDispatchPassAsync(
                    ev.EventId,
                    ev.ClaimEpoch,
                    OutboxDeliveryState.DeadLetter,
                    summarySubscriptionId: "__policy__",
                    nextAttempt,
                    now,
                    $"Outbox payload ({ev.PayloadUtf8Json.Length} bytes) exceeds MaxPayloadBytes ({_options.MaxPayloadBytes}).",
                    now,
                    ct).ConfigureAwait(false);
                deadLettered++;
                continue;
            }

            TenantId? resolvedTenantId = ResolveTenantId(ev);
            if (resolvedTenantId is null)
            {
                bool moveToDlq = nextAttempt >= _options.MaxAttempts;
                DateTimeOffset nextRetry = now + ComputeBackoffWithJitter(nextAttempt);
                await _outboxStore.FinalizeDispatchPassAsync(
                    ev.EventId,
                    ev.ClaimEpoch,
                    moveToDlq ? OutboxDeliveryState.DeadLetter : OutboxDeliveryState.RetryWait,
                    summarySubscriptionId: "__unroutable__",
                    nextAttempt,
                    nextRetry,
                    "Outbox event lacks authoritative tenant attribution and cannot be routed.",
                    now,
                    ct).ConfigureAwait(false);
                if (moveToDlq)
                {
                    deadLettered++;
                }
                else
                {
                    retrying++;
                }

                continue;
            }

            IReadOnlyList<DeliverySubscription> subs = await _subscriptionStore
                .GetActiveSubscriptionsAsync(resolvedTenantId, ev.EventType, ct)
                .ConfigureAwait(false);

            if (subs.Count == 0)
            {
                bool moveToDlq = nextAttempt >= _options.MaxAttempts;
                DateTimeOffset nextRetry = now + ComputeBackoffWithJitter(nextAttempt);
                await _outboxStore.FinalizeDispatchPassAsync(
                    ev.EventId,
                    ev.ClaimEpoch,
                    moveToDlq ? OutboxDeliveryState.DeadLetter : OutboxDeliveryState.RetryWait,
                    summarySubscriptionId: "__unroutable__",
                    nextAttempt,
                    nextRetry,
                    $"No active subscription matched tenant '{resolvedTenantId.Value.Value}' and event type '{ev.EventType}'.",
                    now,
                    ct).ConfigureAwait(false);
                if (moveToDlq)
                {
                    deadLettered++;
                }
                else
                {
                    retrying++;
                }

                continue;
            }

            DeliveryMessage message = new(
                ev.EventId,
                ev.RunId,
                ev.TaskId,
                ev.EventType,
                ev.PayloadUtf8Json,
                ev.CreatedAtUtc,
                PartitionKey: $"run:{ev.RunId.Value}");

            IReadOnlyDictionary<string, OutboxSubscriptionTargetState> existingStates = await _outboxStore
                .GetSubscriptionStatesAsync(ev.EventId, ct)
                .ConfigureAwait(false);
            bool isFreshReplayCycle = !_outboxStore.SupportsPerSubscriptionTracking &&
                                      ev.Attempts == 0 &&
                                      ev.DeliveryState == OutboxDeliveryState.Pending;

            int alreadySucceededCount = 0;
            int alreadyDeadLetterCount = 0;
            int succeededInPass = 0;
            int failedInPass = 0;
            bool anyRetryableFailure = false;
            bool claimLost = false;
            DateTimeOffset earliestNextRetry = DateTimeOffset.MaxValue;
            string? firstFailedSubId = null;
            string? firstFailureReason = null;
            string? lastSucceededSubId = null;

            foreach (DeliverySubscription sub in subs)
            {
                if (sub.TenantId != resolvedTenantId.Value)
                {
                    continue;
                }

                if (existingStates.TryGetValue(sub.SubscriptionId, out OutboxSubscriptionTargetState? priorState))
                {
                    if (priorState.State == OutboxDeliveryState.Succeeded)
                    {
                        alreadySucceededCount++;
                        lastSucceededSubId = sub.SubscriptionId;
                        continue;
                    }

                    if (priorState.State == OutboxDeliveryState.DeadLetter && !isFreshReplayCycle)
                    {
                        alreadyDeadLetterCount++;
                        firstFailedSubId ??= sub.SubscriptionId;
                        firstFailureReason ??= priorState.LastError ?? "Subscription previously dead-lettered.";
                        continue;
                    }
                }

                DateTimeOffset checkNow = _options.TimeProvider.GetUtcNow().ToUniversalTime();
                if (checkNow >= claimDeadlineUtc ||
                    !await _outboxStore.IsClaimActiveAsync(ev.EventId, ev.ClaimEpoch, checkNow, ct).ConfigureAwait(false))
                {
                    claimLost = true;
                    break;
                }

                int subAttempt = priorState is not null && _outboxStore.SupportsPerSubscriptionTracking
                    ? priorState.Attempts + 1
                    : nextAttempt;

                DeliveryResult result;
                if (!_transports.TryGetValue(sub.Kind, out IDeliveryTransport? transport))
                {
                    result = new DeliveryResult(
                        false,
                        IsPermanentFailure: false,
                        $"No IDeliveryTransport registered for kind '{sub.Kind}'.");
                }
                else
                {
                    try
                    {
                        result = await transport.DeliverAsync(sub, message, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        result = new DeliveryResult(false, IsPermanentFailure: false, $"{ex.GetType().Name}: {ex.Message}");
                    }
                }

                DateTimeOffset recordNow = _options.TimeProvider.GetUtcNow().ToUniversalTime();
                if (result.Delivered)
                {
                    await _outboxStore.RecordSubscriptionAttemptAsync(
                        ev.EventId,
                        ev.ClaimEpoch,
                        sub.SubscriptionId,
                        subAttempt,
                        DeliveryAttemptStatus.Succeeded,
                        nextRetryAtUtc: null,
                        errorMessage: null,
                        recordNow,
                        ct).ConfigureAwait(false);
                    succeededInPass++;
                    lastSucceededSubId = sub.SubscriptionId;
                }
                else
                {
                    bool subPermanent = result.IsPermanentFailure || subAttempt >= _options.MaxAttempts;
                    DateTimeOffset subNextRetry = recordNow + ComputeBackoffWithJitter(subAttempt);
                    string reason = result.ErrorMessage ?? "Delivery confirmation was not received.";
                    DeliveryAttemptStatus status = subPermanent
                        ? DeliveryAttemptStatus.DeadLettered
                        : DeliveryAttemptStatus.FailedRetryable;

                    await _outboxStore.RecordSubscriptionAttemptAsync(
                        ev.EventId,
                        ev.ClaimEpoch,
                        sub.SubscriptionId,
                        subAttempt,
                        status,
                        subPermanent ? null : subNextRetry,
                        reason,
                        recordNow,
                        ct).ConfigureAwait(false);

                    failedInPass++;
                    firstFailedSubId ??= sub.SubscriptionId;
                    firstFailureReason ??= reason;

                    if (!subPermanent)
                    {
                        anyRetryableFailure = true;
                        if (subNextRetry < earliestNextRetry)
                        {
                            earliestNextRetry = subNextRetry;
                        }
                    }
                }
            }

            if (claimLost)
            {
                continue;
            }

            DateTimeOffset finalizeNow = _options.TimeProvider.GetUtcNow().ToUniversalTime();
            if (failedInPass == 0 && alreadyDeadLetterCount == 0 && (succeededInPass > 0 || alreadySucceededCount > 0))
            {
                await _outboxStore.FinalizeDispatchPassAsync(
                    ev.EventId,
                    ev.ClaimEpoch,
                    OutboxDeliveryState.Succeeded,
                    lastSucceededSubId ?? subs[0].SubscriptionId,
                    nextAttempt,
                    finalizeNow,
                    errorMessage: null,
                    finalizeNow,
                    ct).ConfigureAwait(false);
                succeeded++;
            }
            else if (anyRetryableFailure)
            {
                DateTimeOffset retryAt = earliestNextRetry == DateTimeOffset.MaxValue
                    ? finalizeNow + ComputeBackoffWithJitter(nextAttempt)
                    : earliestNextRetry;
                await _outboxStore.FinalizeDispatchPassAsync(
                    ev.EventId,
                    ev.ClaimEpoch,
                    OutboxDeliveryState.RetryWait,
                    firstFailedSubId ?? subs[0].SubscriptionId,
                    nextAttempt,
                    retryAt,
                    firstFailureReason ?? "Delivery failed.",
                    finalizeNow,
                    ct).ConfigureAwait(false);
                retrying++;
            }
            else
            {
                await _outboxStore.FinalizeDispatchPassAsync(
                    ev.EventId,
                    ev.ClaimEpoch,
                    OutboxDeliveryState.DeadLetter,
                    firstFailedSubId ?? subs[0].SubscriptionId,
                    nextAttempt,
                    finalizeNow,
                    firstFailureReason ?? "Delivery failed.",
                    finalizeNow,
                    ct).ConfigureAwait(false);
                deadLettered++;
            }
        }

        return new OutboxDispatchSummary(due.Count, succeeded, retrying, deadLettered);
    }

    private static TenantId? ResolveTenantId(OutboxEventRecord ev) =>
        ev.TenantId is { } explicitTenant && !string.IsNullOrWhiteSpace(explicitTenant.Value)
            ? explicitTenant
            : null;

    private TimeSpan ComputeBackoffWithJitter(int attemptNumber)
    {
        double exponent = Math.Max(0, attemptNumber - 1);
        double rawMs = _options.BaseRetryDelay.TotalMilliseconds * Math.Pow(2.0, Math.Min(exponent, 20));
        double cappedMs = Math.Min(rawMs, _options.MaxRetryDelay.TotalMilliseconds);
        double jitterMs = _options.MaxJitter > TimeSpan.Zero
            ? Random.Shared.NextDouble() * _options.MaxJitter.TotalMilliseconds
            : 0.0;
        return TimeSpan.FromMilliseconds(Math.Max(0.0, cappedMs + jitterMs));
    }
}
