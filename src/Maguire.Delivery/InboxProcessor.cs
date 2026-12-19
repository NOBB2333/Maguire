using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Delivery;

/// <summary>
/// Idempotent consumer inbox processor guaranteeing at-most-once business side effects per <c>(consumerId, eventId)</c>
/// across retries, confirm-loss re-deliveries, crashed in-flight handlers, and dead-letter replays (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// Automatically upgrades to two-phase <c>Processing</c> leases with monotonic <c>ProcessingEpoch</c> fencing when supported.
/// </summary>
public sealed class InboxProcessor
{
    private readonly IInboxStore _inboxStore;
    private readonly TimeSpan _processingLease;
    private long _processedCount;
    private long _deduplicatedCount;

    /// <summary>
    /// Initializes a new <see cref="InboxProcessor"/>.
    /// </summary>
    public InboxProcessor(IInboxStore inboxStore, TimeSpan? processingLease = null)
    {
        ArgumentNullException.ThrowIfNull(inboxStore);
        TimeSpan lease = processingLease ?? TimeSpan.FromSeconds(30);
        if (lease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(processingLease), "ProcessingLease must be positive.");
        }

        _inboxStore = inboxStore;
        _processingLease = lease;
    }

    /// <summary>
    /// Gets the configured two-phase processing lease duration.
    /// </summary>
    public TimeSpan ProcessingLease => _processingLease;

    /// <summary>
    /// Gets the count of events that produced a committed business side effect.
    /// </summary>
    public long ProcessedCount => Interlocked.Read(ref _processedCount);

    /// <summary>
    /// Gets the count of duplicate deliveries skipped by the inbox idempotency key.
    /// </summary>
    public long DeduplicatedCount => Interlocked.Read(ref _deduplicatedCount);

    /// <summary>
    /// Atomically processes <paramref name="eventId"/> for <paramref name="consumerId"/> using <see cref="IInboxStore"/>.
    /// Returns <see langword="true"/> if executed; <see langword="false"/> if deduplicated.
    /// </summary>
    public async ValueTask<bool> ProcessAsync(
        string consumerId,
        EventId eventId,
        Func<CancellationToken, ValueTask> handler,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);
        ArgumentNullException.ThrowIfNull(handler);

        string trimmedConsumer = consumerId.Trim();
        if (_inboxStore.SupportsTwoPhaseProcessing)
        {
            InboxProcessingClaim claim = await _inboxStore
                .TryBeginProcessingAsync(trimmedConsumer, eventId, _processingLease, ct)
                .ConfigureAwait(false);

            if (claim.Outcome == InboxClaimOutcome.AlreadyCompleted)
            {
                Interlocked.Increment(ref _deduplicatedCount);
                return false;
            }

            if (claim.Outcome == InboxClaimOutcome.CurrentlyInProgress)
            {
                throw new InboxLeaseConflictException(
                    $"Event '{eventId}' is currently being processed under an active lease for consumer '{trimmedConsumer}'.");
            }

            try
            {
                await handler(ct).ConfigureAwait(false);
            }
            catch
            {
                try
                {
                    // Fenced abort: NEVER deletes a newer worker's active epoch or a Completed row!
                    _ = await _inboxStore
                        .TryAbortProcessingAsync(trimmedConsumer, eventId, claim.ProcessingEpoch, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch
                {
                    // Never mask original handler exception; expired Processing leases recover safely.
                }

                throw;
            }

            // Strictly OUTSIDE the handler catch block so a CompleteProcessingAsync error never aborts a committed handler.
            bool completed = await _inboxStore
                .CompleteProcessingAsync(trimmedConsumer, eventId, claim.ProcessingEpoch, ct)
                .ConfigureAwait(false);
            if (!completed)
            {
                throw new InboxLeaseConflictException(
                    $"Inbox processing lease epoch {claim.ProcessingEpoch} for ({trimmedConsumer}, {eventId}) was lost before completion.");
            }

            Interlocked.Increment(ref _processedCount);
            return true;
        }

        bool executed = await _inboxStore
            .TryExecuteIdempotentAsync(trimmedConsumer, eventId, handler, ct)
            .ConfigureAwait(false);

        if (executed)
        {
            Interlocked.Increment(ref _processedCount);
        }
        else
        {
            Interlocked.Increment(ref _deduplicatedCount);
        }

        return executed;
    }
}
