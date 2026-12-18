using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;

namespace Maguire.Delivery;

/// <summary>
/// Idempotent consumer inbox processor guaranteeing at-most-once business side effects per <c>(consumerId, eventId)</c>
/// across retries, confirm-loss re-deliveries, and dead-letter replays (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class InboxProcessor
{
    private readonly IInboxStore _inboxStore;
    private long _processedCount;
    private long _deduplicatedCount;

    /// <summary>
    /// Initializes a new <see cref="InboxProcessor"/>.
    /// </summary>
    public InboxProcessor(IInboxStore inboxStore)
    {
        ArgumentNullException.ThrowIfNull(inboxStore);
        _inboxStore = inboxStore;
    }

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

        bool executed = await _inboxStore
            .TryExecuteIdempotentAsync(consumerId.Trim(), eventId, handler, ct)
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
