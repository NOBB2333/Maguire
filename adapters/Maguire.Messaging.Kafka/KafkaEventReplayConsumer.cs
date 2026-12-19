using System.Globalization;
using Maguire.Abstractions.Ports;

namespace Maguire.Messaging.Kafka;

/// <summary>
/// Kafka event consumer and explicit offset replay driver committing offsets strictly AFTER
/// <see cref="IInboxStore.TryExecuteIdempotentAsync"/> completes (or after poison-message DLQ publication
/// when <c>x-maguire-event-id</c> is missing or invalid) (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>, <c>Q-05</c>).
/// </summary>
public sealed class KafkaEventReplayConsumer
{
    private readonly IKafkaConsumerSession _consumer;
    private readonly IInboxStore _inboxStore;
    private readonly string _consumerId;
    private readonly IKafkaProducerSession? _dlqProducer;
    private readonly string? _dlqTopic;
    private readonly TimeSpan _processingLease;

    /// <summary>
    /// Initializes a new <see cref="KafkaEventReplayConsumer"/>.
    /// </summary>
    public KafkaEventReplayConsumer(
        IKafkaConsumerSession consumer,
        IInboxStore inboxStore,
        string consumerId = "kafka-inbox",
        IKafkaProducerSession? dlqProducer = null,
        string? dlqTopic = null,
        TimeSpan? processingLease = null)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(inboxStore);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerId);

        if (consumer.IsAutoCommitEnabled)
        {
            throw new InvalidOperationException("KafkaEventReplayConsumer requires EnableAutoCommit = false.");
        }

        TimeSpan lease = processingLease ?? TimeSpan.FromSeconds(30);
        if (lease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(processingLease), "ProcessingLease must be positive.");
        }

        _consumer = consumer;
        _inboxStore = inboxStore;
        _consumerId = consumerId.Trim();
        _dlqProducer = dlqProducer;
        _dlqTopic = string.IsNullOrWhiteSpace(dlqTopic) ? null : dlqTopic.Trim();
        _processingLease = lease;
    }

    /// <summary>
    /// Consumes a single available record, executes idempotent inbox processing, and commits the Kafka offset
    /// ONLY if inbox persistence succeeded. Records lacking a valid positive <c>EventId</c> bypass
    /// <see cref="IInboxStore"/> and route directly to the configured DLQ topic before committing offset.
    /// </summary>
    public async ValueTask<bool> PollAndProcessOnceAsync(
        TimeSpan pollTimeout,
        Func<KafkaConsumedRecord, CancellationToken, ValueTask> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(handler);
        KafkaConsumedRecord? record = await _consumer.ConsumeAsync(pollTimeout, ct).ConfigureAwait(false);
        if (record is null)
        {
            return false;
        }

        if (!record.HasValidEventId || !record.EventId.IsValid)
        {
            if (_dlqProducer is null)
            {
                throw new InvalidOperationException(
                    $"Kafka record on topic '{record.Topic}' partition {record.Partition} offset {record.Offset} lacks a valid positive x-maguire-event-id and no DLQ producer is configured.");
            }

            string targetDlqTopic = _dlqTopic ?? $"{record.Topic}.dlq";
            string partitionKey = string.IsNullOrWhiteSpace(record.Key)
                ? $"dlq:{record.Topic}:{record.Partition.ToString(CultureInfo.InvariantCulture)}:{record.Offset.ToString(CultureInfo.InvariantCulture)}"
                : record.Key;

            Dictionary<string, string> headers = new(StringComparer.Ordinal)
            {
                ["x-maguire-dlq-reason"] = "missing_or_invalid_event_id",
                ["x-maguire-source-topic"] = record.Topic,
                ["x-maguire-source-partition"] = record.Partition.ToString(CultureInfo.InvariantCulture),
                ["x-maguire-source-offset"] = record.Offset.ToString(CultureInfo.InvariantCulture),
            };

            KafkaProduceReceipt dlqReceipt = await _dlqProducer.ProduceDeadLetterAsync(
                targetDlqTopic,
                partitionKey,
                record.EventType,
                record.PayloadUtf8Json,
                headers,
                ct).ConfigureAwait(false);

            if (!dlqReceipt.Persisted)
            {
                throw new InvalidOperationException(
                    $"Failed to route poison Kafka record to DLQ topic '{targetDlqTopic}': {dlqReceipt.ErrorReason ?? "persistence not confirmed"}.");
            }

            await _consumer.CommitOffsetAsync(record, ct).ConfigureAwait(false);
            return true;
        }

        if (_inboxStore.SupportsTwoPhaseProcessing)
        {
            InboxProcessingClaim claim = await _inboxStore
                .TryBeginProcessingAsync(_consumerId, record.EventId, _processingLease, ct)
                .ConfigureAwait(false);

            if (claim.Outcome == InboxClaimOutcome.CurrentlyInProgress)
            {
                throw new InboxLeaseConflictException(
                    $"Event '{record.EventId}' is currently being processed under an active lease for consumer '{_consumerId}'.");
            }

            if (claim.Outcome == InboxClaimOutcome.Acquired)
            {
                try
                {
                    await handler(record, ct).ConfigureAwait(false);
                }
                catch
                {
                    try
                    {
                        _ = await _inboxStore
                            .TryAbortProcessingAsync(_consumerId, record.EventId, claim.ProcessingEpoch, CancellationToken.None)
                            .ConfigureAwait(false);
                    }
                    catch
                    {
                    }

                    throw;
                }

                bool completed = await _inboxStore
                    .CompleteProcessingAsync(_consumerId, record.EventId, claim.ProcessingEpoch, ct)
                    .ConfigureAwait(false);
                if (!completed)
                {
                    throw new InboxLeaseConflictException(
                        $"Inbox processing lease epoch {claim.ProcessingEpoch} for ({_consumerId}, {record.EventId}) was lost before completion.");
                }
            }
        }
        else
        {
            await _inboxStore.TryExecuteIdempotentAsync(
                _consumerId,
                record.EventId,
                token => handler(record, token),
                ct).ConfigureAwait(false);
        }

        await _consumer.CommitOffsetAsync(record, ct).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Explicitly seeks a topic partition to <paramref name="offset"/> for deterministic replay.
    /// </summary>
    public ValueTask SeekForReplayAsync(string topic, int partition, long offset, CancellationToken ct = default) =>
        _consumer.SeekAsync(topic, partition, offset, ct);
}
