using Maguire.Abstractions.Ports;

namespace Maguire.Messaging.RabbitMq;

/// <summary>
/// Options configuring <see cref="RabbitMqInboxConsumer"/> bounded prefetch and ack/DLQ semantics.
/// </summary>
public sealed class RabbitMqInboxConsumerOptions
{
    /// <summary>
    /// Gets the consumer identifier used for <c>events.inbox</c> deduplication.
    /// </summary>
    public string ConsumerId { get; init; } = "rabbitmq-inbox";

    /// <summary>
    /// Gets the bounded <c>BasicQos</c> prefetch count (defaults to 32).
    /// </summary>
    public ushort PrefetchCount { get; init; } = 32;

    /// <summary>
    /// Gets the two-phase inbox processing lease duration when <see cref="IInboxStore.SupportsTwoPhaseProcessing"/> is enabled (defaults to 30 seconds).
    /// </summary>
    public TimeSpan ProcessingLease { get; init; } = TimeSpan.FromSeconds(30);
}

/// <summary>
/// RabbitMQ consumer binding <c>BasicQos</c> bounded prefetch, <see cref="IInboxStore"/> idempotent execution,
/// manual <c>BasicAckAsync</c> strictly after commit, and <c>BasicNackAsync(requeue: false)</c> DLQ routing (<c>R08</c>).
/// </summary>
public sealed class RabbitMqInboxConsumer
{
    private readonly IRabbitMqChannelSession _session;
    private readonly IInboxStore _inboxStore;
    private readonly RabbitMqInboxConsumerOptions _options;

    /// <summary>
    /// Initializes a new <see cref="RabbitMqInboxConsumer"/>.
    /// </summary>
    public RabbitMqInboxConsumer(
        IRabbitMqChannelSession session,
        IInboxStore inboxStore,
        RabbitMqInboxConsumerOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(inboxStore);
        _session = session;
        _inboxStore = inboxStore;
        _options = options ?? new RabbitMqInboxConsumerOptions();
        ArgumentException.ThrowIfNullOrWhiteSpace(_options.ConsumerId);
        ArgumentOutOfRangeException.ThrowIfZero(_options.PrefetchCount);
        if (_options.ProcessingLease <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "ProcessingLease must be positive.");
        }
    }

    /// <summary>
    /// Configures bounded prefetch and starts consuming from <paramref name="queueName"/>.
    /// </summary>
    public async ValueTask StartAsync(
        string queueName,
        Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> handler,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        ArgumentNullException.ThrowIfNull(handler);

        await _session.SetPrefetchAsync(_options.PrefetchCount, ct).ConfigureAwait(false);
        await _session.StartConsumingAsync(
            queueName,
            (msg, token) => HandleMessageAsync(msg, handler, token),
            ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Handles a single received RabbitMQ delivery: executes <see cref="IInboxStore.TryExecuteIdempotentAsync"/>,
    /// calls <c>BasicAckAsync</c> ONLY after commit succeeds, or <c>BasicNackAsync(requeue: false)</c> on permanent failure.
    /// </summary>
    public async ValueTask HandleMessageAsync(
        RabbitMqReceivedMessage message,
        Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> handler,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(handler);

        if (!message.HasValidEventId || !message.EventId.IsValid)
        {
            // Fail-closed: poison message without a valid positive EventId routes straight to RabbitMQ DLQ
            // without touching IInboxStore or invoking the handler (Q-05).
            await _session.NackAsync(message.DeliveryTag, message.ChannelGeneration, requeue: false, ct).ConfigureAwait(false);
            return;
        }

        try
        {
            if (_inboxStore.SupportsTwoPhaseProcessing)
            {
                string consumerId = _options.ConsumerId.Trim();
                InboxProcessingClaim claim = await _inboxStore
                    .TryBeginProcessingAsync(consumerId, message.EventId, _options.ProcessingLease, ct)
                    .ConfigureAwait(false);

                if (claim.Outcome == InboxClaimOutcome.CurrentlyInProgress)
                {
                    throw new InboxLeaseConflictException(
                        $"Event '{message.EventId}' is currently being processed under an active lease for consumer '{consumerId}'.");
                }

                if (claim.Outcome == InboxClaimOutcome.Acquired)
                {
                    try
                    {
                        await handler(message, ct).ConfigureAwait(false);
                    }
                    catch
                    {
                        try
                        {
                            _ = await _inboxStore
                                .TryAbortProcessingAsync(consumerId, message.EventId, claim.ProcessingEpoch, CancellationToken.None)
                                .ConfigureAwait(false);
                        }
                        catch
                        {
                        }

                        throw;
                    }

                    bool completed = await _inboxStore
                        .CompleteProcessingAsync(consumerId, message.EventId, claim.ProcessingEpoch, ct)
                        .ConfigureAwait(false);
                    if (!completed)
                    {
                        throw new InboxLeaseConflictException(
                            $"Inbox processing lease epoch {claim.ProcessingEpoch} for ({consumerId}, {message.EventId}) was lost before completion.");
                    }
                }
            }
            else
            {
                await _inboxStore.TryExecuteIdempotentAsync(
                    _options.ConsumerId,
                    message.EventId,
                    token => handler(message, token),
                    ct).ConfigureAwait(false);
            }
        }
        catch (InboxLeaseConflictException)
        {
            // Transient concurrent lease conflict -> MUST requeue (NEVER dead-letter to DLQ!).
            await _session.NackAsync(message.DeliveryTag, message.ChannelGeneration, requeue: true, ct).ConfigureAwait(false);
            return;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            await TryNackRequeueAsync(message.DeliveryTag, message.ChannelGeneration).ConfigureAwait(false);
            throw;
        }
        catch (OperationCanceledException)
        {
            await TryNackRequeueAsync(message.DeliveryTag, message.ChannelGeneration).ConfigureAwait(false);
            return;
        }
        catch (ObjectDisposedException)
        {
            await TryNackRequeueAsync(message.DeliveryTag, message.ChannelGeneration).ConfigureAwait(false);
            return;
        }
        catch (InvalidOperationException)
        {
            // Permanent handler/contract failure -> route to DLQ via requeue: false.
            await _session.NackAsync(message.DeliveryTag, message.ChannelGeneration, requeue: false, ct).ConfigureAwait(false);
            return;
        }
        catch
        {
            await _session.NackAsync(message.DeliveryTag, message.ChannelGeneration, requeue: true, ct).ConfigureAwait(false);
            return;
        }

        // Executed strictly OUTSIDE the failure catch blocks so an AckAsync channel error after inbox commit
        // NEVER dead-letters an already-committed event.
        await _session.AckAsync(message.DeliveryTag, message.ChannelGeneration, ct).ConfigureAwait(false);
    }

    private async ValueTask TryNackRequeueAsync(ulong deliveryTag, long channelGeneration)
    {
        try
        {
            await _session.NackAsync(deliveryTag, channelGeneration, requeue: true, CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }
        catch (OperationCanceledException)
        {
        }
        catch (InvalidOperationException)
        {
        }
    }
}
