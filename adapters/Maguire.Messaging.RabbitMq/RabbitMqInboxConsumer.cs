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
            await _session.NackAsync(message.DeliveryTag, requeue: false, ct).ConfigureAwait(false);
            return;
        }

        try
        {
            await _inboxStore.TryExecuteIdempotentAsync(
                _options.ConsumerId,
                message.EventId,
                token => handler(message, token),
                ct).ConfigureAwait(false);

            await _session.AckAsync(message.DeliveryTag, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            await TryNackRequeueAsync(message.DeliveryTag).ConfigureAwait(false);
            throw;
        }
        catch (OperationCanceledException)
        {
            await TryNackRequeueAsync(message.DeliveryTag).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            await TryNackRequeueAsync(message.DeliveryTag).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // Permanent handler/contract failure -> route to DLQ via requeue: false.
            await _session.NackAsync(message.DeliveryTag, requeue: false, ct).ConfigureAwait(false);
        }
        catch
        {
            await _session.NackAsync(message.DeliveryTag, requeue: true, ct).ConfigureAwait(false);
        }
    }

    private async ValueTask TryNackRequeueAsync(ulong deliveryTag)
    {
        try
        {
            await _session.NackAsync(deliveryTag, requeue: true, CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }
        catch (OperationCanceledException)
        {
        }
    }
}
