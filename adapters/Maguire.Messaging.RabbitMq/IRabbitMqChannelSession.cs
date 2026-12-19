using System.Globalization;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Maguire.Messaging.RabbitMq;

/// <summary>
/// Envelope received by <see cref="RabbitMqInboxConsumer"/> carrying delivery tag, channel generation fence, and outbox metadata.
/// </summary>
public sealed record RabbitMqReceivedMessage(
    ulong DeliveryTag,
    EventId EventId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    bool HasValidEventId = true,
    long ChannelGeneration = 0);

/// <summary>
/// Result returned by <see cref="IRabbitMqChannelSession.PublishMandatoryAsync"/>.
/// </summary>
public readonly record struct RabbitMqPublishResult(
    bool Confirmed,
    bool WasReturnedUnroutable,
    string? FailureReason = null);

/// <summary>
/// Clean session abstraction wrapping <see cref="IChannel"/> (<c>RabbitMQ.Client</c> v7)
/// for mandatory routing, publisher confirms, bounded prefetch, generation-fenced manual ack/nack, and reconnect (<c>R08</c>).
/// </summary>
public interface IRabbitMqChannelSession : IAsyncDisposable
{
    /// <summary>
    /// Gets the current active consumer channel generation used to fence delivery-tag acknowledgements.
    /// </summary>
    long CurrentChannelGeneration => 0;

    /// <summary>
    /// Publishes a persistent message with <c>mandatory = true</c> and awaits explicit publisher confirm
    /// while detecting <c>BasicReturn</c> unroutable rejections.
    /// </summary>
    ValueTask<RabbitMqPublishResult> PublishMandatoryAsync(
        string exchange,
        string routingKey,
        DeliveryMessage message,
        CancellationToken ct = default);

    /// <summary>
    /// Configures bounded consumer prefetch (<c>BasicQos</c>).
    /// </summary>
    ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default);

    /// <summary>
    /// Starts consuming messages from <paramref name="queueName"/> with <c>autoAck = false</c>.
    /// </summary>
    ValueTask StartConsumingAsync(
        string queueName,
        Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage,
        CancellationToken ct = default);

    /// <summary>
    /// Explicitly acknowledges a consumed message after <c>InboxProcessor</c> commit.
    /// </summary>
    ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default);

    /// <summary>
    /// Explicitly acknowledges a consumed message fenced by <paramref name="channelGeneration"/>.
    /// </summary>
    ValueTask AckAsync(ulong deliveryTag, long channelGeneration, CancellationToken ct = default) =>
        AckAsync(deliveryTag, ct);

    /// <summary>
    /// Explicitly negatively acknowledges a consumed message (<c>requeue = false</c> routes to DLQ).
    /// </summary>
    ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default);

    /// <summary>
    /// Explicitly negatively acknowledges a consumed message fenced by <paramref name="channelGeneration"/>.
    /// </summary>
    ValueTask NackAsync(ulong deliveryTag, long channelGeneration, bool requeue, CancellationToken ct = default) =>
        NackAsync(deliveryTag, requeue, ct);

    /// <summary>
    /// Re-establishes RabbitMQ connections/channels cleanly and advances <see cref="CurrentChannelGeneration"/>.
    /// </summary>
    ValueTask ReconnectAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
}

/// <summary>
/// Production <see cref="IRabbitMqChannelSession"/> backed by <c>RabbitMQ.Client 7.x</c> with strictly separate
/// publisher and consumer connections/channels (zero single-channel contention/deadlock), an O(1) active-publish
/// return latch, durable exchange/queue/DLX/DLQ topology declaration, monotonic channel-generation fencing,
/// body frame copying, and clean automatic reconnection.
/// </summary>
public sealed class RabbitMqChannelSession : IRabbitMqChannelSession
{
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly TimeSpan DefaultPublishTimeout = TimeSpan.FromSeconds(10);

    private readonly IConnectionFactory _factory;
    private readonly TimeSpan _publishTimeout;
    private readonly SemaphoreSlim _pubGate = new(1, 1);
    private readonly SemaphoreSlim _subGate = new(1, 1);
    private readonly Lock _returnLatchGate = new();

    private IConnection? _pubConnection;
    private IChannel? _pubChannel;
    private string? _activePublishNonce;
    private string? _activeReturnReason;

    private IConnection? _subConnection;
    private IChannel? _subChannel;
    private string? _consumerTag;
    private ushort _prefetchCount;
    private string? _activeQueueName;
    private Func<RabbitMqReceivedMessage, CancellationToken, ValueTask>? _activeHandler;
    private long _channelGeneration;
    private int _disposed;

    private RabbitMqChannelSession(
        IConnectionFactory factory,
        IConnection pubConnection,
        IChannel pubChannel,
        TimeSpan publishTimeout)
    {
        _factory = factory;
        _pubConnection = pubConnection;
        _pubChannel = pubChannel;
        _publishTimeout = publishTimeout;
        _pubChannel.BasicReturnAsync += OnBasicReturnAsync;
    }

    /// <summary>
    /// Gets the current active consumer channel generation used to fence delivery-tag acknowledgements.
    /// </summary>
    public long CurrentChannelGeneration => Volatile.Read(ref _channelGeneration);

    /// <summary>
    /// Gets whether the dedicated publisher connection and channel are currently open and healthy.
    /// </summary>
    public bool IsPublisherHealthy =>
        Volatile.Read(ref _disposed) == 0 &&
        _pubConnection is { IsOpen: true } &&
        _pubChannel is { IsOpen: true };

    /// <summary>
    /// Gets whether the dedicated consumer connection and channel are open (or not yet started).
    /// </summary>
    public bool IsConsumerHealthy =>
        Volatile.Read(ref _disposed) == 0 &&
        (_subConnection is null || _subConnection.IsOpen) &&
        (_subChannel is null || _subChannel.IsOpen);

    /// <summary>
    /// Gets whether this session has not been disposed and its active publisher/consumer connections are healthy.
    /// </summary>
    public bool IsHealthy => IsPublisherHealthy && IsConsumerHealthy;

    /// <summary>
    /// Connects to RabbitMQ using <paramref name="factory"/> and opens a dedicated publisher-confirm-tracked connection/channel.
    /// A separate dedicated consumer connection/channel is opened lazily when consuming starts.
    /// </summary>
    public static async ValueTask<RabbitMqChannelSession> ConnectAsync(
        IConnectionFactory factory,
        CancellationToken ct = default) =>
        await ConnectAsync(factory, DefaultPublishTimeout, ct).ConfigureAwait(false);

    /// <summary>
    /// Connects to RabbitMQ using <paramref name="factory"/> with an explicit publisher confirmation timeout.
    /// </summary>
    public static async ValueTask<RabbitMqChannelSession> ConnectAsync(
        IConnectionFactory factory,
        TimeSpan publishTimeout,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(factory);
        if (publishTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(publishTimeout), "PublishTimeout must be positive.");
        }

        IConnection pubConnection = await factory.CreateConnectionAsync(ct).ConfigureAwait(false);
        try
        {
            IChannel pubChannel = await pubConnection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: true,
                    publisherConfirmationTrackingEnabled: true),
                ct).ConfigureAwait(false);
            return new RabbitMqChannelSession(factory, pubConnection, pubChannel, publishTimeout);
        }
        catch
        {
            await pubConnection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Declares a durable RabbitMQ exchange, Dead Letter Exchange (DLX), Dead Letter Queue (DLQ),
    /// and main durable queue bound with <c>x-dead-letter-exchange</c> and <c>x-dead-letter-routing-key</c>.
    /// </summary>
    public async ValueTask DeclareDurableTopologyAsync(
        string exchange,
        string queueName,
        string routingKey,
        string? deadLetterExchange = null,
        string? deadLetterQueue = null,
        string deadLetterRoutingKey = "dead-letter",
        string exchangeType = ExchangeType.Topic,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(exchange);
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        ArgumentException.ThrowIfNullOrWhiteSpace(routingKey);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        string exName = exchange.Trim();
        string qName = queueName.Trim();
        string rKey = routingKey.Trim();
        string dlx = string.IsNullOrWhiteSpace(deadLetterExchange) ? $"{exName}.dlx" : deadLetterExchange.Trim();
        string dlq = string.IsNullOrWhiteSpace(deadLetterQueue) ? $"{qName}.dlq" : deadLetterQueue.Trim();
        string dlk = string.IsNullOrWhiteSpace(deadLetterRoutingKey) ? "dead-letter" : deadLetterRoutingKey.Trim();

        await _pubGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            IChannel channel = await EnsurePublisherChannelLockedAsync(ct).ConfigureAwait(false);

            await channel.ExchangeDeclareAsync(
                exchange: exName,
                type: string.IsNullOrWhiteSpace(exchangeType) ? ExchangeType.Topic : exchangeType.Trim(),
                durable: true,
                autoDelete: false,
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);

            await channel.ExchangeDeclareAsync(
                exchange: dlx,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false,
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);

            await channel.QueueDeclareAsync(
                queue: dlq,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);

            await channel.QueueBindAsync(
                queue: dlq,
                exchange: dlx,
                routingKey: dlk,
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);

            Dictionary<string, object?> queueArgs = new(StringComparer.Ordinal)
            {
                ["x-dead-letter-exchange"] = dlx,
                ["x-dead-letter-routing-key"] = dlk,
            };

            await channel.QueueDeclareAsync(
                queue: qName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: queueArgs,
                cancellationToken: ct).ConfigureAwait(false);

            await channel.QueueBindAsync(
                queue: qName,
                exchange: exName,
                routingKey: rKey,
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _pubGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<RabbitMqPublishResult> PublishMandatoryAsync(
        string exchange,
        string routingKey,
        DeliveryMessage message,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(routingKey);
        ArgumentNullException.ThrowIfNull(message);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        string messageId = message.EventId.Value.ToString(CultureInfo.InvariantCulture);
        string publishNonce = Guid.NewGuid().ToString("N");
        BasicProperties props = new()
        {
            Persistent = true,
            DeliveryMode = DeliveryModes.Persistent,
            MessageId = messageId,
            CorrelationId = publishNonce,
            Type = message.EventType,
            ContentType = "application/json",
            Timestamp = new AmqpTimestamp(message.OccurredAtUtc.ToUnixTimeSeconds()),
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["x-maguire-event-id"] = messageId,
            },
        };

        using CancellationTokenSource timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(_publishTimeout);
        CancellationToken effectiveCt = timeoutCts.Token;

        await _pubGate.WaitAsync(effectiveCt).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            IChannel channel = await EnsurePublisherChannelLockedAsync(effectiveCt).ConfigureAwait(false);

            using (_returnLatchGate.EnterScope())
            {
                _activePublishNonce = publishNonce;
                _activeReturnReason = null;
            }

            try
            {
                await channel.BasicPublishAsync(
                    exchange: exchange ?? string.Empty,
                    routingKey: routingKey,
                    mandatory: true,
                    basicProperties: props,
                    body: message.PayloadUtf8Json,
                    cancellationToken: effectiveCt).ConfigureAwait(false);
            }
            catch (PublishReturnException pex)
            {
                ClearReturnLatch();
                return new RabbitMqPublishResult(
                    Confirmed: false,
                    WasReturnedUnroutable: true,
                    FailureReason: $"BasicReturn ({pex.ReplyCode}): {pex.ReplyText} [exchange='{exchange}', routingKey='{routingKey}']");
            }
            catch (OperationCanceledException) when (effectiveCt.IsCancellationRequested && !ct.IsCancellationRequested)
            {
                ClearReturnLatch();
                await ResetPublisherLockedAsync().ConfigureAwait(false);
                return new RabbitMqPublishResult(
                    Confirmed: false,
                    WasReturnedUnroutable: false,
                    FailureReason: $"RabbitMQ publish confirmation timed out after {_publishTimeout}.");
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
            {
                ClearReturnLatch();
                if (!channel.IsOpen)
                {
                    await ResetPublisherLockedAsync().ConfigureAwait(false);
                }

                return new RabbitMqPublishResult(Confirmed: false, WasReturnedUnroutable: false, ex.Message);
            }

            string? returnReason;
            using (_returnLatchGate.EnterScope())
            {
                returnReason = _activeReturnReason;
                _activePublishNonce = null;
                _activeReturnReason = null;
            }

            if (returnReason is not null)
            {
                return new RabbitMqPublishResult(Confirmed: false, WasReturnedUnroutable: true, returnReason);
            }

            return new RabbitMqPublishResult(Confirmed: true, WasReturnedUnroutable: false);
        }
        finally
        {
            ClearReturnLatch();
            _pubGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfZero(prefetchCount);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _subGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _prefetchCount = prefetchCount;
            IChannel channel = await EnsureConsumerChannelLockedAsync(ct).ConfigureAwait(false);
            await channel.BasicQosAsync(0, prefetchCount, global: false, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _subGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask StartConsumingAsync(
        string queueName,
        Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        ArgumentNullException.ThrowIfNull(onMessage);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await _subGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _activeQueueName = queueName.Trim();
            _activeHandler = onMessage;
            await StartConsumerOnChannelLockedAsync(_activeQueueName, onMessage, ct).ConfigureAwait(false);
        }
        finally
        {
            _subGate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default) =>
        AckAsync(deliveryTag, channelGeneration: 0, ct);

    /// <inheritdoc />
    public async ValueTask AckAsync(ulong deliveryTag, long channelGeneration, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _subGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            ValidateConsumerChannelGenerationLocked(channelGeneration);
            await _subChannel!.BasicAckAsync(deliveryTag, multiple: false, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _subGate.Release();
        }
    }

    /// <inheritdoc />
    public ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default) =>
        NackAsync(deliveryTag, channelGeneration: 0, requeue, ct);

    /// <inheritdoc />
    public async ValueTask NackAsync(ulong deliveryTag, long channelGeneration, bool requeue, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _subGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            ValidateConsumerChannelGenerationLocked(channelGeneration);
            await _subChannel!.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _subGate.Release();
        }
    }

    /// <summary>
    /// Re-establishes ONLY the dedicated publisher connection/channel without disturbing active consumers or
    /// bumping <see cref="CurrentChannelGeneration"/> (<c>U3-14</c>).
    /// </summary>
    public async ValueTask ReconnectPublisherOnlyAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _pubGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await ResetPublisherLockedAsync().ConfigureAwait(false);
            _ = await EnsurePublisherChannelLockedAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _pubGate.Release();
        }
    }

    /// <summary>
    /// Re-establishes ONLY the dedicated consumer connection/channel without disturbing the publisher connection (<c>U3-14</c>).
    /// </summary>
    public async ValueTask ReconnectConsumerOnlyAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _subGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            bool hadConsumer = _subChannel is not null || !string.IsNullOrEmpty(_activeQueueName);
            await ResetConsumerLockedAsync().ConfigureAwait(false);
            if (hadConsumer)
            {
                _ = await EnsureConsumerChannelLockedAsync(ct).ConfigureAwait(false);
                if (_prefetchCount > 0)
                {
                    await _subChannel!.BasicQosAsync(0, _prefetchCount, global: false, cancellationToken: ct).ConfigureAwait(false);
                }

                if (!string.IsNullOrEmpty(_activeQueueName) && _activeHandler is not null)
                {
                    await StartConsumerOnChannelLockedAsync(_activeQueueName, _activeHandler, ct).ConfigureAwait(false);
                }
            }
            else
            {
                Interlocked.Increment(ref _channelGeneration);
            }
        }
        finally
        {
            _subGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask ReconnectAsync(CancellationToken ct = default)
    {
        await ReconnectPublisherOnlyAsync(ct).ConfigureAwait(false);
        await ReconnectConsumerOnlyAsync(ct).ConfigureAwait(false);
    }

    internal static bool TryParseEventId(IReadOnlyBasicProperties? props, out EventId eventId)
    {
        eventId = default;
        if (props is null)
        {
            return false;
        }

        if (!string.IsNullOrWhiteSpace(props.MessageId) &&
            long.TryParse(props.MessageId.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long msgId) &&
            msgId > 0)
        {
            eventId = new EventId(msgId);
            return true;
        }

        if (props.Headers is not null && props.Headers.TryGetValue("x-maguire-event-id", out object? rawHeader) && rawHeader is not null)
        {
            switch (rawHeader)
            {
                case long l when l > 0:
                    eventId = new EventId(l);
                    return true;
                case int i when i > 0:
                    eventId = new EventId(i);
                    return true;
                case ulong ul when ul > 0 && ul <= long.MaxValue:
                    eventId = new EventId((long)ul);
                    return true;
                case string s when long.TryParse(s.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out long sVal) && sVal > 0:
                    eventId = new EventId(sVal);
                    return true;
                case byte[] bytes:
                    return TryParseEventIdUtf8Decimal(bytes, out eventId);
                case ReadOnlyMemory<byte> mem:
                    return TryParseEventIdUtf8Decimal(mem.Span, out eventId);
            }
        }

        return false;
    }

    private static bool TryParseEventIdUtf8Decimal(ReadOnlySpan<byte> bytes, out EventId eventId)
    {
        eventId = default;
        if (bytes.IsEmpty)
        {
            return false;
        }

        try
        {
            string text = StrictUtf8.GetString(bytes).Trim();
            if (long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long val) && val > 0)
            {
                eventId = new EventId(val);
                return true;
            }
        }
        catch (DecoderFallbackException)
        {
            // Non-UTF-8 bytes fail closed.
        }

        return false;
    }

    private async ValueTask<IChannel> EnsurePublisherChannelLockedAsync(CancellationToken ct)
    {
        if (_pubConnection is { IsOpen: true } && _pubChannel is { IsOpen: true })
        {
            return _pubChannel;
        }

        await ResetPublisherLockedAsync().ConfigureAwait(false);
        try
        {
            _pubConnection = await _factory.CreateConnectionAsync(ct).ConfigureAwait(false);
            _pubChannel = await _pubConnection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: true,
                    publisherConfirmationTrackingEnabled: true),
                ct).ConfigureAwait(false);
            _pubChannel.BasicReturnAsync += OnBasicReturnAsync;
            return _pubChannel;
        }
        catch
        {
            await ResetPublisherLockedAsync().ConfigureAwait(false);
            throw;
        }
    }

    private async ValueTask<IChannel> EnsureConsumerChannelLockedAsync(CancellationToken ct)
    {
        if (_subConnection is { IsOpen: true } && _subChannel is { IsOpen: true })
        {
            return _subChannel;
        }

        await ResetConsumerLockedAsync().ConfigureAwait(false);
        Interlocked.Increment(ref _channelGeneration);
        try
        {
            _subConnection = await _factory.CreateConnectionAsync(ct).ConfigureAwait(false);
            _subChannel = await _subConnection.CreateChannelAsync(cancellationToken: ct).ConfigureAwait(false);
            return _subChannel;
        }
        catch
        {
            await ResetConsumerLockedAsync().ConfigureAwait(false);
            throw;
        }
    }

    private async ValueTask StartConsumerOnChannelLockedAsync(
        string queueName,
        Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage,
        CancellationToken ct)
    {
        IChannel channel = await EnsureConsumerChannelLockedAsync(ct).ConfigureAwait(false);
        if (_prefetchCount > 0)
        {
            await channel.BasicQosAsync(0, _prefetchCount, global: false, cancellationToken: ct).ConfigureAwait(false);
        }

        long generation = Volatile.Read(ref _channelGeneration);
        AsyncEventingBasicConsumer consumer = new(channel);
        consumer.ReceivedAsync += async (_, ea) =>
        {
            if (Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _channelGeneration) != generation)
            {
                return;
            }

            // Copy frame body bytes immediately because RabbitMQ.Client reuses its frame buffer after callback returns.
            byte[] payloadCopy = ea.Body.ToArray();
            bool hasValidEventId = TryParseEventId(ea.BasicProperties, out EventId eventId);
            string eventType = ea.BasicProperties?.Type ?? "unknown";
            RabbitMqReceivedMessage msg = new(
                ea.DeliveryTag,
                eventId,
                eventType,
                payloadCopy,
                hasValidEventId,
                ChannelGeneration: generation);
            await onMessage(msg, ea.CancellationToken).ConfigureAwait(false);
        };

        _consumerTag = await channel
            .BasicConsumeAsync(queueName, autoAck: false, consumer: consumer, cancellationToken: ct)
            .ConfigureAwait(false);
    }

    private void ValidateConsumerChannelGenerationLocked(long channelGeneration)
    {
        long activeGen = Volatile.Read(ref _channelGeneration);
        if (channelGeneration > 0 && channelGeneration != activeGen)
        {
            throw new InvalidOperationException(
                $"Stale RabbitMQ delivery tag from channel generation {channelGeneration} rejected (active channel generation is {activeGen}).");
        }

        if (_subChannel is null || !_subChannel.IsOpen)
        {
            throw new InvalidOperationException("RabbitMQ consumer channel is closed; cannot acknowledge or reject delivery.");
        }
    }

    private void ClearReturnLatch()
    {
        using (_returnLatchGate.EnterScope())
        {
            _activePublishNonce = null;
            _activeReturnReason = null;
        }
    }

    private Task OnBasicReturnAsync(object? sender, BasicReturnEventArgs ea)
    {
        string? nonce = ea.BasicProperties?.CorrelationId;
        if (!string.IsNullOrWhiteSpace(nonce))
        {
            using (_returnLatchGate.EnterScope())
            {
                if (string.Equals(_activePublishNonce, nonce, StringComparison.Ordinal))
                {
                    _activeReturnReason = $"BasicReturn ({ea.ReplyCode}): {ea.ReplyText} [exchange='{ea.Exchange}', routingKey='{ea.RoutingKey}']";
                }
            }
        }

        return Task.CompletedTask;
    }

    private async ValueTask ResetPublisherLockedAsync()
    {
        ClearReturnLatch();

        if (_pubChannel is not null)
        {
            try
            {
                _pubChannel.BasicReturnAsync -= OnBasicReturnAsync;
                await _pubChannel.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup on broken publisher channel.
            }

            _pubChannel = null;
        }

        if (_pubConnection is not null)
        {
            try
            {
                await _pubConnection.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup on broken publisher connection.
            }

            _pubConnection = null;
        }
    }

    private async ValueTask ResetConsumerLockedAsync()
    {
        if (_subChannel is not null)
        {
            if (!string.IsNullOrEmpty(_consumerTag) && _subChannel.IsOpen)
            {
                try
                {
                    await _subChannel.BasicCancelAsync(_consumerTag).ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort cancel.
                }
            }

            _consumerTag = null;
            try
            {
                await _subChannel.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup on broken consumer channel.
            }

            _subChannel = null;
        }
        else
        {
            _consumerTag = null;
        }

        if (_subConnection is not null)
        {
            try
            {
                await _subConnection.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup on broken consumer connection.
            }

            _subConnection = null;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _pubGate.WaitAsync().ConfigureAwait(false);
        try
        {
            await ResetPublisherLockedAsync().ConfigureAwait(false);
        }
        finally
        {
            _pubGate.Release();
        }

        await _subGate.WaitAsync().ConfigureAwait(false);
        try
        {
            await ResetConsumerLockedAsync().ConfigureAwait(false);
        }
        finally
        {
            _subGate.Release();
        }
    }
}
