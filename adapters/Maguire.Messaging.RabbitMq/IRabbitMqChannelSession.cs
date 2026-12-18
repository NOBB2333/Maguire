using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Maguire.Messaging.RabbitMq;

/// <summary>
/// Envelope received by <see cref="RabbitMqInboxConsumer"/> carrying delivery tag and outbox metadata.
/// </summary>
public sealed record RabbitMqReceivedMessage(
    ulong DeliveryTag,
    EventId EventId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    bool HasValidEventId = true);

/// <summary>
/// Result returned by <see cref="IRabbitMqChannelSession.PublishMandatoryAsync"/>.
/// </summary>
public readonly record struct RabbitMqPublishResult(
    bool Confirmed,
    bool WasReturnedUnroutable,
    string? FailureReason = null);

/// <summary>
/// Clean session abstraction wrapping <see cref="IChannel"/> (<c>RabbitMQ.Client</c> v7)
/// for mandatory routing, publisher confirms, bounded prefetch, and manual ack/nack (<c>R08</c>).
/// </summary>
public interface IRabbitMqChannelSession : IAsyncDisposable
{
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
    /// Explicitly negatively acknowledges a consumed message (<c>requeue = false</c> routes to DLQ).
    /// </summary>
    ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default);
}

/// <summary>
/// Production <see cref="IRabbitMqChannelSession"/> backed by <c>RabbitMQ.Client 7.x</c>
/// <see cref="IConnection"/> and <see cref="IChannel"/> with publisher confirmation tracking enabled.
/// </summary>
public sealed class RabbitMqChannelSession : IRabbitMqChannelSession
{
    private readonly IConnection _connection;
    private readonly IChannel _channel;
    private readonly bool _ownsConnection;
    private readonly SemaphoreSlim _channelGate = new(1, 1);
    private readonly Lock _returnGate = new();
    private readonly Dictionary<string, string> _returnedByCorrelationId = new(StringComparer.Ordinal);
    private int _disposed;

    private RabbitMqChannelSession(IConnection connection, IChannel channel, bool ownsConnection)
    {
        _connection = connection;
        _channel = channel;
        _ownsConnection = ownsConnection;
        _channel.BasicReturnAsync += OnBasicReturnAsync;
    }

    /// <summary>
    /// Connects to RabbitMQ using <paramref name="factory"/> and opens a publisher-confirm-tracked channel.
    /// </summary>
    public static async ValueTask<RabbitMqChannelSession> ConnectAsync(
        IConnectionFactory factory,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(factory);
        IConnection connection = await factory.CreateConnectionAsync(ct).ConfigureAwait(false);
        IChannel channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: true,
                publisherConfirmationTrackingEnabled: true),
            ct).ConfigureAwait(false);
        return new RabbitMqChannelSession(connection, channel, ownsConnection: true);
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
        string correlationId = Guid.NewGuid().ToString("N");
        BasicProperties props = new()
        {
            Persistent = true,
            DeliveryMode = DeliveryModes.Persistent,
            MessageId = messageId,
            CorrelationId = correlationId,
            Type = message.EventType,
            ContentType = "application/json",
            Timestamp = new AmqpTimestamp(message.OccurredAtUtc.ToUnixTimeSeconds()),
        };

        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await _channel.BasicPublishAsync(
                exchange: exchange ?? string.Empty,
                routingKey: routingKey,
                mandatory: true,
                basicProperties: props,
                body: message.PayloadUtf8Json,
                cancellationToken: ct).ConfigureAwait(false);

            string? returnReason = null;
            using (_returnGate.EnterScope())
            {
                if (_returnedByCorrelationId.Remove(correlationId, out string? byCorr))
                {
                    returnReason = byCorr;
                }
                else if (_returnedByCorrelationId.Remove(messageId, out string? byMsg))
                {
                    returnReason = byMsg;
                }
            }

            if (returnReason is not null)
            {
                return new RabbitMqPublishResult(Confirmed: false, WasReturnedUnroutable: true, returnReason);
            }

            return new RabbitMqPublishResult(Confirmed: true, WasReturnedUnroutable: false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            return new RabbitMqPublishResult(Confirmed: false, WasReturnedUnroutable: false, ex.Message);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default)
    {
        ArgumentOutOfRangeException.ThrowIfZero(prefetchCount);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await _channel.BasicQosAsync(0, prefetchCount, global: false, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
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

        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            AsyncEventingBasicConsumer consumer = new(_channel);
            consumer.ReceivedAsync += async (_, ea) =>
            {
                bool hasValidEventId = TryParseEventId(ea.BasicProperties, out EventId eventId);
                string eventType = ea.BasicProperties?.Type ?? "unknown";
                RabbitMqReceivedMessage msg = new(ea.DeliveryTag, eventId, eventType, ea.Body, hasValidEventId);
                await onMessage(msg, ea.CancellationToken).ConfigureAwait(false);
            };

            await _channel.BasicConsumeAsync(queueName, autoAck: false, consumer: consumer, cancellationToken: ct)
                .ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
        }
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
                    return TryParseEventIdBytes(bytes, out eventId);
                case ReadOnlyMemory<byte> mem:
                    return TryParseEventIdBytes(mem.Span, out eventId);
            }
        }

        return false;
    }

    private static bool TryParseEventIdBytes(ReadOnlySpan<byte> bytes, out EventId eventId)
    {
        eventId = default;
        if (bytes.IsEmpty)
        {
            return false;
        }

        bool isAsciiPrintable = true;
        foreach (byte b in bytes)
        {
            if (b is not ((>= 0x20 and <= 0x7E) or 0x09 or 0x0A or 0x0D))
            {
                isAsciiPrintable = false;
                break;
            }
        }

        if (isAsciiPrintable)
        {
            string text = Encoding.UTF8.GetString(bytes).Trim();
            if (long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out long textVal) && textVal > 0)
            {
                eventId = new EventId(textVal);
                return true;
            }

            return false;
        }

        if (bytes.Length == 8)
        {
            long binVal = BinaryPrimitives.ReadInt64LittleEndian(bytes);
            if (binVal > 0)
            {
                eventId = new EventId(binVal);
                return true;
            }
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await _channel.BasicAckAsync(deliveryTag, multiple: false, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _channelGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            await _channel.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, cancellationToken: ct).ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    private Task OnBasicReturnAsync(object? sender, BasicReturnEventArgs ea)
    {
        string? key = !string.IsNullOrWhiteSpace(ea.BasicProperties?.CorrelationId)
            ? ea.BasicProperties.CorrelationId
            : ea.BasicProperties?.MessageId;
        if (!string.IsNullOrWhiteSpace(key))
        {
            using (_returnGate.EnterScope())
            {
                _returnedByCorrelationId[key] = $"BasicReturn ({ea.ReplyCode}): {ea.ReplyText} [exchange='{ea.Exchange}', routingKey='{ea.RoutingKey}']";
            }
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _channelGate.WaitAsync().ConfigureAwait(false);
        try
        {
            _channel.BasicReturnAsync -= OnBasicReturnAsync;
            await _channel.DisposeAsync().ConfigureAwait(false);
            if (_ownsConnection)
            {
                await _connection.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _channelGate.Release();
            _channelGate.Dispose();
        }
    }
}
