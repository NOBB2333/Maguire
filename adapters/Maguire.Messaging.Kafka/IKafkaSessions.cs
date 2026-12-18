using System.Buffers.Binary;
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Maguire.Abstractions.Identifiers;

namespace Maguire.Messaging.Kafka;

/// <summary>
/// Kafka record envelope returned by <see cref="IKafkaConsumerSession"/>.
/// </summary>
public sealed record KafkaConsumedRecord(
    string Topic,
    int Partition,
    long Offset,
    string Key,
    EventId EventId,
    string EventType,
    ReadOnlyMemory<byte> PayloadUtf8Json,
    bool HasValidEventId = true);

/// <summary>
/// Producer outcome returned by <see cref="IKafkaProducerSession.ProduceIdempotentAsync"/>.
/// </summary>
public readonly record struct KafkaProduceReceipt(
    bool Persisted,
    int Partition,
    long Offset,
    string? ErrorReason = null);

/// <summary>
/// Idempotent Kafka producer session abstraction (<c>EnableIdempotence = true</c>, <c>Acks = All</c>).
/// </summary>
public interface IKafkaProducerSession : IDisposable
{
    /// <summary>
    /// Gets whether idempotent producer mode is enabled.
    /// </summary>
    bool IsIdempotentEnabled { get; }

    /// <summary>
    /// Gets the configured acknowledgement level.
    /// </summary>
    Acks ConfiguredAcks { get; }

    /// <summary>
    /// Produces a keyed message to <paramref name="topic"/> with deterministic partition key routing.
    /// </summary>
    ValueTask<KafkaProduceReceipt> ProduceIdempotentAsync(
        string topic,
        string partitionKey,
        EventId eventId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        CancellationToken ct = default);

    /// <summary>
    /// Produces an unprocessable or poison message to a Dead Letter Queue topic with diagnostic headers.
    /// </summary>
    ValueTask<KafkaProduceReceipt> ProduceDeadLetterAsync(
        string dlqTopic,
        string partitionKey,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        IReadOnlyDictionary<string, string>? diagnosticHeaders = null,
        CancellationToken ct = default) =>
        throw new NotSupportedException("DLQ production is not implemented by this Kafka producer session.");
}

/// <summary>
/// Manual-commit Kafka consumer session abstraction supporting explicit offset commit and replay seek.
/// </summary>
public interface IKafkaConsumerSession : IDisposable
{
    /// <summary>
    /// Gets whether auto-commit is strictly disabled (<c>false</c>).
    /// </summary>
    bool IsAutoCommitEnabled { get; }

    /// <summary>
    /// Subscribes to <paramref name="topic"/>.
    /// </summary>
    void Subscribe(string topic);

    /// <summary>
    /// Polls the next available record up to <paramref name="timeout"/>.
    /// </summary>
    ValueTask<KafkaConsumedRecord?> ConsumeAsync(TimeSpan timeout, CancellationToken ct = default);

    /// <summary>
    /// Explicitly commits the offset for <paramref name="record"/> strictly after <c>InboxProcessor</c> persistence.
    /// </summary>
    ValueTask CommitOffsetAsync(KafkaConsumedRecord record, CancellationToken ct = default);

    /// <summary>
    /// Seeks a topic partition to an explicit offset for deterministic replay (<c>TECHNICAL-SPEC.md</c> §11.3).
    /// </summary>
    ValueTask SeekAsync(string topic, int partition, long offset, CancellationToken ct = default);
}

/// <summary>
/// Production <see cref="IKafkaProducerSession"/> backed by <c>Confluent.Kafka</c> <see cref="IProducer{TKey,TValue}"/>
/// configured with <c>EnableIdempotence = true</c> and <c>Acks = Acks.All</c>.
/// </summary>
public sealed class ConfluentKafkaProducerSession : IKafkaProducerSession
{
    private readonly IProducer<string, byte[]> _producer;

    /// <summary>
    /// Initializes a new <see cref="ConfluentKafkaProducerSession"/> enforcing idempotent <c>Acks.All</c> settings.
    /// </summary>
    public ConfluentKafkaProducerSession(ProducerConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        config.EnableIdempotence = true;
        config.Acks = Acks.All;
        _producer = new ProducerBuilder<string, byte[]>(config).Build();
    }

    /// <inheritdoc />
    public bool IsIdempotentEnabled => true;

    /// <inheritdoc />
    public Acks ConfiguredAcks => Acks.All;

    /// <inheritdoc />
    public async ValueTask<KafkaProduceReceipt> ProduceIdempotentAsync(
        string topic,
        string partitionKey,
        EventId eventId,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionKey);

        Headers headers = new()
        {
            { "x-maguire-event-id", BitConverter.GetBytes(eventId.Value) },
            { "x-maguire-event-type", System.Text.Encoding.UTF8.GetBytes(eventType) },
        };

        try
        {
            DeliveryResult<string, byte[]> res = await _producer.ProduceAsync(
                topic,
                new Message<string, byte[]>
                {
                    Key = partitionKey,
                    Value = payloadUtf8Json.ToArray(),
                    Headers = headers,
                },
                ct).ConfigureAwait(false);

            bool persisted = res.Status == PersistenceStatus.Persisted;
            return new KafkaProduceReceipt(
                persisted,
                res.Partition.Value,
                res.Offset.Value,
                persisted ? null : $"Kafka persistence status was {res.Status}.");
        }
        catch (ProduceException<string, byte[]> ex)
        {
            return new KafkaProduceReceipt(false, -1, -1, ex.Error.Reason);
        }
    }

    /// <inheritdoc />
    public async ValueTask<KafkaProduceReceipt> ProduceDeadLetterAsync(
        string dlqTopic,
        string partitionKey,
        string eventType,
        ReadOnlyMemory<byte> payloadUtf8Json,
        IReadOnlyDictionary<string, string>? diagnosticHeaders = null,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(dlqTopic);
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionKey);

        Headers headers = new()
        {
            { "x-maguire-event-type", Encoding.UTF8.GetBytes(string.IsNullOrWhiteSpace(eventType) ? "unknown" : eventType) },
        };

        if (diagnosticHeaders is not null)
        {
            foreach ((string key, string value) in diagnosticHeaders)
            {
                if (!string.IsNullOrWhiteSpace(key))
                {
                    headers.Add(key, Encoding.UTF8.GetBytes(value ?? string.Empty));
                }
            }
        }

        try
        {
            DeliveryResult<string, byte[]> res = await _producer.ProduceAsync(
                dlqTopic,
                new Message<string, byte[]>
                {
                    Key = partitionKey,
                    Value = payloadUtf8Json.ToArray(),
                    Headers = headers,
                },
                ct).ConfigureAwait(false);

            bool persisted = res.Status == PersistenceStatus.Persisted;
            return new KafkaProduceReceipt(
                persisted,
                res.Partition.Value,
                res.Offset.Value,
                persisted ? null : $"Kafka DLQ persistence status was {res.Status}.");
        }
        catch (ProduceException<string, byte[]> ex)
        {
            return new KafkaProduceReceipt(false, -1, -1, ex.Error.Reason);
        }
    }

    /// <inheritdoc />
    public void Dispose() => _producer.Dispose();
}

/// <summary>
/// Production <see cref="IKafkaConsumerSession"/> backed by <c>Confluent.Kafka</c> <see cref="IConsumer{TKey,TValue}"/>
/// configured with <c>EnableAutoCommit = false</c>.
/// </summary>
public sealed class ConfluentKafkaConsumerSession : IKafkaConsumerSession
{
    private readonly IConsumer<string, byte[]> _consumer;
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="ConfluentKafkaConsumerSession"/> with manual offset commit enforcement.
    /// </summary>
    public ConfluentKafkaConsumerSession(ConsumerConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        config.EnableAutoCommit = false;
        _consumer = new ConsumerBuilder<string, byte[]>(config).Build();
    }

    /// <inheritdoc />
    public bool IsAutoCommitEnabled => false;

    /// <inheritdoc />
    public void Subscribe(string topic)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        _consumer.Subscribe(topic);
    }

    /// <inheritdoc />
    public ValueTask<KafkaConsumedRecord?> ConsumeAsync(TimeSpan timeout, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        ConsumeResult<string, byte[]>? res;
        if (timeout <= TimeSpan.Zero)
        {
            res = _consumer.Consume(TimeSpan.Zero);
        }
        else
        {
            using CancellationTokenSource linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
            if (timeout != Timeout.InfiniteTimeSpan)
            {
                linked.CancelAfter(timeout);
            }

            try
            {
                res = _consumer.Consume(linked.Token);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return ValueTask.FromResult<KafkaConsumedRecord?>(null);
            }
        }

        if (res is null || res.IsPartitionEOF)
        {
            return ValueTask.FromResult<KafkaConsumedRecord?>(null);
        }

        bool hasValidEventId = TryParseEventIdHeader(res.Message.Headers, out EventId eventId);
        string eventType = "unknown";
        if (res.Message.Headers is not null &&
            res.Message.Headers.TryGetLastBytes("x-maguire-event-type", out byte[]? typeBytes))
        {
            eventType = Encoding.UTF8.GetString(typeBytes);
        }

        return ValueTask.FromResult<KafkaConsumedRecord?>(new KafkaConsumedRecord(
            res.Topic,
            res.Partition.Value,
            res.Offset.Value,
            res.Message.Key ?? string.Empty,
            eventId,
            eventType,
            res.Message.Value ?? Array.Empty<byte>(),
            hasValidEventId));
    }

    internal static bool TryParseEventIdHeader(Headers? headers, out EventId eventId)
    {
        eventId = default;
        if (headers is null || !headers.TryGetLastBytes("x-maguire-event-id", out byte[]? idBytes) || idBytes is null || idBytes.Length == 0)
        {
            return false;
        }

        if (IsAsciiPrintableText(idBytes))
        {
            string raw = Encoding.UTF8.GetString(idBytes).Trim();
            if (long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out long textVal) && textVal > 0)
            {
                eventId = new EventId(textVal);
                return true;
            }

            return false;
        }

        if (idBytes.Length == 8)
        {
            long binaryVal = BinaryPrimitives.ReadInt64LittleEndian(idBytes);
            if (binaryVal > 0)
            {
                eventId = new EventId(binaryVal);
                return true;
            }
        }

        return false;
    }

    private static bool IsAsciiPrintableText(ReadOnlySpan<byte> bytes)
    {
        foreach (byte b in bytes)
        {
            if (b is not ((>= 0x20 and <= 0x7E) or 0x09 or 0x0A or 0x0D))
            {
                return false;
            }
        }

        return true;
    }

    /// <inheritdoc />
    public ValueTask CommitOffsetAsync(KafkaConsumedRecord record, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();
        _consumer.Commit(
        [
            new TopicPartitionOffset(record.Topic, new Partition(record.Partition), new Offset(record.Offset + 1)),
        ]);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask SeekAsync(string topic, int partition, long offset, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ct.ThrowIfCancellationRequested();
        _consumer.Seek(new TopicPartitionOffset(topic, new Partition(partition), new Offset(offset)));
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _consumer.Close();
        _consumer.Dispose();
    }
}
