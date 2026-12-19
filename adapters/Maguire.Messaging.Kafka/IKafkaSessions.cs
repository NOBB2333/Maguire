using System.Diagnostics;
using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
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
    private int _disposed;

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

    /// <summary>
    /// Idempotently creates a Kafka topic via <see cref="IAdminClient"/>.
    /// </summary>
    public static async ValueTask EnsureTopicExistsAsync(
        string bootstrapServers,
        string topic,
        int numPartitions = 1,
        short replicationFactor = 1,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bootstrapServers);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(numPartitions);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(replicationFactor);
        ct.ThrowIfCancellationRequested();

        using IAdminClient admin = new AdminClientBuilder(new AdminClientConfig
        {
            BootstrapServers = bootstrapServers.Trim(),
        }).Build();

        try
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = topic.Trim(),
                    NumPartitions = numPartitions,
                    ReplicationFactor = replicationFactor,
                },
            ]).ConfigureAwait(false);
        }
        catch (CreateTopicsException ex) when (ex.Results.All(static r => r.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            // Topic already exists.
        }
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
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionKey);

        // Always encode x-maguire-event-id as unambiguous UTF-8 decimal text (zero endianness or binary/ASCII collision).
        Headers headers = new()
        {
            { "x-maguire-event-id", Encoding.UTF8.GetBytes(eventId.Value.ToString(CultureInfo.InvariantCulture)) },
            { "x-maguire-event-type", Encoding.UTF8.GetBytes(eventType) },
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
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            _producer.Flush(TimeSpan.FromSeconds(5));
        }
        catch
        {
            // Ignore flush error on shutdown.
        }

        _producer.Dispose();
    }
}

/// <summary>
/// Production <see cref="IKafkaConsumerSession"/> backed by <c>Confluent.Kafka</c> <see cref="IConsumer{TKey,TValue}"/>
/// configured with <c>EnableAutoCommit = false</c>, bounded cancellable slice polling (never permanently blocking
/// thread-pool threads), partition-assignment synchronization before <see cref="SeekAsync"/> preserving prefetched
/// sibling-partition records, and unambiguous strict UTF-8 decimal <c>x-maguire-event-id</c> parsing.
/// </summary>
public sealed class ConfluentKafkaConsumerSession : IKafkaConsumerSession
{
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly IConsumer<string, byte[]> _consumer;
    private readonly SemaphoreSlim _consumerGate = new(1, 1);
    private readonly Queue<(TopicPartition Partition, KafkaConsumedRecord Record)> _prefetched = new();
    private int _disposed;

    /// <summary>
    /// Initializes a new <see cref="ConfluentKafkaConsumerSession"/> with manual offset commit enforcement.
    /// </summary>
    public ConfluentKafkaConsumerSession(ConsumerConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);
        config.EnableAutoCommit = false;
        config.EnableAutoOffsetStore = false;
        _consumer = new ConsumerBuilder<string, byte[]>(config).Build();
    }

    /// <inheritdoc />
    public bool IsAutoCommitEnabled => false;

    /// <inheritdoc />
    public void Subscribe(string topic)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        _consumerGate.Wait();
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _consumer.Subscribe(topic.Trim());
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask<KafkaConsumedRecord?> ConsumeAsync(TimeSpan timeout, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ct.ThrowIfCancellationRequested();

        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_prefetched.Count > 0)
            {
                return _prefetched.Dequeue().Record;
            }

            bool isInfinite = timeout == Timeout.InfiniteTimeSpan;
            Stopwatch sw = Stopwatch.StartNew();
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

                TimeSpan slice;
                if (timeout <= TimeSpan.Zero && !isInfinite)
                {
                    slice = TimeSpan.Zero;
                }
                else if (isInfinite)
                {
                    slice = TimeSpan.FromMilliseconds(50);
                }
                else
                {
                    TimeSpan remaining = timeout - sw.Elapsed;
                    if (remaining <= TimeSpan.Zero && sw.Elapsed > TimeSpan.Zero)
                    {
                        return null;
                    }

                    slice = remaining <= TimeSpan.Zero
                        ? TimeSpan.FromMilliseconds(1)
                        : (remaining < TimeSpan.FromMilliseconds(50) ? remaining : TimeSpan.FromMilliseconds(50));
                }

                ConsumeResult<string, byte[]>? res;
                try
                {
                    res = _consumer.Consume(slice);
                }
                catch (ConsumeException ex) when (IsTransientConsumeException(ex))
                {
                    if (!isInfinite && (timeout <= TimeSpan.Zero || sw.Elapsed >= timeout))
                    {
                        return null;
                    }

                    await Task.Delay(50, ct).ConfigureAwait(false);
                    continue;
                }

                if (res is not null && !res.IsPartitionEOF && res.Message is not null)
                {
                    return MapRecord(res);
                }

                if (!isInfinite && (timeout <= TimeSpan.Zero || sw.Elapsed >= timeout))
                {
                    return null;
                }

                await Task.Yield();
            }
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    internal static bool TryParseEventIdHeader(Headers? headers, out EventId eventId)
    {
        eventId = default;
        if (headers is null || !headers.TryGetLastBytes("x-maguire-event-id", out byte[]? idBytes) || idBytes is null || idBytes.Length == 0)
        {
            return false;
        }

        // Strict unambiguous UTF-8 decimal parsing (zero binary/ASCII collision or endianness ambiguity).
        try
        {
            string raw = StrictUtf8.GetString(idBytes).Trim();
            if (raw.Length == 0)
            {
                return false;
            }

            if (long.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out long textVal) && textVal > 0)
            {
                eventId = new EventId(textVal);
                return true;
            }
        }
        catch (DecoderFallbackException)
        {
            // Reject invalid UTF-8 / raw binary header values fail-closed.
        }

        return false;
    }

    /// <inheritdoc />
    public async ValueTask CommitOffsetAsync(KafkaConsumedRecord record, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();

        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _consumer.Commit(
            [
                new TopicPartitionOffset(record.Topic, new Partition(record.Partition), new Offset(record.Offset + 1)),
            ]);
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask SeekAsync(string topic, int partition, long offset, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentOutOfRangeException.ThrowIfNegative(partition);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        ct.ThrowIfCancellationRequested();

        string trimmedTopic = topic.Trim();
        TopicPartition targetTp = new(trimmedTopic, new Partition(partition));

        await _consumerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            List<TopicPartition> assignment = await EnsurePartitionsAssignedLockedAsync(ct).ConfigureAwait(false);

            bool assigned = false;
            for (int i = 0; i < assignment.Count; i++)
            {
                if (assignment[i].Equals(targetTp))
                {
                    assigned = true;
                    break;
                }
            }

            if (!assigned)
            {
                throw new InvalidOperationException(
                    $"Kafka partition '{trimmedTopic}[{partition}]' is not assigned to this consumer.");
            }

            PurgePrefetchedForPartitionLocked(targetTp);
            _consumer.Seek(new TopicPartitionOffset(targetTp, new Offset(offset)));
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    private async ValueTask<List<TopicPartition>> EnsurePartitionsAssignedLockedAsync(CancellationToken ct)
    {
        List<TopicPartition> assignment = _consumer.Assignment;
        Stopwatch sw = Stopwatch.StartNew();
        while (assignment.Count == 0 && sw.Elapsed < TimeSpan.FromSeconds(15))
        {
            ct.ThrowIfCancellationRequested();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            try
            {
                ConsumeResult<string, byte[]>? polled = _consumer.Consume(TimeSpan.FromMilliseconds(50));
                if (polled is not null && !polled.IsPartitionEOF && polled.Message is not null)
                {
                    // Preserve prefetched sibling-partition records so seeking one partition never drops records on others.
                    _prefetched.Enqueue((polled.TopicPartition, MapRecord(polled)));
                }
            }
            catch (ConsumeException ex) when (IsTransientConsumeException(ex))
            {
                await Task.Delay(50, ct).ConfigureAwait(false);
            }

            assignment = _consumer.Assignment;
            await Task.Yield();
        }

        if (assignment.Count == 0)
        {
            throw new InvalidOperationException("Kafka consumer has no assigned partitions to seek.");
        }

        return assignment;
    }

    private void PurgePrefetchedForPartitionLocked(TopicPartition targetPartition)
    {
        if (_prefetched.Count == 0)
        {
            return;
        }

        int remaining = _prefetched.Count;
        for (int i = 0; i < remaining; i++)
        {
            (TopicPartition part, KafkaConsumedRecord rec) = _prefetched.Dequeue();
            if (!part.Equals(targetPartition))
            {
                _prefetched.Enqueue((part, rec));
            }
        }
    }

    private static KafkaConsumedRecord MapRecord(ConsumeResult<string, byte[]> res)
    {
        bool hasValidEventId = TryParseEventIdHeader(res.Message.Headers, out EventId eventId);
        string eventType = "unknown";
        if (res.Message.Headers is not null &&
            res.Message.Headers.TryGetLastBytes("x-maguire-event-type", out byte[]? typeBytes) &&
            typeBytes is not null)
        {
            eventType = Encoding.UTF8.GetString(typeBytes);
        }

        return new KafkaConsumedRecord(
            res.Topic,
            res.Partition.Value,
            res.Offset.Value,
            res.Message.Key ?? string.Empty,
            eventId,
            eventType,
            res.Message.Value ?? Array.Empty<byte>(),
            hasValidEventId);
    }

    private static bool IsTransientConsumeException(ConsumeException ex)
    {
        if (ex.Error is null || ex.Error.IsFatal)
        {
            return false;
        }

        return ex.Error.Code is
            ErrorCode.UnknownTopicOrPart or
            ErrorCode.NotLeaderForPartition or
            ErrorCode.LeaderNotAvailable or
            ErrorCode.GroupCoordinatorNotAvailable or
            ErrorCode.BrokerNotAvailable or
            ErrorCode.Local_Transport;
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _consumerGate.Wait();
        try
        {
            _prefetched.Clear();
            try
            {
                _consumer.Close();
            }
            catch
            {
                // Best-effort close.
            }

            _consumer.Dispose();
        }
        finally
        {
            _consumerGate.Release();
        }
    }
}
