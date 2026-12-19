using System.Buffers.Binary;
using System.Text;
using Confluent.Kafka;
using Maguire.Abstractions.Identifiers;
using Maguire.Abstractions.Ports;
using Maguire.Messaging.Kafka;
using Maguire.Messaging.RabbitMq;
using RabbitMQ.Client;
using Xunit;

namespace Maguire.Tests.Unit.Execution;

public sealed class MqMissingEventIdDlqTests
{
    [Fact]
    public void Kafka_TryParseEventIdHeader_Rejects_Missing_NonNumeric_Zero_Negative_And_RawBinary_And_Accepts_Unambiguous_Utf8Decimal()
    {
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(null, out EventId missingHeadersId));
        Assert.False(missingHeadersId.IsValid);

        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(new Confluent.Kafka.Headers(), out _));

        Confluent.Kafka.Headers empty = new() { { "x-maguire-event-id", Array.Empty<byte>() } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(empty, out _));

        // 8 ASCII bytes that are NOT numeric must never be misinterpreted as positive 8-byte Int64!
        Confluent.Kafka.Headers eightNonNumeric = new() { { "x-maguire-event-id", "not-a-id"u8.ToArray() } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(eightNonNumeric, out _));

        Confluent.Kafka.Headers zeroText = new() { { "x-maguire-event-id", "0"u8.ToArray() } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(zeroText, out _));

        Confluent.Kafka.Headers negText = new() { { "x-maguire-event-id", "-42"u8.ToArray() } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(negText, out _));

        Confluent.Kafka.Headers zeroBinary = new() { { "x-maguire-event-id", BitConverter.GetBytes(0L) } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(zeroBinary, out _));

        Confluent.Kafka.Headers negBinary = new() { { "x-maguire-event-id", BitConverter.GetBytes(-99L) } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(negBinary, out _));

        // Raw 8-byte binary is strictly rejected (eliminates ASCII-vs-binary collision on IDs like 0x3132333435363738).
        byte[] binBytes = new byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(binBytes, 9876543210L);
        Confluent.Kafka.Headers rawBinary = new() { { "x-maguire-event-id", binBytes } };
        Assert.False(ConfluentKafkaConsumerSession.TryParseEventIdHeader(rawBinary, out _));

        Confluent.Kafka.Headers validText = new() { { "x-maguire-event-id", "12345678"u8.ToArray() } };
        Assert.True(ConfluentKafkaConsumerSession.TryParseEventIdHeader(validText, out EventId parsedText));
        Assert.Equal(new EventId(12345678), parsedText);

        // Collision-prone 64-bit ID (0x3132333435363738 = 3544952156018063160) round-trips unambiguously as UTF-8 decimal.
        const long collisionProneId = 0x3132333435363738L;
        Confluent.Kafka.Headers utf8CollisionProne = new() { { "x-maguire-event-id", Encoding.UTF8.GetBytes(collisionProneId.ToString(System.Globalization.CultureInfo.InvariantCulture)) } };
        Assert.True(ConfluentKafkaConsumerSession.TryParseEventIdHeader(utf8CollisionProne, out EventId parsedCollisionProne));
        Assert.Equal(new EventId(collisionProneId), parsedCollisionProne);
    }

    [Fact]
    public async Task KafkaEventReplayConsumer_Routes_Missing_EventId_To_Dlq_Without_Touching_Inbox_Or_Colliding_With_EventId_1()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Queue<KafkaConsumedRecord> records = new();
        records.Enqueue(new KafkaConsumedRecord("maguire.events", 0, 10, "k1", default, "order.created", "{}"u8.ToArray(), HasValidEventId: false));
        records.Enqueue(new KafkaConsumedRecord("maguire.events", 0, 11, "k2", new EventId(1), "order.created", "{\"ok\":true}"u8.ToArray(), HasValidEventId: true));

        SpyKafkaConsumerSession consumerSession = new(records);
        SpyKafkaDlqProducerSession dlqProducer = new();
        SpyInboxStore inbox = new();
        KafkaEventReplayConsumer replayConsumer = new(
            consumerSession,
            inbox,
            consumerId: "kafka-dlq-test",
            dlqProducer: dlqProducer,
            dlqTopic: "maguire.events.dlq");

        int handlerCalls = 0;

        // 1. Poison message without valid EventId -> straight to DLQ, 0 calls to IInboxStore, offset 10 committed
        bool firstConsumed = await replayConsumer.PollAndProcessOnceAsync(
            TimeSpan.FromMilliseconds(10),
            (_, _) =>
            {
                handlerCalls++;
                return ValueTask.CompletedTask;
            },
            ct);

        Assert.True(firstConsumed);
        Assert.Equal(0, inbox.CallCount);
        Assert.Equal(0, handlerCalls);
        Assert.Single(dlqProducer.PublishedDlq);
        var dlq = dlqProducer.PublishedDlq[0];
        Assert.Equal("maguire.events.dlq", dlq.Topic);
        Assert.Equal("k1", dlq.Key);
        Assert.NotNull(dlq.Headers);
        Assert.Equal("missing_or_invalid_event_id", dlq.Headers!["x-maguire-dlq-reason"]);
        Assert.Equal([10L], consumerSession.CommittedOffsets);

        // 2. Subsequent valid EventId(1) MUST still execute (proving 0 collision on EventId(1)!)
        bool secondConsumed = await replayConsumer.PollAndProcessOnceAsync(
            TimeSpan.FromMilliseconds(10),
            (_, _) =>
            {
                handlerCalls++;
                return ValueTask.CompletedTask;
            },
            ct);

        Assert.True(secondConsumed);
        Assert.Equal(1, inbox.CallCount);
        Assert.Equal(1, handlerCalls);
        Assert.Equal([10L, 11L], consumerSession.CommittedOffsets);
    }

    [Fact]
    public async Task KafkaEventReplayConsumer_FailsClosed_And_DoesNotCommit_When_Invalid_EventId_And_No_DlqProducer()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        Queue<KafkaConsumedRecord> records = new();
        records.Enqueue(new KafkaConsumedRecord("maguire.events", 0, 5, "k-poison", default, "order.created", "{}"u8.ToArray(), HasValidEventId: false));

        SpyKafkaConsumerSession consumerSession = new(records);
        SpyInboxStore inbox = new();
        KafkaEventReplayConsumer replayConsumer = new(consumerSession, inbox);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            replayConsumer.PollAndProcessOnceAsync(TimeSpan.FromMilliseconds(10), (_, _) => ValueTask.CompletedTask, ct).AsTask());

        Assert.Equal(0, inbox.CallCount);
        Assert.Empty(consumerSession.CommittedOffsets);
    }

    [Fact]
    public void RabbitMq_TryParseEventId_Rejects_Missing_NonNumeric_NonPositive_And_DoesNot_Fallback_To_DeliveryTag()
    {
        Assert.False(RabbitMqChannelSession.TryParseEventId(null, out EventId nullPropsId));
        Assert.False(nullPropsId.IsValid);

        BasicProperties emptyProps = new();
        Assert.False(RabbitMqChannelSession.TryParseEventId(emptyProps, out _));

        BasicProperties badMsgId = new() { MessageId = "not-a-number" };
        Assert.False(RabbitMqChannelSession.TryParseEventId(badMsgId, out _));

        BasicProperties zeroMsgId = new() { MessageId = "0" };
        Assert.False(RabbitMqChannelSession.TryParseEventId(zeroMsgId, out _));

        BasicProperties negMsgId = new() { MessageId = "-7" };
        Assert.False(RabbitMqChannelSession.TryParseEventId(negMsgId, out _));

        BasicProperties badHeader = new()
        {
            Headers = new Dictionary<string, object?> { ["x-maguire-event-id"] = Encoding.UTF8.GetBytes("bad_8byt") },
        };
        Assert.False(RabbitMqChannelSession.TryParseEventId(badHeader, out _));

        BasicProperties validMsgId = new() { MessageId = "777" };
        Assert.True(RabbitMqChannelSession.TryParseEventId(validMsgId, out EventId parsedMsgId));
        Assert.Equal(new EventId(777), parsedMsgId);

        BasicProperties validHeader = new()
        {
            Headers = new Dictionary<string, object?> { ["x-maguire-event-id"] = "888"u8.ToArray() },
        };
        Assert.True(RabbitMqChannelSession.TryParseEventId(validHeader, out EventId parsedHeaderId));
        Assert.Equal(new EventId(888), parsedHeaderId);
    }

    [Fact]
    public async Task RabbitMqInboxConsumer_Routes_Missing_EventId_Straight_To_Dlq_Without_Touching_Inbox_Or_Colliding()
    {
        CancellationToken ct = TestContext.Current.CancellationToken;
        SpyRabbitSession session = new();
        SpyInboxStore inbox = new();
        RabbitMqInboxConsumer consumer = new(session, inbox);

        int handlerCalls = 0;

        // 1. Poison message with missing/invalid EventId -> Nack(requeue: false), 0 Inbox calls, 0 handler calls
        RabbitMqReceivedMessage poison = new(11UL, default, "item.updated", "{}"u8.ToArray(), HasValidEventId: false);
        await consumer.HandleMessageAsync(poison, (_, _) =>
        {
            handlerCalls++;
            return ValueTask.CompletedTask;
        }, ct);

        Assert.Equal(0, inbox.CallCount);
        Assert.Equal(0, handlerCalls);
        Assert.Empty(session.AckedTags);
        Assert.Equal([(11UL, false)], session.NackedTags);

        // 2. Subsequent valid EventId(1) MUST still execute (0 collision on EventId(1))
        RabbitMqReceivedMessage valid = new(12UL, new EventId(1), "item.updated", "{}"u8.ToArray(), HasValidEventId: true);
        await consumer.HandleMessageAsync(valid, (_, _) =>
        {
            handlerCalls++;
            return ValueTask.CompletedTask;
        }, ct);

        Assert.Equal(1, inbox.CallCount);
        Assert.Equal(1, handlerCalls);
        Assert.Equal([12UL], session.AckedTags);
    }

    private sealed class SpyInboxStore : IInboxStore
    {
        private readonly HashSet<long> _seen = [];
        public int CallCount { get; private set; }

        public ValueTask<bool> HasProcessedAsync(string consumerId, EventId eventId, CancellationToken ct = default) =>
            ValueTask.FromResult(_seen.Contains(eventId.Value));

        public async ValueTask<bool> TryExecuteIdempotentAsync(
            string consumerId,
            EventId eventId,
            Func<CancellationToken, ValueTask> handler,
            CancellationToken ct = default)
        {
            CallCount++;
            if (!_seen.Add(eventId.Value))
            {
                return false;
            }

            await handler(ct).ConfigureAwait(false);
            return true;
        }
    }

    private sealed class SpyKafkaConsumerSession(Queue<KafkaConsumedRecord> records) : IKafkaConsumerSession
    {
        public bool IsAutoCommitEnabled => false;
        public List<long> CommittedOffsets { get; } = [];
        public void Subscribe(string topic) { }

        public ValueTask<KafkaConsumedRecord?> ConsumeAsync(TimeSpan timeout, CancellationToken ct = default) =>
            ValueTask.FromResult(records.Count > 0 ? records.Dequeue() : null);

        public ValueTask CommitOffsetAsync(KafkaConsumedRecord record, CancellationToken ct = default)
        {
            CommittedOffsets.Add(record.Offset);
            return ValueTask.CompletedTask;
        }

        public ValueTask SeekAsync(string topic, int partition, long offset, CancellationToken ct = default) =>
            ValueTask.CompletedTask;

        public void Dispose() { }
    }

    private sealed class SpyKafkaDlqProducerSession : IKafkaProducerSession
    {
        public List<(string Topic, string Key, string EventType, ReadOnlyMemory<byte> Payload, IReadOnlyDictionary<string, string>? Headers)> PublishedDlq { get; } = [];
        public bool IsIdempotentEnabled => true;
        public Acks ConfiguredAcks => Acks.All;

        public ValueTask<KafkaProduceReceipt> ProduceIdempotentAsync(
            string topic,
            string partitionKey,
            EventId eventId,
            string eventType,
            ReadOnlyMemory<byte> payloadUtf8Json,
            CancellationToken ct = default) =>
            ValueTask.FromResult(new KafkaProduceReceipt(true, 0, 0));

        public ValueTask<KafkaProduceReceipt> ProduceDeadLetterAsync(
            string dlqTopic,
            string partitionKey,
            string eventType,
            ReadOnlyMemory<byte> payloadUtf8Json,
            IReadOnlyDictionary<string, string>? diagnosticHeaders = null,
            CancellationToken ct = default)
        {
            PublishedDlq.Add((dlqTopic, partitionKey, eventType, payloadUtf8Json, diagnosticHeaders));
            return ValueTask.FromResult(new KafkaProduceReceipt(true, 0, PublishedDlq.Count - 1));
        }

        public void Dispose() { }
    }

    private sealed class SpyRabbitSession : IRabbitMqChannelSession
    {
        public List<ulong> AckedTags { get; } = [];
        public List<(ulong Tag, bool Requeue)> NackedTags { get; } = [];

        public ValueTask<RabbitMqPublishResult> PublishMandatoryAsync(string exchange, string routingKey, DeliveryMessage message, CancellationToken ct = default) =>
            ValueTask.FromResult(new RabbitMqPublishResult(true, false));

        public ValueTask SetPrefetchAsync(ushort prefetchCount, CancellationToken ct = default) => ValueTask.CompletedTask;

        public ValueTask StartConsumingAsync(string queueName, Func<RabbitMqReceivedMessage, CancellationToken, ValueTask> onMessage, CancellationToken ct = default) =>
            ValueTask.CompletedTask;

        public ValueTask AckAsync(ulong deliveryTag, CancellationToken ct = default)
        {
            AckedTags.Add(deliveryTag);
            return ValueTask.CompletedTask;
        }

        public ValueTask NackAsync(ulong deliveryTag, bool requeue, CancellationToken ct = default)
        {
            NackedTags.Add((deliveryTag, requeue));
            return ValueTask.CompletedTask;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
