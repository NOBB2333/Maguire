using System.Globalization;
using Maguire.Abstractions.Ports;

namespace Maguire.Messaging.Kafka;

/// <summary>
/// Kafka <see cref="IDeliveryTransport"/> enforcing idempotent producer semantics (<c>Acks.All</c>)
/// and deterministic partition keys by <c>PartitionKey</c> / <c>RunId</c> (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class KafkaEventStreamTransport : IDeliveryTransport
{
    private readonly IKafkaProducerSession _producer;

    /// <summary>
    /// Initializes a new <see cref="KafkaEventStreamTransport"/>.
    /// </summary>
    public KafkaEventStreamTransport(IKafkaProducerSession producer)
    {
        ArgumentNullException.ThrowIfNull(producer);
        if (!producer.IsIdempotentEnabled || producer.ConfiguredAcks != Confluent.Kafka.Acks.All)
        {
            throw new InvalidOperationException(
                "KafkaEventStreamTransport requires EnableIdempotence = true and Acks = All.");
        }

        _producer = producer;
    }

    /// <inheritdoc />
    public SubscriptionKind Kind => SubscriptionKind.Kafka;

    /// <inheritdoc />
    public async ValueTask<DeliveryResult> DeliverAsync(
        DeliverySubscription subscription,
        DeliveryMessage message,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(message);

        string topic = subscription.Destination.Trim();
        string partitionKey = !string.IsNullOrWhiteSpace(message.PartitionKey)
            ? message.PartitionKey.Trim()
            : $"{subscription.TenantId.Value}:run:{message.RunId.Value.ToString(CultureInfo.InvariantCulture)}";

        KafkaProduceReceipt receipt = await _producer.ProduceIdempotentAsync(
            topic,
            partitionKey,
            message.EventId,
            message.EventType,
            message.PayloadUtf8Json,
            ct).ConfigureAwait(false);

        return receipt.Persisted
            ? new DeliveryResult(Delivered: true, IsPermanentFailure: false)
            : new DeliveryResult(Delivered: false, IsPermanentFailure: false, receipt.ErrorReason ?? "Kafka persistence not confirmed.");
    }
}
