using Maguire.Abstractions.Ports;

namespace Maguire.Messaging.RabbitMq;

/// <summary>
/// RabbitMQ <see cref="IDeliveryTransport"/> enforcing persistent mandatory publishing,
/// explicit publisher confirms, and <c>BasicReturn</c> unroutable rejection (<c>TECHNICAL-SPEC.md</c> §11.3, <c>R08</c>).
/// </summary>
public sealed class RabbitMqDeliveryTransport : IDeliveryTransport
{
    private readonly IRabbitMqChannelSession _session;
    private readonly string _defaultExchange;

    /// <summary>
    /// Initializes a new <see cref="RabbitMqDeliveryTransport"/>.
    /// </summary>
    public RabbitMqDeliveryTransport(IRabbitMqChannelSession session, string defaultExchange = "")
    {
        ArgumentNullException.ThrowIfNull(session);
        _session = session;
        _defaultExchange = defaultExchange ?? string.Empty;
    }

    /// <inheritdoc />
    public SubscriptionKind Kind => SubscriptionKind.RabbitMq;

    /// <inheritdoc />
    public async ValueTask<DeliveryResult> DeliverAsync(
        DeliverySubscription subscription,
        DeliveryMessage message,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        ArgumentNullException.ThrowIfNull(message);

        (string exchange, string routingKey) = ParseDestination(subscription.Destination, _defaultExchange);
        RabbitMqPublishResult result = await _session
            .PublishMandatoryAsync(exchange, routingKey, message, ct)
            .ConfigureAwait(false);

        if (result.WasReturnedUnroutable)
        {
            return new DeliveryResult(
                Delivered: false,
                IsPermanentFailure: false,
                ErrorMessage: result.FailureReason ?? "RabbitMQ message returned as unroutable.");
        }

        if (!result.Confirmed)
        {
            return new DeliveryResult(
                Delivered: false,
                IsPermanentFailure: false,
                ErrorMessage: result.FailureReason ?? "RabbitMQ publisher confirm was not received.");
        }

        return new DeliveryResult(Delivered: true, IsPermanentFailure: false);
    }

    internal static (string Exchange, string RoutingKey) ParseDestination(string destination, string defaultExchange)
    {
        int sep = destination.IndexOf(':', StringComparison.Ordinal);
        if (sep >= 0)
        {
            return (destination[..sep].Trim(), destination[(sep + 1)..].Trim());
        }

        return (defaultExchange, destination.Trim());
    }
}
