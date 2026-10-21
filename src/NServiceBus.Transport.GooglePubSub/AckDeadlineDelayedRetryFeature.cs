namespace Transport.GooglePubSub;

using NServiceBus.Features;

/// <summary>
/// Delays retries by setting the ack deadline of the received message, and rejects other delayed delivery.
/// </summary>
sealed class AckDeadlineDelayedRetryFeature : Feature
{
    protected override void Setup(FeatureConfigurationContext context)
    {
        context.Pipeline.Register("GooglePubSubAckDeadlineDelayedRetry", new AckDeadlineDelayedRetryBehavior(), "Delays retries by setting the ack deadline of the received message");
        context.Pipeline.Register("GooglePubSubThrowIfDelayedDeliveryRequested", new ThrowIfDelayedDeliveryRequestedBehavior(), "Throws when a message requests delayed delivery, which the transport does not support yet");
    }
}