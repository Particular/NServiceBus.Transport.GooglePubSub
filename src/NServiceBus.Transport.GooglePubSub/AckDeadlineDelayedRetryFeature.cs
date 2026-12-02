namespace NServiceBus.Transport.GooglePubSub;

using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NServiceBus.Features;

/// <summary>
/// Delays retries by setting the ack deadline of the received message, and rejects other delayed delivery.
/// </summary>
sealed class AckDeadlineDelayedRetryFeature : Feature
{
    // Core's setting keys for the default recoverability policy. CoreDelayedRetryContractTests fails if they change.
    internal const string NumberOfDelayedRetriesKey = "Recoverability.Delayed.DefaultPolicy.Retries";
    internal const string DelayedRetriesTimeIncreaseKey = "Recoverability.Delayed.DefaultPolicy.Timespan";
    internal const string NumberOfImmediateRetriesKey = "Recoverability.Immediate.Retries";

    protected override void Setup(FeatureConfigurationContext context)
    {
        context.Pipeline.Register("GooglePubSubThrowIfDelayedDeliveryRequested", new ThrowIfDelayedDeliveryRequestedBehavior(), "Throws when a message requests delayed delivery, which the transport does not support yet");

        if (context.Settings.GetOrDefault<bool>("Endpoint.SendOnly"))
        {
            return;
        }

        AckDeadlineDelayedRetry.ValidateConfiguration(
            context.Settings.Get<int>(NumberOfDelayedRetriesKey),
            context.Settings.Get<TimeSpan>(DelayedRetriesTimeIncreaseKey));

        context.Pipeline.Register("GooglePubSubAckDeadlineDelayedRetry", serviceProvider => new AckDeadlineDelayedRetryBehavior(serviceProvider.GetRequiredService<ILogger<AckDeadlineDelayedRetryBehavior>>()), "Delays retries by setting the ack deadline of the received message");
    }
}