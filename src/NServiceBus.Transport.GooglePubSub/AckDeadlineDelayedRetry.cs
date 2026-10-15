namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using NServiceBus;
using NServiceBus.Pipeline;
using NServiceBus.Transport;

/// <summary>
/// A delayed retry that redelivers the received message by setting its ack deadline, instead of
/// sending a delayed copy. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
/// </summary>
sealed class AckDeadlineDelayedRetry(TimeSpan delay) : DelayedRetry(delay)
{
    /// <summary>
    /// The longest ack deadline Pub/Sub accepts.
    /// </summary>
    public static readonly TimeSpan MaxDelay = TimeSpan.FromSeconds(600);

    public override IReadOnlyCollection<IRoutingContext> GetRoutingContexts(IRecoverabilityActionContext context)
    {
        // The base implementation raises the retry notification, logs the retry, and sets the retry headers on the copy.
        var retryCopy = base.GetRoutingContexts(context).SingleOrDefault();

        if (retryCopy is null
            || !retryCopy.Extensions.TryGet(out DispatchProperties? dispatchProperties)
            || dispatchProperties.DelayDeliveryWith is null
            || !retryCopy.Message.Headers.TryGetValue(Headers.DelayedRetries, out var delayedRetries)
            || !retryCopy.Message.Headers.TryGetValue(Headers.DelayedRetriesTimestamp, out var delayedRetriesTimestamp))
        {
            throw new InvalidOperationException(
                "NServiceBus no longer creates the delayed retry copy that the Google Pub/Sub transport reads its retry information from. Update the transport to match this NServiceBus version.");
        }

        var retryHeaders = new Dictionary<string, string>
        {
            [Headers.DelayedRetries] = delayedRetries,
            [Headers.DelayedRetriesTimestamp] = delayedRetriesTimestamp
        };

        if (retryCopy.Message.Headers.TryGetValue(Headers.StartNewTrace, out var startNewTrace))
        {
            retryHeaders[Headers.StartNewTrace] = startNewTrace;
        }

        context.Extensions.Get<TransportTransaction>()
            .Set(new PendingDelayedRetry(dispatchProperties.DelayDeliveryWith.Delay, retryHeaders));

        return [];
    }
}