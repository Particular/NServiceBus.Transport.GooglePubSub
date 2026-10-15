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
            || dispatchProperties.DelayDeliveryWith is null)
        {
            throw new InvalidOperationException(
                "NServiceBus no longer creates the delayed retry copy that the Google Pub/Sub transport reads its retry information from. Update the transport to match this NServiceBus version.");
        }

        context.Extensions.Get<TransportTransaction>()
            .Set(CreatePendingRetry(dispatchProperties.DelayDeliveryWith.Delay, retryCopy.Message));

        return [];
    }

    internal static void ValidateDelay(TimeSpan delay, string messageId)
    {
        if (delay > MaxDelay)
        {
            throw new NotSupportedException(
                $"The Google Pub/Sub transport supports delayed retries of up to {MaxDelay.TotalSeconds} seconds, but the recoverability policy requested a delay of {delay} for message '{messageId}'. " +
                "Reduce the delayed retries time increase or the number of delayed retries, or change the custom recoverability policy.");
        }
    }

    internal static PendingDelayedRetry CreatePendingRetry(TimeSpan delay, OutgoingMessage retryCopy)
    {
        ValidateDelay(delay, retryCopy.MessageId);

        if (!retryCopy.Headers.TryGetValue(Headers.DelayedRetries, out var delayedRetries)
            || !retryCopy.Headers.TryGetValue(Headers.DelayedRetriesTimestamp, out var delayedRetriesTimestamp))
        {
            throw new InvalidOperationException("The NServiceBus delayed retry copy must contain NServiceBus.Retries and NServiceBus.Retries.Timestamp.");
        }

        var retryHeaders = new Dictionary<string, string>
        {
            [Headers.DelayedRetries] = delayedRetries,
            [Headers.DelayedRetriesTimestamp] = delayedRetriesTimestamp
        };

        if (retryCopy.Headers.TryGetValue(Headers.StartNewTrace, out var startNewTrace))
        {
            retryHeaders[Headers.StartNewTrace] = startNewTrace;
        }

        return new PendingDelayedRetry(delay, retryHeaders);
    }
}