namespace NServiceBus.Transport.GooglePubSub;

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
        var routingContexts = base.GetRoutingContexts(context);

        if (routingContexts.Count != 1)
        {
            throw new InvalidOperationException(
                "NServiceBus no longer creates exactly one delayed retry copy that the Google Pub/Sub transport reads its retry information from. Update the transport to match this NServiceBus version.");
        }

        var retryCopy = routingContexts.First();

        if (!retryCopy.Extensions.TryGet(out DispatchProperties? dispatchProperties) || dispatchProperties.DelayDeliveryWith is null)
        {
            throw new InvalidOperationException(
                "NServiceBus no longer creates the delayed retry copy that the Google Pub/Sub transport reads its retry information from. Update the transport to match this NServiceBus version.");
        }

        context.Extensions.Get<TransportTransaction>()
            .Set(CreatePendingRetry(dispatchProperties.DelayDeliveryWith.Delay, retryCopy.Message));

        return [];
    }

    /// <summary>
    /// Throws when the default policy's longest delayed retry, the last one, exceeds <see cref="MaxDelay"/>.
    /// </summary>
    internal static void ValidateConfiguration(int numberOfRetries, TimeSpan timeIncrease)
    {
        if (numberOfRetries > 0 && timeIncrease > MaxDelay / numberOfRetries)
        {
            throw new InvalidOperationException(
                $"The Google Pub/Sub transport supports delayed retries of up to {MaxDelay.TotalSeconds} seconds, but the delayed retries configuration of {numberOfRetries} retries with a time increase of {timeIncrease} requests a last delay {DescribeLastDelay(timeIncrease, numberOfRetries)}. " +
                "Reduce the number of delayed retries or the time increase with 'endpointConfiguration.Recoverability().Delayed(...)'.");
        }
    }

    // timeIncrease.Ticks * numberOfRetries can exceed long.MaxValue for a large enough misconfiguration;
    // unchecked, that silently wraps to a nonsensical (possibly negative) TimeSpan in the message above,
    // which is actively misleading at the exact moment it is meant to clarify the misconfiguration.
    static string DescribeLastDelay(TimeSpan timeIncrease, int numberOfRetries)
    {
        try
        {
            return $"of {TimeSpan.FromTicks(checked(timeIncrease.Ticks * numberOfRetries))}";
        }
        catch (OverflowException)
        {
            return "longer than a TimeSpan can represent";
        }
    }

    internal static PendingDelayedRetry CreatePendingRetry(TimeSpan delay, OutgoingMessage retryCopy)
    {
        if (!retryCopy.Headers.ContainsKey(Headers.DelayedRetries)
            || !retryCopy.Headers.ContainsKey(Headers.DelayedRetriesTimestamp))
        {
            throw new InvalidOperationException("The NServiceBus delayed retry copy must contain NServiceBus.Retries and NServiceBus.Retries.Timestamp.");
        }

        return new PendingDelayedRetry(delay, new Dictionary<string, string>(retryCopy.Headers));
    }
}