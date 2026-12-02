namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;
using NServiceBus.Transport;

/// <summary>
/// Reads subscription retention and protects delayed retries from publish-time expiration. For
/// satellites, also moves delayed retries that the transport cannot schedule to the error queue.
/// </summary>
sealed class SubscriptionRetentionPolicy(ManualErrorQueueMove errorQueue, ILogger logger, TimeProvider timeProvider)
{
    readonly ConcurrentDictionary<string, TimeSpan> subscriptions = new(StringComparer.Ordinal);

    public bool IsConfigured(string subscriptionId) => subscriptions.ContainsKey(subscriptionId);

    public void Configure(string subscriptionId, Subscription subscription)
    {
        var retention = subscription.MessageRetentionDuration?.ToTimeSpan()
            ?? throw new InvalidOperationException($"Pub/Sub did not return message retention for subscription '{subscriptionId}'.");

        subscriptions[subscriptionId] = retention;
    }

    public MessageRetention ForMessage(string subscriptionId, PubsubMessage message) =>
        new(message.PublishTime?.ToDateTimeOffset() + subscriptions[subscriptionId], timeProvider);

    /// <summary>
    /// Moves the message to the error queue when the captured retry exceeds the maximum delay or the
    /// message's remaining retention. Returns whether it moved the message.
    /// </summary>
    // Satellite recoverability bypasses the pipeline, so this repeats AckDeadlineDelayedRetryBehavior's
    // checks after the dispatcher captures the retry. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
    public async Task<bool> MoveToErrorIfRetryCannotBeScheduled(ErrorContext context, PendingDelayedRetry pending, CancellationToken cancellationToken = default)
    {
        if (pending.Delay > AckDeadlineDelayedRetry.MaxDelay)
        {
            DelayedRetryLog.DelayOverMax(logger, context.MessageId, errorQueue.Address, pending.Delay, AckDeadlineDelayedRetry.MaxDelay.TotalSeconds);
        }
        else if (!context.TransportTransaction.Get<MessageRetention>().CanDelay(pending.Delay))
        {
            DelayedRetryLog.RetentionExhausted(logger, context.MessageId, errorQueue.Address, pending.Delay, MessageRetention.SafetyMargin.TotalSeconds);
        }
        else
        {
            return false;
        }

        await errorQueue.MoveToError(context, cancellationToken).ConfigureAwait(false);
        return true;
    }
}