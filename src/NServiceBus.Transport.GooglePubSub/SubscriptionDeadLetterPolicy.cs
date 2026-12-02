namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;
using NServiceBus.Transport;

/// <summary>
/// Reads the dead-letter policy of each subscription and recognizes a message's last delivery, after
/// which Pub/Sub forwards it to the dead-letter topic. For satellites, also moves a retry on the last
/// delivery to the error queue. See docs/decisions/2026-11-18-dead-letter-topic.md.
/// </summary>
sealed class SubscriptionDeadLetterPolicy(ManualErrorQueueMove errorQueue, ILogger logger, DefaultPolicyRetries? defaultPolicyRetries)
{
    // Pub/Sub's value for a MaxDeliveryAttempts of 0.
    internal const int DefaultMaxDeliveryAttempts = 5;

    readonly ConcurrentDictionary<string, int> maxDeliveryAttempts = new(StringComparer.Ordinal);
    readonly ConcurrentDictionary<string, bool> missingRolesLogged = new(StringComparer.Ordinal);

    public void Configure(string subscriptionId, Subscription subscription)
    {
        if (subscription.DeadLetterPolicy is not { DeadLetterTopic.Length: > 0 } policy)
        {
            return;
        }

        var max = policy.MaxDeliveryAttempts == 0 ? DefaultMaxDeliveryAttempts : policy.MaxDeliveryAttempts;

        if (maxDeliveryAttempts.TryAdd(subscriptionId, max)
            && defaultPolicyRetries is { } retries
            && max < retries.DeliveryAttempts)
        {
            DeadLetterLog.MaxDeliveryAttemptsBelowRetries(logger, subscriptionId, max, retries.ImmediateRetries, retries.DelayedRetries, retries.DeliveryAttempts);
        }
    }

    /// <summary>
    /// Returns the last delivery marker when <paramref name="deliveryAttempt"/> is at least the subscription's
    /// <c>MaxDeliveryAttempts</c>, or <c>null</c> when the subscription has no dead-letter policy or the host runs in raw mode.
    /// </summary>
    public LastDelivery? ForDelivery(string subscriptionId, int deliveryAttempt)
    {
        if (!maxDeliveryAttempts.TryGetValue(subscriptionId, out var max) || deliveryAttempt < max)
        {
            return null;
        }

        // Pub/Sub forwards after the attempt that equals the maximum. A higher count means it could not.
        if (deliveryAttempt > max && missingRolesLogged.TryAdd(subscriptionId, true))
        {
            DeadLetterLog.MissingRoles(logger, subscriptionId, deliveryAttempt, max);
        }

        // A raw-mode host has no recoverability policy, so Pub/Sub applies the dead-letter policy on its own.
        return defaultPolicyRetries is { } retries ? new LastDelivery(subscriptionId, max, retries.DeliveryAttempts) : null;
    }

    /// <summary>
    /// Moves the message to the error queue when recoverability requested an immediate or delayed retry on
    /// the last delivery. Returns whether it moved the message.
    /// </summary>
    // Satellite recoverability bypasses AckDeadlineDelayedRetryBehavior, which handles the pipeline path.
    public async Task<bool> MoveToErrorIfRetryRequested(ErrorContext context, ErrorHandleResult result, LastDelivery lastDelivery, CancellationToken cancellationToken = default)
    {
        string retry;
        if (result == ErrorHandleResult.RetryRequired)
        {
            retry = DeadLetterLog.ImmediateRetry;
        }
        else if (context.TransportTransaction.TryGet(out PendingDelayedRetry? pending))
        {
            retry = DeadLetterLog.DelayedRetry(pending.Delay);
        }
        else
        {
            return false;
        }

        DeadLetterLog.RetrySkipped(logger, context.MessageId, errorQueue.Address, retry, lastDelivery);
        await errorQueue.MoveToError(context, cancellationToken).ConfigureAwait(false);
        return true;
    }
}