namespace Transport.GooglePubSub;

using System;
using Microsoft.Extensions.Logging;

/// <summary>
/// Warnings about a dead-letter policy on a subscription. See docs/decisions/2026-11-18-dead-letter-topic.md.
/// </summary>
static partial class DeadLetterLog
{
    public const string ImmediateRetry = "immediate retry";

    public static string DelayedRetry(TimeSpan delay) => $"delayed retry of {delay}";

    public static void RetrySkipped(ILogger logger, string messageId, string errorQueue, string retry, LastDelivery lastDelivery)
    {
        if (lastDelivery.RequiredDeliveryAttempts is { } required)
        {
            RetrySkipped(logger, messageId, errorQueue, retry, lastDelivery.SubscriptionId, lastDelivery.MaxDeliveryAttempts, required);
        }
        else
        {
            RetrySkipped(logger, messageId, errorQueue, retry, lastDelivery.SubscriptionId, lastDelivery.MaxDeliveryAttempts);
        }
    }

    [LoggerMessage(LogLevel.Warning, "Moving message '{MessageId}' to '{ErrorQueue}' instead of performing the requested {Retry}, because this is its last delivery from subscription '{SubscriptionId}'. The subscription's dead-letter policy has MaxDeliveryAttempts of {MaxDeliveryAttempts}, after which Pub/Sub forwards the message to the dead-letter topic without fault headers. Increase MaxDeliveryAttempts on the subscription to {RequiredDeliveryAttempts} so that failing messages get every retry the recoverability policy is configured with.")]
    static partial void RetrySkipped(ILogger logger, string messageId, string errorQueue, string retry, string subscriptionId, int maxDeliveryAttempts, int requiredDeliveryAttempts);

    [LoggerMessage(LogLevel.Warning, "Moving message '{MessageId}' to '{ErrorQueue}' instead of performing the requested {Retry}, because this is its last delivery from subscription '{SubscriptionId}'. The subscription's dead-letter policy has MaxDeliveryAttempts of {MaxDeliveryAttempts}, after which Pub/Sub forwards the message to the dead-letter topic without fault headers. Increase MaxDeliveryAttempts on the subscription to cover the retries the recoverability policy requests.")]
    static partial void RetrySkipped(ILogger logger, string messageId, string errorQueue, string retry, string subscriptionId, int maxDeliveryAttempts);

    [LoggerMessage(LogLevel.Warning, "Pub/Sub delivered a message from subscription '{SubscriptionId}' with delivery attempt {DeliveryAttempt}, more than the MaxDeliveryAttempts of {MaxDeliveryAttempts} in the subscription's dead-letter policy, so it did not forward the message to the dead-letter topic. Grant Pub/Sub's service account, service-<project number>@gcp-sa-pubsub.iam.gserviceaccount.com, the Pub/Sub Publisher role (roles/pubsub.publisher) on the dead-letter topic and the Pub/Sub Subscriber role (roles/pubsub.subscriber) on the subscription. Until then, the transport moves each failing message to the error queue once it has used MaxDeliveryAttempts delivery attempts. This warning is logged once per subscription.")]
    public static partial void MissingRoles(ILogger logger, string subscriptionId, int deliveryAttempt, int maxDeliveryAttempts);

    [LoggerMessage(LogLevel.Warning, "Subscription '{SubscriptionId}' has a dead-letter policy with MaxDeliveryAttempts of {MaxDeliveryAttempts}, but the default recoverability policy with {ImmediateRetries} immediate retries and {DelayedRetries} delayed retries needs {RequiredDeliveryAttempts} delivery attempts. Failing messages reach the error queue with fewer retries than configured. Increase MaxDeliveryAttempts on the subscription to that value; Pub/Sub accepts up to 100.")]
    public static partial void MaxDeliveryAttemptsBelowRetries(ILogger logger, string subscriptionId, int maxDeliveryAttempts, int immediateRetries, int delayedRetries, int requiredDeliveryAttempts);
}