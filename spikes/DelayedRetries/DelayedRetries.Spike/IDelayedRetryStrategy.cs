namespace DelayedRetries.Spike;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Abstraction that each strategy spike implements.
/// The pump calls these methods; the strategy decides how to delay or move to error.
/// </summary>
public interface IDelayedRetryStrategy
{
    /// <summary>Process the message. Throw to trigger retry logic.</summary>
    Task HandleMessage(
        PubsubMessage message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken);

    /// <summary>
    /// Arrange for the message to be redelivered after <paramref name="delay"/>.
    /// The strategy is responsible for acking or nacking the original.
    /// </summary>
    Task ScheduleDelayedRetry(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        TimeSpan delay,
        int newDelayedRetryCount,
        Exception exception,
        CancellationToken cancellationToken);

    /// <summary>
    /// Move the message to the error topic.
    /// The strategy is responsible for acking the original.
    /// </summary>
    Task MoveToError(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        Exception exception,
        CancellationToken cancellationToken);
}