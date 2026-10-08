namespace DelayedRetries.Spike.Strategies;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Strategy A: delay a retry by calling ModifyAckDeadline(delay) and letting the
/// ack deadline expire. No copy of the message is published.
///
/// Constraints:
/// - Maximum delay: 600s (hard Pub/Sub limit).
/// - Retry count: taken from delivery_attempt (requires a dead-letter policy on the subscription).
/// - NServiceBus.Retries and NServiceBus.Retries.Timestamp are written by the pump, not core.
/// - This spike has no NServiceBus pipeline, so no MessageToBeRetried notification or delayed-retry metric.
///   In the transport, a DelayedRetry subclass that calls base.GetRoutingContexts would keep both (see README).
///
/// Comparison with the NonDurable/ASB "no-copy" pattern:
/// - Instead of a Feature+behavior that intercepts DelayedRetry in the pipeline and puts a delay
///   in TransportTransaction, this spike does it directly in the pump — the production implementation
///   would need the Feature+behavior hook so the delay comes from the recoverability policy, not the pump.
/// </summary>
public sealed class StrategyA_ModifyAckDeadline : IDelayedRetryStrategy
{
    static readonly TimeSpan MaxAckDeadline = TimeSpan.FromSeconds(600);

    readonly Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler;
    readonly string errorTopicId;
    readonly string projectId;

    public StrategyA_ModifyAckDeadline(
        string projectId,
        string errorTopicId,
        Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler)
    {
        this.projectId = projectId;
        this.errorTopicId = errorTopicId;
        this.handler = handler;
    }

    public Task HandleMessage(
        PubsubMessage message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken) =>
        handler(message, headers, cancellationToken);

    public async Task ScheduleDelayedRetry(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        TimeSpan delay,
        int newDelayedRetryCount,
        Exception exception,
        CancellationToken cancellationToken)
    {
        // Cap at the Pub/Sub maximum. Delays longer than 600s cannot be served by this strategy.
        var cappedSeconds = (int)Math.Min(delay.TotalSeconds, MaxAckDeadline.TotalSeconds);
        cappedSeconds = Math.Max(cappedSeconds, 1);

        // Log delay accuracy impact.
        if (delay > MaxAckDeadline)
        {
            Console.Error.WriteLine(
                $"[StrategyA] Requested delay {delay} exceeds 600s cap. " +
                $"Capping to {cappedSeconds}s. Use Strategy B/D/E for longer delays.");
        }

        // Extend the ack deadline to 'delay' — the message will be re-delivered after it expires.
        // We do NOT publish a copy and do NOT update headers (Pub/Sub has no property-on-nack API).
        await client.ModifyAckDeadlineAsync(
            subscriptionName, [received.AckId], cappedSeconds, cancellationToken)
            .ConfigureAwait(false);

        Console.WriteLine(
            $"[StrategyA] Delayed retry {newDelayedRetryCount} scheduled via ModifyAckDeadline({cappedSeconds}s) " +
            $"for message {received.Message.MessageId}");
    }

    public async Task MoveToError(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        Exception exception,
        CancellationToken cancellationToken)
    {
        // Publish to the error topic, then ack the original.
        var errorMsg = new PubsubMessage { Data = received.Message.Data };
        foreach (var kv in received.Message.Attributes)
        {
            errorMsg.Attributes[kv.Key] = kv.Value;
        }
        // Stamp failure info (no 1 KB limit concern for short strings).
        errorMsg.Attributes["NServiceBus.FailedQ"] = subscriptionName.SubscriptionId;
        errorMsg.Attributes["NServiceBus.ExceptionInfo.Message"] = Truncate(exception.Message, 900);
        errorMsg.Attributes["NServiceBus.ExceptionInfo.ExceptionType"] = exception.GetType().FullName ?? "Unknown";

        var publisher = await new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(projectId, errorTopicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await publisher.PublishAsync(errorMsg).ConfigureAwait(false);
        await publisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        // Ack the original so it's not redelivered.
        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);

        Console.WriteLine($"[StrategyA] Message {received.Message.MessageId} moved to error topic '{errorTopicId}'.");
    }

    static string Truncate(string s, int maxLength) =>
        s.Length <= maxLength ? s : s[..maxLength] + "…";
}