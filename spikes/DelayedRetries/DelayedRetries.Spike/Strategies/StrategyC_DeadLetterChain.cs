namespace DelayedRetries.Spike.Strategies;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Strategy C (EVALUATE AND REJECT): use a subscription's dead-letter policy as a delay tier.
///
/// Setup: set RetryPolicy(min=max=delay) and DeadLetterPolicy pointing to the input topic
/// (if supported) or a relay topic. Always nack. The message re-appears after backoff * attempts.
///
/// This strategy is here to document why it is rejected. Key concerns:
/// 1. MaxDeliveryAttempts is capped at 100 and backoff at 600s, so max delay per tier is 60,000s ≈ 16.7h.
///    To get the default NServiceBus 10s/20s/30s ladder we'd need three separate subscription tiers.
/// 2. Delivery attempt counting is best-effort only (approximate).
/// 3. Dead-lettering emits new attributes and a new message ID, breaking header continuity.
/// 4. The dead-letter topic cannot equal the source topic in practice (emulator probe confirms).
/// 5. IAM requirements (service agent needs Publisher on the DL topic) add operational overhead.
/// 6. There is no way to gate the delay precisely per message; it is per-subscription config.
///
/// This spike's tests also verify whether delivery_attempt is populated by the emulator with
/// a dead-letter policy set — that fact is reused by the recommendation on Strategy A2.
/// </summary>
public sealed class StrategyC_DeadLetterChain : IDelayedRetryStrategy
{
    readonly Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler;
    readonly string projectId;
    readonly string errorTopicId;

    public StrategyC_DeadLetterChain(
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

    /// <summary>
    /// For Strategy C the "delay" is built into the subscription's RetryPolicy — the pump just nacks.
    /// This method nacks the message (deadline = 0) and lets the subscription backoff handle the rest.
    /// </summary>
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
        // Note: 'delay' from the policy is ignored here — the actual delay is baked into the
        // subscription's RetryPolicy. This is the fundamental limitation of this approach.
        Console.WriteLine(
            $"[StrategyC] Nacking message {received.Message.MessageId}. " +
            $"Actual delay governed by subscription RetryPolicy, not the requested {delay}.");

        await client.ModifyAckDeadlineAsync(
            subscriptionName, [received.AckId], 0, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task MoveToError(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        Exception exception,
        CancellationToken cancellationToken)
    {
        // For Strategy C, exhausted messages are dead-lettered automatically by the DL policy.
        // This method is called by the pump when our own max retry count is reached, which may
        // happen before or after the DL policy triggers.
        // We ack and let the DL policy handle forwarding to the DL topic.
        Console.WriteLine(
            $"[StrategyC] Max retries reached. Acking to rely on dead-letter policy, " +
            $"or overriding to publish directly to '{errorTopicId}'.");

        // Publish explicitly so the error topic is controlled by us, not the DL policy destination.
        var errorMsg = new PubsubMessage { Data = received.Message.Data };
        foreach (var kv in received.Message.Attributes)
        {
            errorMsg.Attributes[kv.Key] = kv.Value;
        }
        errorMsg.Attributes["NServiceBus.FailedQ"] = subscriptionName.SubscriptionId;

        var publisher = await new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(projectId, errorTopicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await publisher.PublishAsync(errorMsg).ConfigureAwait(false);
        await publisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);
    }
}