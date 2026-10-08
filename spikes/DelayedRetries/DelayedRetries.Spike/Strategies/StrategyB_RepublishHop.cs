namespace DelayedRetries.Spike.Strategies;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Strategy B: delay a retry by publishing a copy of the message back to its own input topic
/// with updated retry headers, then acking the original.
///
/// The copy is published to a "delay relay" topic whose subscription uses ModifyAckDeadline
/// to hold the message until its due time, then republishes it to the actual destination topic.
/// For delays up to 600s, the relay subscription holds the message directly. For longer delays,
/// the relay pump keeps extending the deadline in 590s hops until the message is due.
///
/// Subscription retention counts from publish time and ends a message silently, however its lease is
/// extended. So once a waiting message is older than republishAfter, the relay publishes a copy to the
/// relay topic and acks the original, which starts a new retention window. republishAfter plus one hop
/// must stay below the relay subscription's retention.
///
/// This mirrors the SQS transport's 15-minute-hop approach, adapted for Pub/Sub's 600s cap.
///
/// Trade-offs vs Strategy A:
/// + No delay cap: the relay republishes before subscription retention would drop the message.
/// + Headers (NServiceBus.Retries, NServiceBus.Retries.Timestamp) can be updated on the copy.
/// + Can raise MessageToBeRetried equivalent.
/// - Not atomic: a copy is published before the original is acked (at-least-once).
/// - Requires a second topic/subscription (the relay) per endpoint.
/// </summary>
public sealed class StrategyB_RepublishHop : IDelayedRetryStrategy
{
    /// <summary>
    /// Default for how often the relay pump checks whether a delayed message is due.
    /// Also the max ack deadline extension applied each hop (kept below 600s to leave headroom).
    /// </summary>
    public static readonly TimeSpan DefaultHopSize = TimeSpan.FromSeconds(590);

    /// <summary>
    /// Default age at which a waiting message is republished to the relay topic: below the default 7-day retention.
    /// </summary>
    public static readonly TimeSpan DefaultRepublishAfter = TimeSpan.FromDays(6);

    readonly TimeSpan hopSize;
    readonly TimeSpan republishAfter;
    int relayRepublishes;

    readonly Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler;
    readonly string projectId;
    readonly string inputTopicId;
    readonly string errorTopicId;
    readonly string relayTopicId;

    PublisherClient? relayPublisher;
    PublisherClient? inputPublisher;
    PublisherClient? errorPublisher;

    public StrategyB_RepublishHop(
        string projectId,
        string inputTopicId,
        string relayTopicId,
        string errorTopicId,
        Func<PubsubMessage, Dictionary<string, string>, CancellationToken, Task> handler,
        TimeSpan? hopSize = null,
        TimeSpan? republishAfter = null)
    {
        this.projectId = projectId;
        this.inputTopicId = inputTopicId;
        this.relayTopicId = relayTopicId;
        this.errorTopicId = errorTopicId;
        this.handler = handler;
        this.hopSize = hopSize ?? DefaultHopSize;
        this.republishAfter = republishAfter ?? DefaultRepublishAfter;

        if (this.hopSize <= TimeSpan.Zero || this.hopSize > TimeSpan.FromSeconds(600))
        {
            throw new ArgumentOutOfRangeException(nameof(hopSize), this.hopSize, "Must be between 0 and 600 seconds, the ack deadline limit.");
        }
    }

    /// <summary>
    /// How many times the relay has republished a waiting message to start a new retention window.
    /// </summary>
    public int RelayRepublishes => Volatile.Read(ref relayRepublishes);

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        relayPublisher = await BuildPublisher(relayTopicId, ct).ConfigureAwait(false);
        inputPublisher = await BuildPublisher(inputTopicId, ct).ConfigureAwait(false);
        errorPublisher = await BuildPublisher(errorTopicId, ct).ConfigureAwait(false);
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
        var dueAt = DateTimeOffset.UtcNow.Add(delay);

        // Build a copy with updated retry headers.
        var copy = new PubsubMessage { Data = received.Message.Data };
        foreach (var kv in received.Message.Attributes)
        {
            copy.Attributes[kv.Key] = kv.Value;
        }

        copy.Attributes[RetryHeaders.DelayedRetries] = newDelayedRetryCount.ToString();
        copy.Attributes[RelayHeaders.DueAt] = dueAt.ToString("O");
        copy.Attributes[RelayHeaders.Destination] = inputTopicId;

        // If this is the first delayed retry, stamp the timestamp for the 24h cutoff.
        if (!copy.Attributes.ContainsKey(RetryHeaders.DelayedRetriesTimestamp))
        {
            copy.Attributes[RetryHeaders.DelayedRetriesTimestamp] = DateTimeOffset.UtcNow.ToString("O");
        }

        // Publish copy to relay (not atomic with the ack below).
        await relayPublisher!.PublishAsync(copy).ConfigureAwait(false);

        // Ack the original.
        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);

        Console.WriteLine(
            $"[StrategyB] Delayed retry {newDelayedRetryCount} queued via relay for message " +
            $"{received.Message.MessageId}, due at {dueAt:O}");
    }

    public async Task MoveToError(
        SubscriberServiceApiClient client,
        SubscriptionName subscriptionName,
        ReceivedMessage received,
        Dictionary<string, string> headers,
        Exception exception,
        CancellationToken cancellationToken)
    {
        var errorMsg = new PubsubMessage { Data = received.Message.Data };
        foreach (var kv in received.Message.Attributes)
        {
            errorMsg.Attributes[kv.Key] = kv.Value;
        }

        errorMsg.Attributes["NServiceBus.FailedQ"] = subscriptionName.SubscriptionId;
        errorMsg.Attributes["NServiceBus.ExceptionInfo.Message"] =
            exception.Message.Length > 900 ? exception.Message[..900] + "…" : exception.Message;

        await errorPublisher!.PublishAsync(errorMsg).ConfigureAwait(false);
        await client.AcknowledgeAsync(subscriptionName, [received.AckId], cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Drives the relay subscription: for each message, checks if it's due and either
    /// forwards it to the destination topic or extends the ack deadline.
    /// This runs as a background task alongside the main MinimalPump.
    /// </summary>
    public async Task RunRelayAsync(
        SubscriberServiceApiClient client,
        SubscriptionName relaySubscription,
        CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            PullResponse response;
            try
            {
                response = await client.PullAsync(relaySubscription, maxMessages: 10, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) { break; }
            catch { await Task.Delay(1000, cancellationToken).ConfigureAwait(false); continue; }

            foreach (var received in response.ReceivedMessages)
            {
                await ProcessRelayMessageAsync(client, relaySubscription, received, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (response.ReceivedMessages.Count == 0)
            {
                await Task.Delay(250, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    async Task ProcessRelayMessageAsync(
        SubscriberServiceApiClient client,
        SubscriptionName relaySubscription,
        ReceivedMessage received,
        CancellationToken ct)
    {
        if (!received.Message.Attributes.TryGetValue(RelayHeaders.DueAt, out var dueAtStr) ||
            !DateTimeOffset.TryParse(dueAtStr, out var dueAt))
        {
            // Malformed relay message — ack and discard.
            await client.AcknowledgeAsync(relaySubscription, [received.AckId], ct).ConfigureAwait(false);
            return;
        }

        var remaining = dueAt - DateTimeOffset.UtcNow;

        if (remaining <= TimeSpan.Zero)
        {
            // Due — forward to the destination topic.
            var destination = received.Message.Attributes.TryGetValue(RelayHeaders.Destination, out var dest)
                ? dest : inputTopicId;

            var forward = new PubsubMessage { Data = received.Message.Data };
            foreach (var kv in received.Message.Attributes)
            {
                // Strip relay-specific headers from the forwarded message.
                if (kv.Key == RelayHeaders.DueAt || kv.Key == RelayHeaders.Destination) continue;
                forward.Attributes[kv.Key] = kv.Value;
            }

            // Publish to the destination topic, then ack the relay message.
            // Not atomic — a crash between these two produces a duplicate, same as SQS hops.
            var destPublisher = await BuildPublisher(destination, ct).ConfigureAwait(false);
            await destPublisher.PublishAsync(forward).ConfigureAwait(false);
            await destPublisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            await client.AcknowledgeAsync(relaySubscription, [received.AckId], ct).ConfigureAwait(false);

            Console.WriteLine($"[StrategyB Relay] Forwarded message to '{destination}'.");
        }
        else if (DateTimeOffset.UtcNow - received.Message.PublishTime.ToDateTimeOffset() >= republishAfter)
        {
            // Not due, but getting close to the relay subscription's retention, which would drop it silently.
            // Republish the same message, due time and destination included, to start a new retention window.
            // Not atomic — a crash between publish and ack leaves two copies on the relay, both forwarded when due.
            var renewed = new PubsubMessage { Data = received.Message.Data };
            foreach (var kv in received.Message.Attributes)
            {
                renewed.Attributes[kv.Key] = kv.Value;
            }

            await relayPublisher!.PublishAsync(renewed).ConfigureAwait(false);
            await client.AcknowledgeAsync(relaySubscription, [received.AckId], ct).ConfigureAwait(false);
            Interlocked.Increment(ref relayRepublishes);

            Console.WriteLine($"[StrategyB Relay] Republished message {received.Message.MessageId} to renew its retention, due at {dueAt:O}.");
        }
        else
        {
            // Not due yet — extend the ack deadline by up to one hop.
            var extendSeconds = (int)Math.Min(remaining.TotalSeconds + 5, hopSize.TotalSeconds);
            extendSeconds = Math.Max(extendSeconds, 1);

            await client.ModifyAckDeadlineAsync(relaySubscription, [received.AckId], extendSeconds, ct)
                .ConfigureAwait(false);
        }
    }

    Task<PublisherClient> BuildPublisher(string topicId, CancellationToken ct) =>
        new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(projectId, topicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct);

    public async ValueTask DisposeAsync()
    {
        if (relayPublisher is not null) await relayPublisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        if (inputPublisher is not null) await inputPublisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        if (errorPublisher is not null) await errorPublisher.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
    }

    static class RelayHeaders
    {
        public const string DueAt = "DelayedRetry.DueAt";
        public const string Destination = "DelayedRetry.Destination";
    }
}