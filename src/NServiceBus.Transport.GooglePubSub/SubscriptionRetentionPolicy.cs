namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;
using NServiceBus;
using NServiceBus.Faults;
using NServiceBus.Routing;
using NServiceBus.Transport;

/// <summary>
/// Validates subscription retention and protects delayed retries from publish-time expiration.
/// </summary>
sealed partial class SubscriptionRetentionPolicy(string errorQueue, IMessageDispatcher dispatcher, ILogger logger, TimeProvider timeProvider)
{
    internal static readonly TimeSpan MinimumRetention = TimeSpan.FromHours(24);
    readonly ConcurrentDictionary<string, TimeSpan> subscriptions = new(StringComparer.Ordinal);

    public bool IsConfigured(string subscriptionId) => subscriptions.ContainsKey(subscriptionId);

    public void Configure(string subscriptionId, Subscription subscription)
    {
        var retention = subscription.MessageRetentionDuration?.ToTimeSpan()
            ?? throw new InvalidOperationException($"Pub/Sub did not return message retention for subscription '{subscriptionId}'.");

        if (retention <= MinimumRetention)
        {
            throw new InvalidOperationException(
                $"Subscription '{subscriptionId}' has message retention {retention}. The Google Pub/Sub transport requires retention greater than 24 hours for delayed retries. Update the subscription's message retention before starting the endpoint.");
        }

        subscriptions[subscriptionId] = retention;
    }

    public MessageRetention ForMessage(string subscriptionId, PubsubMessage message) =>
        new(message.PublishTime?.ToDateTimeOffset() + subscriptions[subscriptionId], timeProvider);

    internal static string FailureReason => "Cannot schedule a delayed retry within the message's remaining Pub/Sub retention, including the 30-second safety margin. The message is being moved to the error queue.";

    // Satellite recoverability bypasses the pipeline, so this fallback forwards the message after the
    // dispatcher captures its retry. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
    // This is a deliberate second move-to-error path, separate from
    // AckDeadlineDelayedRetryBehavior's pipeline-sourced one (which uses core's
    // RecoverabilityAction.MoveToError and its normal fault-header stamping) - satellites never run
    // that behavior, so this hand-builds the equivalent fault headers instead. Keep both in sync.
    public async Task MoveToError(ErrorContext context, CancellationToken cancellationToken = default)
    {
        var headers = new Dictionary<string, string>(context.Headers)
        {
            [FaultsHeaderKeys.FailedQ] = context.ReceiveAddress,
            [FaultsHeaderKeys.ExceptionType] = context.Exception.GetType().FullName!,
            [FaultsHeaderKeys.Message] = FailureReason,
            [FaultsHeaderKeys.StackTrace] = context.Exception.ToString(),
            [FaultsHeaderKeys.TimeOfFailure] = DateTimeOffsetHelper.ToWireFormattedString(timeProvider.GetUtcNow())
        };
        headers.Remove(Headers.DelayedRetries);
        headers.Remove(Headers.ImmediateRetries);

        var operation = new TransportOperation(new OutgoingMessage(context.MessageId, headers, context.Body), new UnicastAddressTag(errorQueue));
        await dispatcher.Dispatch(new TransportOperations(operation), context.TransportTransaction, cancellationToken).ConfigureAwait(false);
        LogRetentionExhausted(logger, context.MessageId, errorQueue);
    }

    [LoggerMessage(LogLevel.Warning, "Moved message '{MessageId}' to '{ErrorQueue}' because its remaining Pub/Sub retention cannot accommodate the delayed retry and safety margin.")]
    static partial void LogRetentionExhausted(ILogger logger, string messageId, string errorQueue);
}