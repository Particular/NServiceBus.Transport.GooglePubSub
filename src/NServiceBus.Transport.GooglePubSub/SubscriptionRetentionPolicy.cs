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
/// Validates subscription retention and protects delayed retries from publish-time expiration. For
/// satellites, also moves delayed retries that the transport cannot schedule to the error queue.
/// </summary>
sealed class SubscriptionRetentionPolicy(string errorQueue, IMessageDispatcher dispatcher, ILogger logger, TimeProvider timeProvider)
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
            DelayedRetryLog.DelayOverMax(logger, context.MessageId, errorQueue, pending.Delay, AckDeadlineDelayedRetry.MaxDelay.TotalSeconds);
        }
        else if (!context.TransportTransaction.Get<MessageRetention>().CanDelay(pending.Delay))
        {
            DelayedRetryLog.RetentionExhausted(logger, context.MessageId, errorQueue, pending.Delay, MessageRetention.SafetyMargin.TotalSeconds);
        }
        else
        {
            return false;
        }

        await MoveToError(context, cancellationToken).ConfigureAwait(false);
        return true;
    }

    // Builds the fault headers by hand because core's MoveToError action does not run for satellites.
    async Task MoveToError(ErrorContext context, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(context.Headers)
        {
            [FaultsHeaderKeys.FailedQ] = context.ReceiveAddress,
            [FaultsHeaderKeys.ExceptionType] = context.Exception.GetType().FullName!,
            [FaultsHeaderKeys.Message] = context.Exception.Message,
            [FaultsHeaderKeys.StackTrace] = context.Exception.ToString(),
            [FaultsHeaderKeys.TimeOfFailure] = DateTimeOffsetHelper.ToWireFormattedString(timeProvider.GetUtcNow())
        };
        headers.Remove(Headers.DelayedRetries);
        headers.Remove(Headers.ImmediateRetries);

        var operation = new TransportOperation(new OutgoingMessage(context.MessageId, headers, context.Body), new UnicastAddressTag(errorQueue));
        await dispatcher.Dispatch(new TransportOperations(operation), context.TransportTransaction, cancellationToken).ConfigureAwait(false);
    }
}