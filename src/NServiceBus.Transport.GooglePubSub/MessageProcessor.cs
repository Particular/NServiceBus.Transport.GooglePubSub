namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using BitFaster.Caching.Lru;
using Google.Cloud.PubSub.V1;
using Microsoft.Extensions.Logging;
using NServiceBus.Extensibility;
using NServiceBus.Transport;

/// <summary>
/// Runs the NServiceBus pipeline for one received message and decides how the pump completes it.
/// </summary>
sealed class MessageProcessor(string receiveAddress, OnMessage onMessage, OnError onError, Action<string, Exception, CancellationToken> criticalErrorAction, ILogger logger, ManualErrorQueueMove errorQueue, SubscriptionRetentionPolicy? retentionPolicy = null, TimeProvider? timeProvider = null, SubscriptionDeadLetterPolicy? deadLetterPolicy = null, ServerClockOffset? serverClockOffset = null)
{
    readonly TimeProvider clock = timeProvider ?? TimeProvider.System;


    // In-memory failure counting in an LRU cache, same approach as the SQS and RabbitMQ transports.
    // TODO look at alternatives (delivery_attempt + dead-letter topic) as it's imprecise when scaled out across instances.
    readonly RetryStateTracker retryState = new();

    // Messages whose processing completed but whose acknowledgment failed, so a redelivery is
    // acknowledged without running the pipeline again. Same approach as the SQS, RabbitMQ, and Azure Service Bus transports.
    readonly FastConcurrentLru<(string SubscriptionId, string MessageId), bool> messagesToBeAcknowledged = new(1_000);

    /// <summary>
    /// Records that acknowledging a message failed after it was processed or handled by recoverability.
    /// </summary>
    public void RecordFailedAcknowledgement(string subscriptionId, string messageId) =>
        messagesToBeAcknowledged.AddOrUpdate((subscriptionId, messageId), true);

    // deliveryAttempt is the received message's delivery_attempt, which is 0 when the subscription has no dead-letter policy.
    public async Task<ProcessingOutcome> Process(string subscriptionId, PubsubMessage message, int deliveryAttempt = 0, CancellationToken cancellationToken = default)
    {
        if (messagesToBeAcknowledged.TryGet((subscriptionId, message.MessageId), out _))
        {
            return ProcessingOutcome.Ack;
        }

        var lastDelivery = deadLetterPolicy?.ForDelivery(subscriptionId, deliveryAttempt);

        Dictionary<string, string> receivedHeaders;
        ReadOnlyMemory<byte> body;
        try
        {
            (receivedHeaders, body) = PubSubMessageMapper.FromPubsubMessage(message);
        }
        // See docs/decisions/2026-11-18-unreadable-messages.md.
        catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            return await MoveUnreadableMessage(subscriptionId, message, exception, cancellationToken).ConfigureAwait(false);
        }

        if (receivedHeaders.Remove(PubSubMessageMapper.TimeToBeReceivedAttribute, out var rawTimeToBeReceived))
        {
            var now = serverClockOffset?.GetCorrectedUtcNow() ?? clock.GetUtcNow();
            if (IsExpired(message, rawTimeToBeReceived, now))
            {
                // Logged with enough detail to tell a clock that is actually off from one that is not:
                // see docs/decisions/2026-10-30-time-to-be-received.md.
                TimeToBeReceivedLog.MessageExpired(logger, message.MessageId, rawTimeToBeReceived, message.PublishTime?.ToDateTimeOffset(), now);
                return ProcessingOutcome.Ack;
            }
        }

        retryState.ApplyRetryHeaders(subscriptionId, message.MessageId, receivedHeaders);

        var headers = new Dictionary<string, string>(receivedHeaders);
        var transportTransaction = new TransportTransaction();
        if (retentionPolicy is not null)
        {
            transportTransaction.Set(retentionPolicy.ForMessage(subscriptionId, message));
        }

        if (lastDelivery is not null)
        {
            transportTransaction.Set(lastDelivery);
        }

        var context = new ContextBag();

        var messageContext = new MessageContext(message.MessageId, headers, body, transportTransaction, receiveAddress, context);

        try
        {
            await onMessage(messageContext, cancellationToken).ConfigureAwait(false);
            retryState.Clear(subscriptionId, message.MessageId);
            return ProcessingOutcome.Ack;
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            var failureCount = retryState.RecordFailure(subscriptionId, message.MessageId);

            // Recoverability sees the headers as received, not as modified by the failed pipeline.
            var errorContext = new ErrorContext(exception, receivedHeaders, message.MessageId, body, transportTransaction, failureCount, receiveAddress, context);

            ErrorHandleResult result;
            try
            {
                transportTransaction.Set(new RecoveringMessage(receiveAddress, errorContext.MessageId, errorContext.DelayedDeliveriesPerformed + 1));
                result = await onError(errorContext, cancellationToken).ConfigureAwait(false);

                //satellite recoverability bypasses the pipeline, so it must handle the last delivery itself. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
                if (lastDelivery is not null
                    && await deadLetterPolicy!.MoveToErrorIfRetryRequested(errorContext, result, lastDelivery, cancellationToken).ConfigureAwait(false))
                {
                    transportTransaction.Remove<PendingDelayedRetry>();
                    result = ErrorHandleResult.Handled;
                }
                else if (result == ErrorHandleResult.Handled
                    && retentionPolicy is not null
                    && transportTransaction.TryGet(out PendingDelayedRetry? pending)
                    && await retentionPolicy.MoveToErrorIfRetryCannotBeScheduled(errorContext, pending, cancellationToken).ConfigureAwait(false))
                {
                    transportTransaction.Remove<PendingDelayedRetry>();
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                criticalErrorAction($"Failed to execute recoverability policy for message with native ID: `{message.MessageId}`", ex, cancellationToken);
                return ProcessingOutcome.Nack;
            }
            finally
            {
                transportTransaction.Remove<RecoveringMessage>();
            }

            if (result == ErrorHandleResult.RetryRequired)
            {
                return ProcessingOutcome.Nack;
            }

            if (transportTransaction.TryGet(out PendingDelayedRetry? delayedRetry))
            {
                retryState.ScheduleDelayedRetry(subscriptionId, message.MessageId, delayedRetry);
                return ProcessingOutcome.RedeliverAfter(delayedRetry.AckDeadlineSeconds);
            }

            retryState.Clear(subscriptionId, message.MessageId);
            return ProcessingOutcome.Ack;
        }
    }

    async Task<ProcessingOutcome> MoveUnreadableMessage(string subscriptionId, PubsubMessage message, Exception exception, CancellationToken cancellationToken)
    {
        try
        {
            await errorQueue.MoveUnreadable(receiveAddress, message, exception, cancellationToken).ConfigureAwait(false);
            UnreadableMessageLog.MovedToErrorQueue(logger, exception, message.MessageId, subscriptionId);
            return ProcessingOutcome.Ack;
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            criticalErrorAction($"Failed to move message with native ID: `{message.MessageId}` to the error queue", ex, cancellationToken);
            return ProcessingOutcome.RedeliverAfter(10);
        }
    }

    // Pub/Sub has no native per-message expiry, so this compares the attribute the dispatcher wrote
    // against the message's own broker-assigned publish time. See docs/decisions/2026-10-30-time-to-be-received.md.
    static bool IsExpired(PubsubMessage message, string rawTimeToBeReceived, DateTimeOffset now)
    {
        if (message.PublishTime is not { } publishTime)
        {
            return false;
        }

        if (!TimeSpan.TryParseExact(rawTimeToBeReceived, "c", CultureInfo.InvariantCulture, out var timeToBeReceived))
        {
            return false;
        }

        return now - publishTime.ToDateTimeOffset() > timeToBeReceived;
    }
}