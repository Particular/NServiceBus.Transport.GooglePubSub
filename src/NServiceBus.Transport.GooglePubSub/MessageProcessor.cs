namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using NServiceBus.Extensibility;
using NServiceBus.Transport;

/// <summary>
/// Runs the NServiceBus pipeline for one received message and decides how the pump completes it.
/// </summary>
sealed class MessageProcessor(string receiveAddress, OnMessage onMessage, OnError onError, Action<string, Exception, CancellationToken> criticalErrorAction, SubscriptionRetentionPolicy? retentionPolicy = null)
{
    // In-memory failure counting for now, same approach as the SQL Server/PostgreSQL and MSMQ transports.
    // TODO look at alternatives (delivery_attempt + dead-letter topic) as it's imprecise when scaled out across instances.
    readonly RetryStateTracker retryState = new();

    public async Task<ProcessingOutcome> Process(string subscriptionId, PubsubMessage message, CancellationToken cancellationToken = default)
    {
        var receivedHeaders = new Dictionary<string, string>(message.Attributes);
        retryState.ApplyRetryHeaders(subscriptionId, message.MessageId, receivedHeaders);

        var headers = new Dictionary<string, string>(receivedHeaders);
        var body = message.Data.Memory;
        var transportTransaction = new TransportTransaction();
        if (retentionPolicy is not null)
        {
            transportTransaction.Set(retentionPolicy.ForMessage(subscriptionId, message));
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

                if (result == ErrorHandleResult.Handled
                    && retentionPolicy is not null
                    && transportTransaction.TryGet(out PendingDelayedRetry? pending)
                    && !transportTransaction.Get<MessageRetention>().CanDelay(pending.Delay))
                {
                    await retentionPolicy.MoveToError(errorContext, cancellationToken).ConfigureAwait(false);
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
}