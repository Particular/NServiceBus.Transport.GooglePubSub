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
sealed class MessageProcessor(string receiveAddress, OnMessage onMessage, OnError onError, Action<string, Exception, CancellationToken> criticalErrorAction, RetryStateTracker retryState)
{
    public async Task<ProcessingOutcome> Process(string subscriptionId, PubsubMessage message, CancellationToken cancellationToken = default)
    {
        var headers = ReceivedHeaders(subscriptionId, message);
        var body = message.Data.Memory;
        var transportTransaction = new TransportTransaction();
        var context = new ContextBag();

        var messageContext = new MessageContext(message.MessageId, headers, body, transportTransaction, receiveAddress, context);

        try
        {
            await onMessage(messageContext, cancellationToken).ConfigureAwait(false);
            retryState.Clear(subscriptionId, message.MessageId);
            return ProcessingOutcome.Ack;
        }
        catch (Exception exception) when (exception is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            var failureCount = retryState.RecordFailure(subscriptionId, message.MessageId);

            // Recoverability sees the headers as received, not as modified by the failed pipeline.
            var errorContext = new ErrorContext(exception, ReceivedHeaders(subscriptionId, message), message.MessageId, body, transportTransaction, failureCount, receiveAddress, context);

            ErrorHandleResult result;
            try
            {
                result = await onError(errorContext, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
            {
                criticalErrorAction($"Failed to execute recoverability policy for message with native ID: `{message.MessageId}`", ex, cancellationToken);
                return ProcessingOutcome.Nack;
            }

            if (result == ErrorHandleResult.RetryRequired)
            {
                return ProcessingOutcome.Nack;
            }

            if (transportTransaction.TryGet(out PendingDelayedRetry? delayedRetry))
            {
                retryState.ScheduleDelayedRetry(subscriptionId, message.MessageId, delayedRetry);
                return ProcessingOutcome.RedeliverAfter((int)Math.Ceiling(delayedRetry.Delay.TotalSeconds));
            }

            retryState.Clear(subscriptionId, message.MessageId);
            return ProcessingOutcome.Ack;
        }
    }

    Dictionary<string, string> ReceivedHeaders(string subscriptionId, PubsubMessage message)
    {
        var headers = new Dictionary<string, string>(message.Attributes);
        retryState.ApplyRetryHeaders(subscriptionId, message.MessageId, headers);
        return headers;
    }
}