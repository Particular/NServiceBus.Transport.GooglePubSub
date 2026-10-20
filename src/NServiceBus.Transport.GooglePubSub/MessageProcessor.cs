namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using NServiceBus.Extensibility;
using NServiceBus.Transport;

/// <summary>
/// Runs the NServiceBus pipeline for one received message and decides how the pump completes it.
/// </summary>
sealed class MessageProcessor(string receiveAddress, OnMessage onMessage, OnError onError, Action<string, Exception, CancellationToken> criticalErrorAction)
{
    // In-memory failure counting for now, same approach as the SQL Server/PostgreSQL and MSMQ transports.
    // TODO look at alternatives (delivery_attempt + dead-letter topic) as it's imprecise when scaled out across instances.
    readonly ConcurrentDictionary<(string SubscriptionId, string MessageId), int> processingFailures = new();

    public async Task<ProcessingOutcome> Process(string subscriptionId, PubsubMessage message, CancellationToken cancellationToken = default)
    {
        var receivedHeaders = new Dictionary<string, string>(message.Attributes);
        var headers = new Dictionary<string, string>(receivedHeaders);
        var body = message.Data.Memory;
        var transportTransaction = new TransportTransaction();
        var context = new ContextBag();

        var messageContext = new MessageContext(message.MessageId, headers, body, transportTransaction, receiveAddress, context);

        try
        {
            await onMessage(messageContext, cancellationToken).ConfigureAwait(false);
            processingFailures.TryRemove((subscriptionId, message.MessageId), out _);
            return ProcessingOutcome.Ack;
        }
        catch (Exception exception) when (exception is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            var failureCount = processingFailures.AddOrUpdate((subscriptionId, message.MessageId), 1, static (_, count) => count + 1);

            // Recoverability sees the headers as received, not as modified by the failed pipeline.
            var errorContext = new ErrorContext(exception, receivedHeaders, message.MessageId, body, transportTransaction, failureCount, receiveAddress, context);

            ErrorHandleResult result;
            try
            {
                result = await onError(errorContext, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                criticalErrorAction($"Failed to execute recoverability policy for message with native ID: `{message.MessageId}`", ex, cancellationToken);
                return ProcessingOutcome.Nack;
            }

            if (result == ErrorHandleResult.Handled)
            {
                processingFailures.TryRemove((subscriptionId, message.MessageId), out _);
                return ProcessingOutcome.Ack;
            }

            return ProcessingOutcome.Nack;
        }
    }
}
