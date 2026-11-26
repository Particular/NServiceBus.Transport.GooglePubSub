namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using NServiceBus;
using NServiceBus.Faults;
using NServiceBus.Routing;
using NServiceBus.Transport;

/// <summary>
/// Moves a failed message to the error queue with fault headers that the transport builds, for
/// satellites, whose recoverability bypasses core's move to the error queue.
/// </summary>
sealed class SatelliteErrorQueue(string errorQueue, IMessageDispatcher dispatcher, TimeProvider timeProvider)
{
    public string Address => errorQueue;

    public async Task MoveToError(ErrorContext context, CancellationToken cancellationToken = default)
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