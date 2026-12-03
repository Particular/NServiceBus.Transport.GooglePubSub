namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using NServiceBus;
using NServiceBus.Faults;
using NServiceBus.Routing;
using NServiceBus.Transport;

/// <summary>
/// Moves a failed message to the error queue with fault headers that the transport builds by hand,
/// for a path that does not go through core's move to the error queue: a satellite, whose
/// recoverability bypasses it, or a message the receiver could not read, which never reaches it.
/// </summary>
sealed class ManualErrorQueueMove(string errorQueue, IMessageDispatcher dispatcher, TimeProvider timeProvider)
{
    public string Address => errorQueue;

    public async Task MoveToError(ErrorContext context, CancellationToken cancellationToken = default)
    {
        var headers = new Dictionary<string, string>(context.Headers)
        {
            [FaultsHeaderKeys.FailedQ] = context.ReceiveAddress,
            [FaultsHeaderKeys.ExceptionType] = ExceptionTypeName(context.Exception),
            [FaultsHeaderKeys.Message] = context.Exception.Message,
            [FaultsHeaderKeys.StackTrace] = context.Exception.ToString(),
            [FaultsHeaderKeys.TimeOfFailure] = DateTimeOffsetHelper.ToWireFormattedString(timeProvider.GetUtcNow())
        };
        headers.Remove(Headers.DelayedRetries);
        headers.Remove(Headers.ImmediateRetries);

        var operation = new TransportOperation(new OutgoingMessage(context.MessageId, headers, context.Body), new UnicastAddressTag(errorQueue));
        await dispatcher.Dispatch(new TransportOperations(operation), context.TransportTransaction, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Moves a message the receiver could not read to the error queue. See
    /// docs/decisions/2026-11-18-unreadable-messages.md.
    /// </summary>
    public async Task MoveUnreadable(string receiveAddress, PubsubMessage message, Exception exception, CancellationToken cancellationToken = default)
    {
        var headers = new Dictionary<string, string>(message.Attributes);

        // Renamed, not removed, so the receiver does not try to read it again if this copy is also unreadable.
        if (headers.Remove(PubSubMessageMapper.OverflowHeadersLengthAttribute, out var overflowHeadersLength))
        {
            headers[PubSubMessageMapper.UnreadableOverflowHeadersLengthAttribute] = overflowHeadersLength;
        }

        // The dispatcher reserves this attribute for its own copy; an error queue copy must not expire.
        headers.Remove(PubSubMessageMapper.TimeToBeReceivedAttribute);

        // A sender that does not use this transport may not have set this header, but ServiceControl
        // cannot ingest a failed message without one, and the dispatcher writes only headers.
        headers[Headers.MessageId] = headers.GetValueOrDefault(Headers.MessageId, message.MessageId);

        headers[FaultsHeaderKeys.FailedQ] = receiveAddress;
        headers[FaultsHeaderKeys.ExceptionType] = ExceptionTypeName(exception);
        headers[FaultsHeaderKeys.Message] = exception.Message;
        headers[FaultsHeaderKeys.StackTrace] = exception.ToString();
        headers[FaultsHeaderKeys.TimeOfFailure] = DateTimeOffsetHelper.ToWireFormattedString(timeProvider.GetUtcNow());

        var operation = new TransportOperation(new OutgoingMessage(message.MessageId, headers, message.Data.Memory), new UnicastAddressTag(errorQueue));
        await dispatcher.Dispatch(new TransportOperations(operation), new TransportTransaction(), cancellationToken).ConfigureAwait(false);
    }

    // FullName is null only for generic type parameters and open generic types, never for an object's runtime type.
    static string ExceptionTypeName(Exception exception) => exception.GetType().FullName!;
}