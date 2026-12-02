namespace NServiceBus.Transport.GooglePubSub;

using System;
using Microsoft.Extensions.Logging;

/// <summary>
/// Logging for messages the receiver cannot read. See docs/decisions/2026-11-18-unreadable-messages.md.
/// </summary>
static partial class UnreadableMessageLog
{
    [LoggerMessage(LogLevel.Error, "Message with native ID '{NativeMessageId}' from subscription '{SubscriptionId}' could not be read and was moved to the error queue instead of being delivered.")]
    public static partial void MovedToErrorQueue(ILogger logger, Exception exception, string nativeMessageId, string subscriptionId);
}