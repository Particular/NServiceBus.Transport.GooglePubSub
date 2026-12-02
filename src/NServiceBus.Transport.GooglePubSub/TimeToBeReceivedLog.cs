namespace NServiceBus.Transport.GooglePubSub;

using Microsoft.Extensions.Logging;

/// <summary>
/// Logs a message discarded because its TimeToBeReceived had already expired when it was received.
/// </summary>
static partial class TimeToBeReceivedLog
{
    [LoggerMessage(LogLevel.Information, "Discarding message '{MessageId}' because its TimeToBeReceived of {TimeToBeReceived} had already expired when it was received.")]
    public static partial void MessageExpired(ILogger logger, string messageId, string timeToBeReceived);
}