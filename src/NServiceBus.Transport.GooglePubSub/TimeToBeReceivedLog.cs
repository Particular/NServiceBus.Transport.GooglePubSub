namespace NServiceBus.Transport.GooglePubSub;

using System;
using Microsoft.Extensions.Logging;

/// <summary>
/// Logs a message discarded because its TimeToBeReceived had already expired when it was received.
/// </summary>
static partial class TimeToBeReceivedLog
{
    // PublishTime and Now let a reader tell a message that was genuinely late from one discarded by a
    // receiving clock that runs ahead of Pub/Sub's. See docs/decisions/2026-10-30-time-to-be-received.md.
    [LoggerMessage(LogLevel.Information, "Discarding message '{MessageId}' because its TimeToBeReceived of {TimeToBeReceived} had already expired when it was received. PublishTime: {PublishTime}, Now: {Now}.")]
    public static partial void MessageExpired(ILogger logger, string messageId, string timeToBeReceived, DateTimeOffset? publishTime, DateTimeOffset now);
}