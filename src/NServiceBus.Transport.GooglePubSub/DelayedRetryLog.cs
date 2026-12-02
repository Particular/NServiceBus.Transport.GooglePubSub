namespace NServiceBus.Transport.GooglePubSub;

using System;
using Microsoft.Extensions.Logging;

/// <summary>
/// Warnings for delayed retries that the transport moves to the error queue instead of scheduling.
/// Both the recoverability behavior and the satellite fallback use them.
/// </summary>
static partial class DelayedRetryLog
{
    [LoggerMessage(LogLevel.Warning, "Moving message '{MessageId}' to '{ErrorQueue}' because the recoverability policy requested a delayed retry of {Delay}, and the Google Pub/Sub transport supports delayed retries of up to {MaxDelaySeconds} seconds. Change the recoverability policy so that no delayed retry exceeds this limit.")]
    public static partial void DelayOverMax(ILogger logger, string messageId, string errorQueue, TimeSpan delay, double maxDelaySeconds);

    [LoggerMessage(LogLevel.Warning, "Moving message '{MessageId}' to '{ErrorQueue}' because its remaining Pub/Sub retention cannot accommodate the delayed retry of {Delay} and the {SafetyMarginSeconds}-second safety margin.")]
    public static partial void RetentionExhausted(ILogger logger, string messageId, string errorQueue, TimeSpan delay, double safetyMarginSeconds);
}