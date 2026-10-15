namespace Transport.GooglePubSub;

using System;

/// <summary>
/// A delayed retry that recoverability requested for the message being processed. The receiver
/// applies it by setting the message's ack deadline instead of acknowledging the message.
/// </summary>
/// <param name="Delay">The requested retry delay.</param>
/// <param name="DelayedRetries">The <c>NServiceBus.Retries</c> header value of the retry.</param>
/// <param name="DelayedRetriesTimestamp">The <c>NServiceBus.Retries.Timestamp</c> header value of the retry.</param>
sealed record PendingDelayedRetry(TimeSpan Delay, string DelayedRetries, string DelayedRetriesTimestamp);