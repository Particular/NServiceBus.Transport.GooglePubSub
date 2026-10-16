namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;

/// <summary>
/// A delayed retry that recoverability requested for the message being processed. The receiver
/// applies it by setting the message's ack deadline instead of acknowledging the message.
/// </summary>
/// <param name="Delay">The requested retry delay.</param>
/// <param name="RetryHeaders">The complete header snapshot of the retry copy, used as the received headers on redelivery.</param>
sealed record PendingDelayedRetry(TimeSpan Delay, IReadOnlyDictionary<string, string> RetryHeaders);