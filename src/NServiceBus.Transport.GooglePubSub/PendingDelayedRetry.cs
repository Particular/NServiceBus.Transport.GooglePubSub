namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Collections.Generic;

/// <summary>
/// A delayed retry that recoverability requested for the message being processed. The receiver
/// applies it by setting the message's ack deadline instead of acknowledging the message.
/// </summary>
/// <param name="Delay">The requested retry delay.</param>
/// <param name="RetryHeaders">The complete header snapshot of the retry copy, used as the received headers on redelivery.</param>
sealed record PendingDelayedRetry(TimeSpan Delay, IReadOnlyDictionary<string, string> RetryHeaders)
{
    /// <summary>
    /// Rounds a delay up to whole seconds, the unit Pub/Sub's ack deadline uses. The single source
    /// of truth for this rounding, so the retention check and the ack deadline actually sent to
    /// Pub/Sub can never disagree.
    /// </summary>
    public static int ToAckDeadlineSeconds(TimeSpan delay) => (int)Math.Ceiling(delay.TotalSeconds);

    /// <summary>
    /// <see cref="Delay"/> rounded up to whole seconds, the unit Pub/Sub's ack deadline uses.
    /// </summary>
    public int AckDeadlineSeconds => ToAckDeadlineSeconds(Delay);
}