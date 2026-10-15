namespace Transport.GooglePubSub;

using System.Collections.Concurrent;
using System.Collections.Generic;
using NServiceBus;

/// <summary>
/// Tracks processing failures and delayed retries per received message. Pub/Sub cannot modify a
/// message on redelivery, so the counts are kept in memory by this endpoint instance.
/// </summary>
sealed class RetryStateTracker
{
    readonly ConcurrentDictionary<(string SubscriptionId, string MessageId), RetryState> states = new();

    /// <summary>
    /// Adds the delayed retry headers that a copy of the message would have carried.
    /// </summary>
    public void ApplyRetryHeaders(string subscriptionId, string messageId, Dictionary<string, string> headers)
    {
        if (states.TryGetValue((subscriptionId, messageId), out var state) && state.DelayedRetry is { } delayedRetry)
        {
            headers[Headers.DelayedRetries] = delayedRetry.DelayedRetries;
            headers[Headers.DelayedRetriesTimestamp] = delayedRetry.DelayedRetriesTimestamp;
        }
    }

    public int RecordFailure(string subscriptionId, string messageId) =>
        states.AddOrUpdate(
            (subscriptionId, messageId),
            static _ => new RetryState(1, null),
            static (_, state) => state with { ImmediateFailures = state.ImmediateFailures + 1 }).ImmediateFailures;

    /// <summary>
    /// Records a scheduled delayed retry. Immediate failures restart from zero, as they would for a copy.
    /// </summary>
    public void ScheduleDelayedRetry(string subscriptionId, string messageId, PendingDelayedRetry delayedRetry) =>
        states[(subscriptionId, messageId)] = new RetryState(0, delayedRetry);

    public void Clear(string subscriptionId, string messageId) =>
        states.TryRemove((subscriptionId, messageId), out _);

    sealed record RetryState(int ImmediateFailures, PendingDelayedRetry? DelayedRetry);
}