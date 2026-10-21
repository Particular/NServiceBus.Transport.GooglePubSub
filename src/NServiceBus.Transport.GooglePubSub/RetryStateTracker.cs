namespace Transport.GooglePubSub;

using System.Collections.Concurrent;
using System.Collections.Generic;

/// <summary>
/// Tracks processing failures and delayed retries per received message. Pub/Sub cannot modify a
/// message on redelivery, so the counts are kept in memory by this endpoint instance.
/// </summary>
sealed class RetryStateTracker
{
    readonly ConcurrentDictionary<(string SubscriptionId, string MessageId), RetryState> states = new();

    /// <summary>
    /// Replaces the received headers with the complete header snapshot of the delayed retry copy.
    /// </summary>
    public void ApplyRetryHeaders(string subscriptionId, string messageId, Dictionary<string, string> headers)
    {
        if (states.TryGetValue((subscriptionId, messageId), out var state) && state.DelayedRetry is { } delayedRetry)
        {
            headers.Clear();
            foreach (var header in delayedRetry.RetryHeaders)
            {
                headers[header.Key] = header.Value;
            }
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