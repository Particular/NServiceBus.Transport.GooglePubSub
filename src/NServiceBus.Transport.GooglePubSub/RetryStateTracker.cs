namespace NServiceBus.Transport.GooglePubSub;

using System.Collections.Generic;
using System.Threading;
using BitFaster.Caching.Lru;

/// <summary>
/// Tracks processing failures and delayed retries per received message. Pub/Sub cannot modify a
/// message on redelivery, so the counts are kept in memory by this endpoint instance.
/// </summary>
/// <remarks>
/// The cache keeps the most recently used entries up to its capacity. Evicting an entry restarts the
/// message's immediate and delayed retry counts, so it can receive more retries than configured.
/// </remarks>
sealed class RetryStateTracker(int capacity = RetryStateTracker.DefaultCapacity)
{
    public const int DefaultCapacity = 1_000;

    // Pub/Sub can redeliver a message while a prior attempt for it is still in flight, so every read
    // of a state followed by a write based on it must be serialized - otherwise a concurrent
    // RecordFailure/ScheduleDelayedRetry/Clear for the same key can read a stale state and overwrite
    // the other's update. FastConcurrentLru's own operations are individually thread-safe, but it has
    // no compare-and-swap/update-factory overload to make a read-then-write sequence atomic on its own.
    readonly Lock stateLock = new();
    readonly FastConcurrentLru<(string SubscriptionId, string MessageId), RetryState> states = new(capacity);

    /// <summary>
    /// Replaces the received headers with the complete header snapshot of the delayed retry copy.
    /// </summary>
    public void ApplyRetryHeaders(string subscriptionId, string messageId, Dictionary<string, string> headers)
    {
        lock (stateLock)
        {
            if (states.TryGet((subscriptionId, messageId), out var state) && state.DelayedRetry is { } delayedRetry)
            {
                headers.Clear();
                foreach (var header in delayedRetry.RetryHeaders)
                {
                    headers[header.Key] = header.Value;
                }
            }
        }
    }

    public int RecordFailure(string subscriptionId, string messageId)
    {
        var key = (subscriptionId, messageId);

        lock (stateLock)
        {
            var state = states.TryGet(key, out var existing)
                ? existing with { ImmediateFailures = existing.ImmediateFailures + 1 }
                : new RetryState(1, null);

            states.AddOrUpdate(key, state);
            return state.ImmediateFailures;
        }
    }

    /// <summary>
    /// Records a scheduled delayed retry. Immediate failures restart from zero, as they would for a copy.
    /// </summary>
    public void ScheduleDelayedRetry(string subscriptionId, string messageId, PendingDelayedRetry delayedRetry)
    {
        lock (stateLock)
        {
            states.AddOrUpdate((subscriptionId, messageId), new RetryState(0, delayedRetry));
        }
    }

    public void Clear(string subscriptionId, string messageId)
    {
        lock (stateLock)
        {
            states.TryRemove((subscriptionId, messageId));
        }
    }

    sealed record RetryState(int ImmediateFailures, PendingDelayedRetry? DelayedRetry);
}