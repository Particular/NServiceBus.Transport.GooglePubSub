namespace Transport.GooglePubSub;

using System.Collections.Concurrent;

/// <summary>
/// Tracks processing failures per received message. Pub/Sub cannot modify a message on redelivery,
/// so the counts are kept in memory by this endpoint instance.
/// </summary>
sealed class RetryStateTracker
{
    readonly ConcurrentDictionary<(string SubscriptionId, string MessageId), int> immediateFailures = new();

    public int RecordFailure(string subscriptionId, string messageId) =>
        immediateFailures.AddOrUpdate((subscriptionId, messageId), 1, static (_, count) => count + 1);

    public void Clear(string subscriptionId, string messageId) =>
        immediateFailures.TryRemove((subscriptionId, messageId), out _);
}