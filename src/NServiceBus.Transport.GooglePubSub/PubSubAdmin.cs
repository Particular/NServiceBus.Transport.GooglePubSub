namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

/// <summary>
/// Reads, creates, and deletes topics and subscriptions for the installer, the dispatcher, the receiver,
/// and subscribing and unsubscribing. Creating ignores "already exists" and deleting ignores "not found",
/// so every endpoint instance can make these calls safely.
/// </summary>
static class PubSubAdmin
{
    /// <summary>
    /// Reads the topic and creates it only when Pub/Sub reports that it does not exist, so an identity
    /// without <c>pubsub.topics.create</c> can use a topic that deployment created. Returns whether this call created it.
    /// </summary>
    public static async Task<bool> EnsureTopicExists(PublisherServiceApiClient admin, string projectId, string topicId, CancellationToken cancellationToken = default)
    {
        PubSubResourceName.Validate(topicId);

        try
        {
            var topicName = TopicName.FromProjectTopic(projectId, topicId);
            await RetryUnanswered(callSettings => admin.GetTopicAsync(topicName, callSettings), cancellationToken).ConfigureAwait(false);
            return false;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
        }

        return await CreateTopicIfMissing(admin, projectId, topicId, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Returns whether this call created the topic.</summary>
    public static async Task<bool> CreateTopicIfMissing(PublisherServiceApiClient admin, string projectId, string topicId, CancellationToken cancellationToken = default)
    {
        PubSubResourceName.Validate(topicId);

        var topicName = TopicName.FromProjectTopic(projectId, topicId);

        try
        {
            await RetryUnanswered(callSettings => admin.CreateTopicAsync(topicName, callSettings), cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            return false;
        }
    }

    /// <summary>
    /// Creates a subscription on <paramref name="topicId"/>. For queues, <paramref name="topicId"/>
    /// and <paramref name="subscriptionId"/> are the same address; for event subscriptions they
    /// differ - the topic is per event type, the subscription is per (endpoint, event type).
    /// </summary>
    public static async Task CreateSubscriptionIfMissing(SubscriberServiceApiClient admin, string projectId, string topicId, string subscriptionId, CancellationToken cancellationToken = default)
    {
        PubSubResourceName.Validate(topicId);
        PubSubResourceName.Validate(subscriptionId);

        var topicName = TopicName.FromProjectTopic(projectId, topicId);
        var subscriptionName = SubscriptionName.FromProjectSubscription(projectId, subscriptionId);

        var subscription = new Subscription
        {
            SubscriptionName = subscriptionName,
            TopicAsTopicName = topicName,

            // SubscriptionPump extends this while a handler is running, up to
            // GooglePubSubTransportOptions.MaxAutoLeaseRenewalDuration in total.
            AckDeadlineSeconds = 30,

            // No TTL: an endpoint's input queue should not expire from inactivity.
            ExpirationPolicy = new ExpirationPolicy(),

            MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7))
        };

        try
        {
            await RetryUnanswered(callSettings => admin.CreateSubscriptionAsync(subscription, callSettings), cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
        }
    }

    /// <summary>
    /// Deletes a subscription, e.g. when an endpoint unsubscribes from an event type it owns a
    /// dedicated subscription for. Does not touch the subscription's topic - other endpoints may
    /// still be publishing/subscribing to it.
    /// </summary>
    public static async Task DeleteSubscriptionIfExists(SubscriberServiceApiClient admin, string projectId, string subscriptionId, CancellationToken cancellationToken = default)
    {
        var subscriptionName = SubscriptionName.FromProjectSubscription(projectId, subscriptionId);

        try
        {
            await RetryUnanswered(async callSettings =>
            {
                await admin.DeleteSubscriptionAsync(subscriptionName, callSettings).ConfigureAwait(false);
                return true;
            }, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
        }
    }

    public static Task<Subscription> GetSubscription(SubscriberServiceApiClient admin, SubscriptionName subscriptionName, CancellationToken cancellationToken = default) =>
        RetryUnanswered(callSettings => admin.GetSubscriptionAsync(subscriptionName, callSettings), cancellationToken);

    internal const int MaxAttempts = 3;
    internal static readonly TimeSpan AttemptTimeout = TimeSpan.FromSeconds(20);

    // Pub/Sub occasionally leaves an administration call unanswered. GAX applies one deadline to all
    // attempts of a call, so it cannot retry such a call. The calls here are idempotent.
#pragma warning disable PS0013 // The CallSettings argument carries the cancellation token.
    static async Task<T> RetryUnanswered<T>(Func<CallSettings, Task<T>> call, CancellationToken cancellationToken)
#pragma warning restore PS0013
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await call(CallSettings.FromCancellationToken(cancellationToken).WithTimeout(AttemptTimeout)).ConfigureAwait(false);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded && attempt < MaxAttempts && !cancellationToken.IsCancellationRequested)
            {
            }
        }
    }
}