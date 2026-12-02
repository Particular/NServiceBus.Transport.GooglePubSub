namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

/// <summary>
/// Creates the topics and subscriptions the transport needs, ignoring "already exists" so
/// installers can run safely from every endpoint instance.
/// </summary>
static class PubSubInstaller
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
            await admin.GetTopicAsync(TopicName.FromProjectTopic(projectId, topicId), cancellationToken).ConfigureAwait(false);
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
            await admin.CreateTopicAsync(topicName, cancellationToken).ConfigureAwait(false);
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
            await admin.CreateSubscriptionAsync(subscription, cancellationToken).ConfigureAwait(false);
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
            await admin.DeleteSubscriptionAsync(subscriptionName, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
        }
    }
}