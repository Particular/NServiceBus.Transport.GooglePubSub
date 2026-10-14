namespace Transport.GooglePubSub;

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
    public static async Task CreateTopicIfMissing(PublisherServiceApiClient admin, string projectId, string topicId, CancellationToken cancellationToken = default)
    {
        PubSubResourceName.Validate(topicId);

        var topicName = TopicName.FromProjectTopic(projectId, topicId);

        try
        {
            await admin.CreateTopicAsync(topicName, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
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

            // SubscriberClient extends this automatically while a handler is running.
            //NOTE do we want to expose this (or `MaxTotalAckExtension` and maybe `AckDeadline`/`AckExtensionWindow` alongside it) as configurable settings?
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
