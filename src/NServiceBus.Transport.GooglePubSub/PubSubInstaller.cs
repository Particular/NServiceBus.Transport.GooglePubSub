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

    public static async Task CreateSubscriptionIfMissing(SubscriberServiceApiClient admin, string projectId, string subscriptionId, CancellationToken cancellationToken = default)
    {
        PubSubResourceName.Validate(subscriptionId);

        var topicName = TopicName.FromProjectTopic(projectId, subscriptionId);
        var subscriptionName = SubscriptionName.FromProjectSubscription(projectId, subscriptionId);

        var subscription = new Subscription
        {
            SubscriptionName = subscriptionName,
            TopicAsTopicName = topicName,

            // SubscriberClient extends this automatically while a handler is running.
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
}
