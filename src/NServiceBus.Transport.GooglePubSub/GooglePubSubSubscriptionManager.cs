namespace Transport.GooglePubSub;

using System;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using NServiceBus.Extensibility;
using NServiceBus.Transport;
using NServiceBus.Unicast.Messages;

/// <summary>
/// Creates topics/subscriptions for event types this receiver's endpoint subscribes to, and tells
/// the receiver which subscriptions to pump messages from.
/// </summary>
sealed class GooglePubSubSubscriptionManager(string projectId, string receiveAddress, PubSubEventTopology topology, GooglePubSubMessageReceiver receiver, bool setupInfrastructure) : ISubscriptionManager
{
    public Task SubscribeAll(MessageMetadata[] eventTypes, ContextBag context, CancellationToken cancellationToken = default) =>
        Task.WhenAll(eventTypes.Select(eventType => Subscribe(eventType.MessageType, cancellationToken)));

    public Task Unsubscribe(MessageMetadata eventType, ContextBag context, CancellationToken cancellationToken = default) =>
        Unsubscribe(eventType.MessageType, cancellationToken);

    async Task Subscribe(Type eventType, CancellationToken cancellationToken)
    {
        // Usually one topic; more than one when eventType is a base/interface type registered for
        // several concrete implementations (Topology.SubscribeTo<TEvent, TConcrete>()) - each gets
        // its own subscription, since Pub/Sub has no notion of a subscription spanning topics.
        var topicIds = topology.GetSubscribeTopics(eventType);

        if (!setupInfrastructure)
        {
            // Infrastructure is expected to already be provisioned ahead of deployment - so just start pumping,
            // the same way the receiver's own queue pump never tries to create its subscription either.
            await Task.WhenAll(topicIds.Select(topicId => receiver.AddSubscriptionPump(BuildSubscriptionId(topicId), cancellationToken))).ConfigureAwait(false);
            return;
        }

        var publisherAdmin = await new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        var subscriberAdmin = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await Task.WhenAll(topicIds.Select(topicId => Subscribe(topicId, publisherAdmin, subscriberAdmin, cancellationToken))).ConfigureAwait(false);
    }

    async Task Subscribe(string topicId, PublisherServiceApiClient publisherAdmin, SubscriberServiceApiClient subscriberAdmin, CancellationToken cancellationToken)
    {
        var subscriptionId = BuildSubscriptionId(topicId);

        await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, projectId, topicId, cancellationToken).ConfigureAwait(false);
        await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, projectId, topicId, subscriptionId, cancellationToken).ConfigureAwait(false);

        await receiver.AddSubscriptionPump(subscriptionId, cancellationToken).ConfigureAwait(false);
    }

    async Task Unsubscribe(Type eventType, CancellationToken cancellationToken)
    {
        var subscriptionIds = topology.GetSubscribeTopics(eventType).Select(BuildSubscriptionId).ToArray();

        await Task.WhenAll(subscriptionIds.Select(subscriptionId => receiver.StopSubscriptionPump(subscriptionId, cancellationToken))).ConfigureAwait(false);

        if (!setupInfrastructure)
        {
            return;
        }

        var subscriberAdmin = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await Task.WhenAll(subscriptionIds.Select(subscriptionId => PubSubInstaller.DeleteSubscriptionIfExists(subscriberAdmin, projectId, subscriptionId, cancellationToken))).ConfigureAwait(false);
    }

    // Keyed by topic, not event type: a base/interface type can map to several topics, and each
    // needs its own globally-unique Pub/Sub subscription id (subscriptions aren't scoped per-topic
    // the way they are in e.g. Azure Service Bus).
    string BuildSubscriptionId(string topicId)
    {
        var subscriptionId = $"{receiveAddress}-{topicId}";

        if (subscriptionId.Length <= 255)
        {
            PubSubResourceName.Validate(subscriptionId);
            return subscriptionId;
        }

        // Unlike a topic id (shortenable via Topology.PublishTo/SubscribeTo), there's no direct way
        // to override just the subscription id, and renaming the endpoint to shorten receiveAddress
        // has much broader consequences than picking a topic name. Fall back to a deterministic hash
        // instead - the same style Azure Service Bus uses for its own system-generated,
        // no-direct-override names (subscription rule names, hashed to "Rule-{16 hex chars}" past 50
        // chars). The readable parts are dropped entirely rather than partially kept, so the result
        // is guaranteed to fit regardless of how long receiveAddress or topicId are; hashing the full
        // candidate id (not just the topic) keeps it unique per (endpoint, topic) pair.
        var hash = SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(subscriptionId));
        var hashedId = $"sub-{Convert.ToHexString(hash)[..16].ToLowerInvariant()}";

        PubSubResourceName.Validate(hashedId);
        return hashedId;
    }
}
