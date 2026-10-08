namespace Transport.GooglePubSub;

using System;
using System.Linq;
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
sealed class GooglePubSubSubscriptionManager(string projectId, string receiveAddress, PubSubEventTopology topology, GooglePubSubMessageReceiver receiver) : ISubscriptionManager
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

    Task Unsubscribe(Type eventType, CancellationToken cancellationToken) =>
        Task.WhenAll(topology.GetSubscribeTopics(eventType)
            .Select(topicId => receiver.RemoveSubscriptionPump(BuildSubscriptionId(topicId), cancellationToken)));

    // Keyed by topic, not event type: a base/interface type can map to several topics, and each
    // needs its own globally-unique Pub/Sub subscription id (subscriptions aren't scoped per-topic
    // the way they are in e.g. Azure Service Bus).
    string BuildSubscriptionId(string topicId)
    {
        var subscriptionId = $"{receiveAddress}-{topicId}";
        PubSubResourceName.Validate(subscriptionId);
        return subscriptionId;
    }
}
