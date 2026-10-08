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
sealed class GooglePubSubSubscriptionManager : ISubscriptionManager
{
    readonly string projectId;
    readonly string receiveAddress;
    readonly PubSubEventTopology topology;
    readonly GooglePubSubMessageReceiver receiver;

    public GooglePubSubSubscriptionManager(string projectId, string receiveAddress, PubSubEventTopology topology, GooglePubSubMessageReceiver receiver)
    {
        this.projectId = projectId;
        this.receiveAddress = receiveAddress;
        this.topology = topology;
        this.receiver = receiver;
    }

    public Task SubscribeAll(MessageMetadata[] eventTypes, ContextBag context, CancellationToken cancellationToken = default) =>
        Task.WhenAll(eventTypes.Select(eventType => Subscribe(eventType.MessageType, cancellationToken)));

    public Task Unsubscribe(MessageMetadata eventType, ContextBag context, CancellationToken cancellationToken = default) =>
        Unsubscribe(eventType.MessageType, cancellationToken);

    async Task Subscribe(Type eventType, CancellationToken cancellationToken)
    {
        var topicId = topology.GetSubscribeTopic(eventType);
        var subscriptionId = BuildSubscriptionId(eventType);

        var publisherAdmin = await new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        var subscriberAdmin = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);

        await PubSubInstaller.CreateTopicIfMissing(publisherAdmin, projectId, topicId, cancellationToken).ConfigureAwait(false);
        await PubSubInstaller.CreateSubscriptionIfMissing(subscriberAdmin, projectId, topicId, subscriptionId, cancellationToken).ConfigureAwait(false);

        await receiver.AddSubscriptionPump(subscriptionId, cancellationToken).ConfigureAwait(false);
    }

    async Task Unsubscribe(Type eventType, CancellationToken cancellationToken) =>
        await receiver.RemoveSubscriptionPump(BuildSubscriptionId(eventType), cancellationToken).ConfigureAwait(false);

    string BuildSubscriptionId(Type eventType)
    {
        var subscriptionId = $"{receiveAddress}.{eventType.Name}";
        PubSubResourceName.Validate(subscriptionId);
        return subscriptionId;
    }
}
