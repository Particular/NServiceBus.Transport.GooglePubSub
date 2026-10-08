namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NServiceBus.Transport;

sealed class GooglePubSubMessageDispatcher : IMessageDispatcher
{
    readonly string projectId;
    readonly PubSubEventTopology topology;

    // One long-lived PublisherClient per destination topic, built lazily and cached
    // PublisherClient batches, so it's meant to be reused rather than created per dispatch.
    // Shared between unicast (queue) and multicast (event) destinations - Pub/Sub topics don't
    // distinguish between the two, so there's no need for a separate cache per kind.
    readonly ConcurrentDictionary<string, Lazy<Task<PublisherClient>>> publishers = new(StringComparer.Ordinal);

    public GooglePubSubMessageDispatcher(string projectId, PubSubEventTopology topology)
    {
        this.projectId = projectId;
        this.topology = topology;
    }

    public async Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(outgoingMessages);

        await Task.WhenAll(
            Task.WhenAll(outgoingMessages.UnicastTransportOperations.Select(operation => Send(operation, cancellationToken))),
            Task.WhenAll(outgoingMessages.MulticastTransportOperations.Select(operation => Publish(operation, cancellationToken))))
            .ConfigureAwait(false);
    }

    async Task Send(UnicastTransportOperation operation, CancellationToken cancellationToken)
    {
        ThrowIfDelayRequested(operation);

        var publisher = await GetOrCreatePublisher(operation.Destination, cancellationToken).ConfigureAwait(false);
        await publisher.PublishAsync(BuildPubsubMessage(operation)).ConfigureAwait(false);
    }

    async Task Publish(MulticastTransportOperation operation, CancellationToken cancellationToken)
    {
        ThrowIfDelayRequested(operation);

        // Unlike queue topics (created by installers from the statically-known receive/sending
        // addresses), there's no static list of every event type this endpoint might ever publish,
        // so there's nothing to proactively create here. Infrastructure (topics/subscriptions) is
        // expected to be provisioned ahead of deployment - see the transport's design notes - so a
        // missing topic here means that provisioning hasn't happened yet, and should fail loudly
        // rather than have the dispatcher self-heal it (which would also require runtime create
        // permissions this transport otherwise has no reason to assume are granted).
        var topicId = topology.GetPublishTopic(operation.MessageType);
        var publisher = await GetOrCreatePublisher(topicId, cancellationToken).ConfigureAwait(false);
        await publisher.PublishAsync(BuildPubsubMessage(operation)).ConfigureAwait(false);
    }

    static void ThrowIfDelayRequested(IOutgoingTransportOperation operation)
    {
        if (operation.Properties.DelayDeliveryWith is not null || operation.Properties.DoNotDeliverBefore is not null)
        {
            throw new NotSupportedException(
                $"The Google Pub/Sub transport does not support delayed delivery yet. Remove the requested delay for message '{operation.Message.MessageId}'.");
        }
    }

    static PubsubMessage BuildPubsubMessage(IOutgoingTransportOperation operation)
    {
        var pubSubMessage = new PubsubMessage
        {
            Data = ByteString.CopyFrom(operation.Message.Body.Span)
        };

        foreach (var header in operation.Message.Headers)
        {
            // Pub/Sub attribute values are capped at 1 KB; large headers (e.g. stack traces in
            // audit/fault headers) may exceed that. Not handled yet - see the transport's design notes.
            pubSubMessage.Attributes[header.Key] = header.Value;
        }

        return pubSubMessage;
    }

    Task<PublisherClient> GetOrCreatePublisher(string destination, CancellationToken cancellationToken) =>
        publishers.GetOrAdd(destination, dest => new Lazy<Task<PublisherClient>>(() => BuildPublisher(dest, cancellationToken))).Value;

    async Task<PublisherClient> BuildPublisher(string destination, CancellationToken cancellationToken)
    {
        PubSubResourceName.Validate(destination);

        var topicName = TopicName.FromProjectTopic(projectId, destination);

        return await new PublisherClientBuilder
        {
            TopicName = topicName,
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(cancellationToken).ConfigureAwait(false);
    }
}
