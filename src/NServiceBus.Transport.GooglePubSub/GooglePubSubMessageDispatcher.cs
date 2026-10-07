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

    // One long-lived PublisherClient per destination topic, built lazily and cached
    // PublisherClient batches, so it's meant to be reused rather than created per dispatch.
    readonly ConcurrentDictionary<string, Lazy<Task<PublisherClient>>> publishers = new(StringComparer.Ordinal);

    public GooglePubSubMessageDispatcher(string projectId) => this.projectId = projectId;

    public async Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(outgoingMessages);

        if (outgoingMessages.MulticastTransportOperations.Count > 0)
        {
            throw new NotSupportedException("The Google Pub/Sub transport does not support publish/subscribe yet.");
        }

        await Task.WhenAll(outgoingMessages.UnicastTransportOperations.Select(operation => Send(operation, cancellationToken)))
            .ConfigureAwait(false);
    }

    async Task Send(UnicastTransportOperation operation, CancellationToken cancellationToken)
    {
        if (operation.Properties.DelayDeliveryWith is not null || operation.Properties.DoNotDeliverBefore is not null)
        {
            throw new NotSupportedException(
                $"The Google Pub/Sub transport does not support delayed delivery yet. Remove the requested delay for message '{operation.Message.MessageId}'.");
        }

        var publisher = await GetOrCreatePublisher(operation.Destination, cancellationToken).ConfigureAwait(false);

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

        await publisher.PublishAsync(pubSubMessage).ConfigureAwait(false);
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
