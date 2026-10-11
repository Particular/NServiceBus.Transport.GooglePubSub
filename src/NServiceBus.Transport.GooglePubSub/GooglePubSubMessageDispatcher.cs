namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using NServiceBus.Logging;
using NServiceBus.Transport;

sealed class GooglePubSubMessageDispatcher(string projectId, PubSubEventTopology topology, PubSubClientFactory factory, bool throwOnMissingTopicWhenPublishing) : IMessageDispatcher
{
    static readonly ILog Log = LogManager.GetLogger<GooglePubSubMessageDispatcher>();

    // One long-lived PublisherClient per destination topic, built lazily and cached.
    // Shared between unicast (queue) and multicast (event) destinations - Pub/Sub topics don't
    // distinguish between the two, so there's no need for a separate cache per kind.
    //
    // This is also what gets this dispatcher real network-level batching "for free", the same way
    // the ASB transport batches via ServiceBusMessageBatch/SendMessagesAsync: PublisherClient queues
    // every PublishAsync call internally and flushes them as a single gRPC Publish RPC once a
    // threshold is hit (100 messages / 1 MB / 10 ms of inactivity by default -
    // PublisherClient.DefaultBatchingSettings, overridable via GooglePubSubTransport.PublishBatchingSettings),
    // scoped per destination exactly like ASB's per-sender batches. Dispatch firing all of one call's
    // operations via Task.WhenAll (below) means operations bound for the same topic queue into the
    // same in-flight batch rather than each becoming a separate RPC - don't replace PublisherClient
    // with raw PublisherServiceApiClient calls, or this goes away.
    readonly ConcurrentDictionary<string, Lazy<Task<PublisherClient>>> publishers = new(StringComparer.Ordinal);

    public async Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(outgoingMessages);

        await Task.WhenAll(
            Task.WhenAll(outgoingMessages.UnicastTransportOperations.Select(operation => Send(operation, cancellationToken))),
            Task.WhenAll(outgoingMessages.MulticastTransportOperations.Select(operation => Publish(operation, cancellationToken))))
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Flushes and shuts down all cached <see cref="PublisherClient"/> instances. Called during
    /// transport shutdown so that buffered messages are not silently discarded.
    /// </summary>
    public async Task ShutdownAsync(CancellationToken cancellationToken = default)
    {
        var shutdowns = publishers.Values
            .Where(lazy => lazy.IsValueCreated)
            .Select(lazy => ShutdownPublisherAsync(lazy.Value, cancellationToken));

        await Task.WhenAll(shutdowns).ConfigureAwait(false);
        publishers.Clear();
    }

    static async Task ShutdownPublisherAsync(Task<PublisherClient> publisherTask, CancellationToken cancellationToken)
    {
        try
        {
            var publisher = await publisherTask.ConfigureAwait(false);
            await publisher.ShutdownAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            Log.Warn("Error shutting down a PublisherClient during transport shutdown.", ex);
        }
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
        // expected to be provisioned ahead of deployment - so the
        // dispatcher never self-heals a missing topic (which would also require runtime create
        // permissions this transport otherwise has no reason to assume are granted).
        var topicId = topology.GetPublishTopic(operation.MessageType);
        var publisher = await GetOrCreatePublisher(topicId, cancellationToken).ConfigureAwait(false);

        try
        {
            await publisher.PublishAsync(BuildPubsubMessage(operation)).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            // An event with no subscribers yet may simply not
            // have its topic provisioned, which isn't a reason to fail the whole dispatch - unlike a
            // missing queue in Send, where the destination is a specific endpoint that is always
            // expected to exist.
            if (throwOnMissingTopicWhenPublishing)
            {
                throw;
            }

            Log.Warn($"Skipping publish of message type '{operation.MessageType.FullName}' to topic '{topicId}' because the topic does not exist.", ex);
        }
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

    Task<PublisherClient> BuildPublisher(string destination, CancellationToken cancellationToken)
    {
        PubSubResourceName.Validate(destination);
        var topicName = TopicName.FromProjectTopic(projectId, destination);
        return factory.CreatePublisherClientAsync(topicName, cancellationToken);
    }
}