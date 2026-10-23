namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using NServiceBus;
using NServiceBus.Transport;

sealed partial class GooglePubSubMessageDispatcher(GooglePubSubTransportSettings settings, PubSubEventTopology topology, PubSubClientFactory factory, ILogger<GooglePubSubMessageDispatcher> logger) : IMessageDispatcher
{
    // PublisherClient owns batching and must remain long-lived. Lazy<Task> prevents duplicate creation per destination.
    readonly ConcurrentDictionary<string, Lazy<Task<PublisherClient>>> publishers = new(StringComparer.Ordinal);

    public async Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(outgoingMessages);

        await Task.WhenAll(
            Task.WhenAll(outgoingMessages.UnicastTransportOperations.Select(operation => Send(operation, transaction, cancellationToken))),
            Task.WhenAll(outgoingMessages.MulticastTransportOperations.Select(operation => Publish(operation, cancellationToken))))
            .ConfigureAwait(false);
    }

    /// <summary>Flushes and shuts down each cached <see cref="PublisherClient"/>.</summary>
    public async Task ShutdownAsync(CancellationToken cancellationToken = default)
    {
        var shutdowns = publishers.Values
            .Where(lazy => lazy.IsValueCreated)
            .Select(lazy => ShutdownPublisherAsync(lazy.Value, logger, cancellationToken));

        await Task.WhenAll(shutdowns).ConfigureAwait(false);
        publishers.Clear();
    }

    static async Task ShutdownPublisherAsync(Task<PublisherClient> publisherTask, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
            var publisher = await publisherTask.ConfigureAwait(false);
            await publisher.ShutdownAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && !cancellationToken.IsCancellationRequested)
        {
            LogPublisherShutdownFailed(logger, ex);
        }
    }

    async Task Send(UnicastTransportOperation operation, TransportTransaction transaction, CancellationToken cancellationToken)
    {
        if (TryCaptureSatelliteDelayedRetry(operation, transaction))
        {
            return;
        }

        DelayedDeliveryNotSupported.ThrowIfRequested(operation.Properties, operation.Message.MessageId);

        var destination = ApplyResourceNamePrefix(operation.Destination);
        var publisher = await GetOrCreatePublisher(destination, cancellationToken).ConfigureAwait(false);
        await publisher.PublishAsync(BuildPubsubMessage(operation)).ConfigureAwait(false);
    }

    // ToTransportAddress already applies ResourceNamePrefix for a type-routed destination, but core's
    // "already resolved address" APIs - SetDestination, OverridePublicReturnAddress,
    // ForwardCurrentMessageTo, AuditProcessedMessagesTo(string) - build a UnicastTransportOperation.Destination
    // directly, bypassing ToTransportAddress entirely. Re-applying the prefix here, idempotently, closes that
    // gap the same way Azure Service Bus (DestinationManager.GetDestination) and SQS
    // (QueueCache.GetPhysicalQueueName) do, each calling their own prefixing logic a second time at dispatch.
    internal string ApplyResourceNamePrefix(string destination) =>
        string.IsNullOrEmpty(settings.ResourceNamePrefix) || destination.StartsWith(settings.ResourceNamePrefix, StringComparison.Ordinal)
            ? destination
            : settings.ResourceNamePrefix + destination;

    // Satellite recoverability bypasses the pipeline. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
    static bool TryCaptureSatelliteDelayedRetry(UnicastTransportOperation operation, TransportTransaction transaction)
    {
        if (operation.Properties.DelayDeliveryWith is null
            || operation.Properties.DoNotDeliverBefore is not null
            || !transaction.TryGet(out RecoveringMessage? recovering)
            || operation.Destination != recovering.ReceiveAddress
            || operation.Message.MessageId != recovering.MessageId
            || !operation.Message.Headers.TryGetValue(Headers.DelayedRetries, out var retries)
            || !int.TryParse(retries, NumberStyles.Integer, CultureInfo.InvariantCulture, out var attempt)
            || attempt != recovering.NextDelayedRetryAttempt)
        {
            return false;
        }

        transaction.Set(AckDeadlineDelayedRetry.CreatePendingRetry(operation.Properties.DelayDeliveryWith.Delay, operation.Message));
        return true;
    }

    async Task Publish(MulticastTransportOperation operation, CancellationToken cancellationToken)
    {
        DelayedDeliveryNotSupported.ThrowIfRequested(operation.Properties, operation.Message.MessageId);

        // Installers cannot enumerate event types this endpoint may publish, so deployment must provision event topics.
        var topicId = topology.GetPublishTopic(operation.MessageType);
        var publisher = await GetOrCreatePublisher(topicId, cancellationToken).ConfigureAwait(false);

        try
        {
            await publisher.PublishAsync(BuildPubsubMessage(operation)).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            // An event topic may remain unprovisioned until the event has subscribers.
            if (settings.ThrowOnMissingTopicWhenPublishing)
            {
                throw;
            }

            LogPublishSkippedMissingTopic(logger, ex, operation.MessageType.FullName, topicId);
        }
    }

    internal static PubsubMessage BuildPubsubMessage(IOutgoingTransportOperation operation)
    {
        var pubSubMessage = new PubsubMessage
        {
            Data = ByteString.CopyFrom(operation.Message.Body.Span)
        };

        foreach (var header in operation.Message.Headers)
        {
            // MapField's indexer throws ArgumentNullException for a null value (unlike an empty
            // string, which Pub/Sub accepts but silently drops on delivery - see docs/message-headers.md).
            if (header.Value is null)
            {
                continue;
            }

            // Pub/Sub limits each attribute value to 1 KB. The transport does not yet handle larger headers.
            pubSubMessage.Attributes[header.Key] = header.Value;
        }

        return pubSubMessage;
    }

    Task<PublisherClient> GetOrCreatePublisher(string destination, CancellationToken cancellationToken) =>
        publishers.GetOrAdd(destination, dest => new Lazy<Task<PublisherClient>>(() => BuildPublisher(dest, cancellationToken))).Value;

    Task<PublisherClient> BuildPublisher(string destination, CancellationToken cancellationToken)
    {
        PubSubResourceName.Validate(destination);
        var topicName = TopicName.FromProjectTopic(settings.ProjectId, destination);
        return factory.CreatePublisherClientAsync(topicName, cancellationToken);
    }

    [LoggerMessage(LogLevel.Warning, "Error shutting down a PublisherClient during transport shutdown.")]
    static partial void LogPublisherShutdownFailed(ILogger logger, Exception exception);

    [LoggerMessage(LogLevel.Warning, "Skipping publish of message type '{MessageType}' to topic '{TopicId}' because the topic does not exist.")]
    static partial void LogPublishSkippedMissingTopic(ILogger logger, Exception exception, string? messageType, string topicId);
}