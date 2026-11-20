namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using NServiceBus;
using NServiceBus.Transport;

sealed partial class GooglePubSubMessageDispatcher(GooglePubSubTransportSettings settings, PubSubEventTopology topology, PubSubClientFactory factory, bool setupInfrastructure, ILogger<GooglePubSubMessageDispatcher> logger) : IMessageDispatcher
{
    // PublisherClient owns batching and must remain long-lived.
    readonly ConcurrentDictionary<string, DestinationPublisher> publishers = new(StringComparer.Ordinal);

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
            .Select(publisher => publisher.Client)
            .OfType<PublisherClient>()
            .Select(client => ShutdownPublisherAsync(client, logger, cancellationToken));

        await Task.WhenAll(shutdowns).ConfigureAwait(false);
        publishers.Clear();
    }

    static async Task ShutdownPublisherAsync(PublisherClient publisher, ILogger logger, CancellationToken cancellationToken)
    {
        try
        {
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

        var destination = ResourceNamePrefixer.Apply(settings.ResourceNamePrefix, operation.Destination);
        var publisher = await GetPublisher(destination).GetClient(cancellationToken).ConfigureAwait(false);
        await publisher.PublishAsync(PubSubMessageMapper.ToPubsubMessage(operation)).ConfigureAwait(false);
    }

    // Satellite recoverability bypasses the pipeline. See docs/decisions/2026-10-15-delayed-retries-ack-deadline.md.
    static bool TryCaptureSatelliteDelayedRetry(UnicastTransportOperation operation, TransportTransaction transaction)
    {
        if (operation.RequiredDispatchConsistency != DispatchConsistency.Default
            || operation.Properties.DelayDeliveryWith is null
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

        // Installers cannot enumerate event types this endpoint may publish, so they cannot provision
        // event topics. When installers are enabled, the first publish to each topic does instead.
        var topicId = topology.GetPublishTopic(operation.MessageType);
        var destinationPublisher = GetPublisher(topicId);

        if (setupInfrastructure && !settings.ThrowOnMissingTopicWhenPublishing)
        {
            await destinationPublisher.EnsureTopicExists(cancellationToken).ConfigureAwait(false);
        }

        var publisher = await destinationPublisher.GetClient(cancellationToken).ConfigureAwait(false);

        try
        {
            await publisher.PublishAsync(PubSubMessageMapper.ToPubsubMessage(operation)).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            // Reachable when installers are disabled, ThrowOnMissingTopicWhenPublishing is true,
            // or when the topic still looks missing right after creation.
            if (settings.ThrowOnMissingTopicWhenPublishing)
            {
                throw;
            }

            LogPublishSkippedMissingTopic(logger, ex, operation.MessageType.FullName, topicId);
        }
    }

    internal DestinationPublisher GetPublisher(string destination) =>
        publishers.GetOrAdd(destination, static (dest, state) => new DestinationPublisher(dest, state.settings, state.factory, state.logger), (settings, factory, logger));

    [LoggerMessage(LogLevel.Warning, "Error shutting down a PublisherClient during transport shutdown.")]
    static partial void LogPublisherShutdownFailed(ILogger logger, Exception exception);

    [LoggerMessage(LogLevel.Warning, "Skipping publish of message type '{MessageType}' to topic '{TopicId}' because the topic does not exist.")]
    static partial void LogPublishSkippedMissingTopic(ILogger logger, Exception exception, string? messageType, string topicId);
}