namespace Transport.GooglePubSub;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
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

        // Check every operation before dispatching anything, so that a rejected operation does not send the rest of the batch on each retry.
        var sends = new List<UnicastTransportOperation>(outgoingMessages.UnicastTransportOperations.Count);
        foreach (var operation in outgoingMessages.UnicastTransportOperations)
        {
            if (TryCaptureSatelliteDelayedRetry(operation, transaction))
            {
                continue;
            }

            DelayedDeliveryNotSupported.ThrowIfRequested(operation.Properties, operation.Message.MessageId);
            sends.Add(operation);
        }

        var publishes = new List<(MulticastTransportOperation operation, string topicId)>(outgoingMessages.MulticastTransportOperations.Count);
        foreach (var operation in outgoingMessages.MulticastTransportOperations)
        {
            DelayedDeliveryNotSupported.ThrowIfRequested(operation.Properties, operation.Message.MessageId);
            publishes.Add((operation, topology.GetTopicToPublishTo(operation.MessageType)));
        }

        await Task.WhenAll(
            Task.WhenAll(sends.Select(operation => Send(operation, cancellationToken))),
            Task.WhenAll(publishes.Select(publish => Publish(publish.operation, publish.topicId, cancellationToken))))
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
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch (Exception ex)
        {
            LogPublisherShutdownFailed(logger, ex);
        }
    }

    async Task Send(UnicastTransportOperation operation, CancellationToken cancellationToken)
    {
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

    async Task Publish(MulticastTransportOperation operation, string topicId, CancellationToken cancellationToken)
    {
        // Installers create only the topics of declared and mapped event types. When installers are enabled,
        // the first publish to each topic checks it, including one the installer created in this process.
        var destinationPublisher = GetPublisher(topicId);

        if (setupInfrastructure)
        {
            await destinationPublisher.EnsureTopicExists(cancellationToken).ConfigureAwait(false);
        }

        var publisher = await destinationPublisher.GetClient(cancellationToken).ConfigureAwait(false);

        // A missing topic means provisioning is incomplete, so the publish throws. See docs/topology.md#events.
        try
        {
            await publisher.PublishAsync(PubSubMessageMapper.ToPubsubMessage(operation)).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound && !setupInfrastructure)
        {
            throw new InvalidOperationException($"Cannot publish '{operation.MessageType.FullName}' because topic '{topicId}' does not exist in project '{settings.ProjectId}'. Installers are disabled, so publishing does not create topics. Enable installers, or create the topic during deployment.", ex);
        }
    }

    internal DestinationPublisher GetPublisher(string destination) =>
        publishers.GetOrAdd(destination, static (dest, state) => new DestinationPublisher(dest, state.settings, state.factory, state.logger), (settings, factory, logger));

    [LoggerMessage(LogLevel.Warning, "Error shutting down a PublisherClient during transport shutdown.")]
    static partial void LogPublisherShutdownFailed(ILogger logger, Exception exception);
}