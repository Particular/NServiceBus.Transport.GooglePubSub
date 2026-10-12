namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Builds transport-owned clients. See <c>docs/decisions/2026-10-11-client-construction.md</c>.
/// </summary>
sealed class PubSubClientFactory(GooglePubSubTransport transport, IServiceProvider? serviceProvider)
{
    public Task<PublisherServiceApiClient> CreatePublisherAdminAsync(CancellationToken cancellationToken = default)
    {
        var builder = new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizePublisherServiceApiClient?.Invoke(builder);
        return BuildAsync(builder, cancellationToken);
    }

    public Task<SubscriberServiceApiClient> CreateSubscriberAdminAsync(CancellationToken cancellationToken = default)
    {
        var builder = new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizeSubscriberServiceApiClient?.Invoke(builder);
        return BuildAsync(builder, cancellationToken);
    }

    public Task<PublisherClient> CreatePublisherClientAsync(TopicName topicName, CancellationToken cancellationToken = default)
    {
        var builder = new PublisherClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizePublisherClient?.Invoke(builder);
        // Resource identity and batching belong to the transport, so callbacks cannot replace them.
        builder.TopicName = topicName;
        var batchingSettings = BuildBatchingSettings();
        if (batchingSettings is not null)
        {
            var settings = builder.Settings ?? new PublisherClient.Settings();
            settings.BatchingSettings = batchingSettings;
            builder.Settings = settings;
        }
        return BuildAsync(builder, cancellationToken);
    }

    public Task<SubscriberClient> CreateSubscriberClientAsync(SubscriptionName subscriptionName, CancellationToken cancellationToken = default)
    {
        var builder = new SubscriberClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizeSubscriberClient?.Invoke(builder);
        // Resource identity belongs to the transport, so callbacks cannot replace it.
        builder.SubscriptionName = subscriptionName;
        return BuildAsync(builder, cancellationToken);
    }

    void ApplyCommonTransportSettings<TClient>(ClientBuilderBase<TClient> builder) where TClient : class
    {
        if (transport.Endpoint is not null)
        {
            builder.Endpoint = transport.Endpoint;
        }
    }

    Task<TClient> BuildAsync<TClient>(ClientBuilderBase<TClient> builder, CancellationToken cancellationToken)
        where TClient : class
    {
        if (serviceProvider is not null)
        {
            EnsureGrpcChannelLogging(builder);
            return builder.BuildAsync(serviceProvider, cancellationToken);
        }
        return builder.BuildAsync(cancellationToken);
    }

    // GAX needs the service provider on its adapter to route Grpc.Net.Client logs through NServiceBus logging.
    void EnsureGrpcChannelLogging<TClient>(ClientBuilderBase<TClient> builder) where TClient : class
    {
        if (builder.GrpcAdapter is not null || HasRegisteredGrpcTransportAdapter())
        {
            return;
        }

        builder.GrpcAdapter = GrpcNetClientAdapter.Default
            .WithAdditionalOptions(opts => opts.ServiceProvider = serviceProvider);
    }

    // Pub/Sub clients require a gRPC transport. GAX skips incompatible adapters such as RestGrpcAdapter.
    bool HasRegisteredGrpcTransportAdapter() =>
        serviceProvider!.GetService(typeof(IEnumerable<GrpcAdapter>)) is IEnumerable<GrpcAdapter> adapters
        && adapters.Any(adapter => adapter is GrpcNetClientAdapter or GrpcCoreAdapter);

    BatchingSettings? BuildBatchingSettings() =>
        transport.MaxOutstandingMessages.HasValue || transport.MaxOutstandingBytes.HasValue || transport.PublishDelay.HasValue
            ? new BatchingSettings(transport.MaxOutstandingMessages, transport.MaxOutstandingBytes, transport.PublishDelay)
            : null;
}