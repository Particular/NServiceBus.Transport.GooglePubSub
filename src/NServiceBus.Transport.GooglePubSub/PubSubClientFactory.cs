namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;

/// <summary>
/// Creates GCP Pub/Sub client instances for the transport. All client building flows through
/// here so that credential, endpoint, emulator-detection, DI, and user customization are
/// applied consistently and in a fixed precedence order:
/// <list type="number">
/// <item>Transport-level defaults (<see cref="GooglePubSubTransport.EmulatorDetection"/>).</item>
/// <item>Explicit transport credential and endpoint when set on the transport.</item>
/// <item>The user-supplied per-client-type customize callback (if any).</item>
/// <item>Mandatory per-client settings that always win (<c>TopicName</c>, <c>SubscriptionName</c>,
///       and the publish batching properties).</item>
/// <item><see cref="ClientBuilderBase{TClient}.BuildAsync(IServiceProvider, CancellationToken)"/>
///       when a service provider is available (picks up DI-registered credentials, gRPC adapters,
///       and loggers); falls back to ADC otherwise.</item>
/// </list>
/// </summary>
sealed class PubSubClientFactory(GooglePubSubTransport transport, IServiceProvider? serviceProvider)
{
    /// <summary>Creates a <see cref="PublisherServiceApiClient"/> for topic administration.</summary>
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

    /// <summary>Creates a <see cref="SubscriberServiceApiClient"/> for subscription administration.</summary>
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

    /// <summary>Creates a new <see cref="PublisherClient"/> for the given topic.</summary>
    public Task<PublisherClient> CreatePublisherClientAsync(TopicName topicName, CancellationToken cancellationToken = default)
    {
        var builder = new PublisherClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizePublisherClient?.Invoke(builder);
        // Mandatory settings applied after callback so they always win.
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

    /// <summary>Creates a new <see cref="SubscriberClient"/> for the given subscription.</summary>
    public Task<SubscriberClient> CreateSubscriberClientAsync(SubscriptionName subscriptionName, CancellationToken cancellationToken = default)
    {
        var builder = new SubscriberClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizeSubscriberClient?.Invoke(builder);
        // Mandatory settings applied after callback so they always win.
        builder.SubscriptionName = subscriptionName;
        return BuildAsync(builder, cancellationToken);
    }

    // Sets the transport-level endpoint on any builder. EmulatorDetection is protected on
    // ClientBuilderBase<T> and must be set via each concrete builder type above.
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

    // When no GrpcAdapter is registered in DI, wire ServiceProvider into the default adapter so
    // GrpcChannel can resolve ILoggerFactory from the host. When the user registers their own
    // adapter (e.g. via AddGrpcNetClientAdapter), Configure(IServiceProvider) picks it up instead
    // and this method is a no-op because the builder's GrpcAdapter remains null here.
    void EnsureGrpcChannelLogging<TClient>(ClientBuilderBase<TClient> builder) where TClient : class
    {
        if (builder.GrpcAdapter is not null)
        {
            return;
        }

        if (serviceProvider!.GetService(typeof(IEnumerable<GrpcAdapter>)) is not IEnumerable<GrpcAdapter> registered
            || !registered.GetEnumerator().MoveNext())
        {
            builder.GrpcAdapter = GrpcNetClientAdapter.Default
                .WithAdditionalOptions(opts => opts.ServiceProvider = serviceProvider);
        }
    }

    BatchingSettings? BuildBatchingSettings() =>
        transport.MaxOutstandingMessages.HasValue || transport.MaxOutstandingBytes.HasValue || transport.PublishDelay.HasValue
            ? new BatchingSettings(transport.MaxOutstandingMessages, transport.MaxOutstandingBytes, transport.PublishDelay)
            : null;
}