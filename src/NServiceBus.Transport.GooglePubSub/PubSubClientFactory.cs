namespace Transport.GooglePubSub;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;

/// <summary>
/// Builds transport-owned clients. See <c>docs/decisions/2026-10-11-client-construction.md</c>.
/// </summary>
sealed class PubSubClientFactory(GooglePubSubTransport transport, IServiceProvider? serviceProvider)
{
    readonly object adminClientsLock = new();
    readonly List<ChannelBase> ownedAdminChannels = [];
    Task<PublisherServiceApiClient>? publisherAdmin;
    Task<SubscriberServiceApiClient>? subscriberAdmin;
    Task? shutdown;

    public Task<PublisherServiceApiClient> GetPublisherAdminAsync(CancellationToken cancellationToken = default) =>
        GetOrBuildAdmin(ref publisherAdmin, BuildPublisherAdminAsync, cancellationToken);

    public Task<SubscriberServiceApiClient> GetSubscriberAdminAsync(CancellationToken cancellationToken = default) =>
        GetOrBuildAdmin(ref subscriberAdmin, BuildSubscriberAdminAsync, cancellationToken);

    /// <summary>Shuts down the gRPC channels owned by the cached administration clients.</summary>
    public Task ShutdownAsync(CancellationToken cancellationToken = default)
    {
        Task current;
        lock (adminClientsLock)
        {
            if (shutdown is null)
            {
                Task[] builds = [.. new Task?[] { publisherAdmin, subscriberAdmin }.OfType<Task>()];
                shutdown = ShutdownCoreAsync(builds, CancellationToken.None);
            }

            current = shutdown;
        }

        return current.WaitAsync(cancellationToken);
    }

    async Task ShutdownCoreAsync(Task[] builds, CancellationToken cancellationToken)
    {
        var buildCompletions = builds.Select(build => build.ContinueWith(
            static completed => _ = completed.Exception,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default));
        await Task.WhenAll(buildCompletions).WaitAsync(cancellationToken).ConfigureAwait(false);

        ChannelBase[] channels;
        lock (adminClientsLock)
        {
            channels = [.. ownedAdminChannels];
            ownedAdminChannels.Clear();
        }

        // GrpcChannel does not override ChannelBase.ShutdownAsync, so it is released by Dispose.
        // Grpc.Core channels are released by ShutdownAsync.
        var channelShutdowns = new List<Task>();
        foreach (var channel in channels)
        {
            if (channel is IDisposable disposable)
            {
                disposable.Dispose();
            }
            else
            {
                channelShutdowns.Add(channel.ShutdownAsync());
            }
        }

        await Task.WhenAll(channelShutdowns).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    // Builds run outside the lock and ignore caller cancellation, so user callbacks never run under the lock
    // and one canceled caller cannot cache a canceled task for every caller.
    // A faulted build is replaced on the next call so a transient failure does not break later subscriptions.
    Task<TClient> GetOrBuildAdmin<TClient>(ref Task<TClient>? cached, Func<CancellationToken, Task<TClient>> build, CancellationToken cancellationToken)
    {
        Task<TClient> current;
        lock (adminClientsLock)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);

            if (cached is null || cached.IsFaulted || cached.IsCanceled)
            {
                cached = Task.Run(() => build(CancellationToken.None), CancellationToken.None);
            }

            current = cached;
        }

        return current.WaitAsync(cancellationToken);
    }

    async Task<PublisherServiceApiClient> BuildPublisherAdminAsync(CancellationToken cancellationToken)
    {
        var builder = new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizePublisherServiceApiClient?.Invoke(builder);
        var client = await BuildAsync(builder, cancellationToken).ConfigureAwait(false);
        TrackOwnedChannel(builder.LastCreatedChannel);
        return client;
    }

    async Task<SubscriberServiceApiClient> BuildSubscriberAdminAsync(CancellationToken cancellationToken)
    {
        var builder = new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = transport.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        transport.CustomizeSubscriberServiceApiClient?.Invoke(builder);
        var client = await BuildAsync(builder, cancellationToken).ConfigureAwait(false);
        TrackOwnedChannel(builder.LastCreatedChannel);
        return client;
    }

    // GAX sets LastCreatedChannel only for channels it creates for this builder. Pooled channels are
    // shared across the process and must not be shut down here.
    void TrackOwnedChannel(ChannelBase? channel)
    {
        if (channel is null)
        {
            return;
        }

        lock (adminClientsLock)
        {
            ownedAdminChannels.Add(channel);
        }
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