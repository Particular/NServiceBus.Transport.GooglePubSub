namespace NServiceBus.Transport.GooglePubSub;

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
sealed class PubSubClientFactory(GooglePubSubTransportSettings settings, IServiceProvider? serviceProvider)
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

    // A shared build ignores caller cancellation. Each caller can still cancel its own wait.
    // A faulted build is replaced on the next call so a transient failure does not break later subscriptions.
    Task<TClient> GetOrBuildAdmin<TClient>(ref Task<TClient>? cached, Func<CancellationToken, Task<TClient>> build, CancellationToken cancellationToken)
    {
        TaskCompletionSource<TClient>? completion = null;
        Task<TClient> current;
        lock (adminClientsLock)
        {
            ObjectDisposedException.ThrowIf(shutdown is not null, this);

            if (cached is null || cached.IsFaulted || cached.IsCanceled)
            {
                completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
                cached = completion.Task;
            }

            current = cached;
        }

        if (completion is not null)
        {
            _ = CompleteBuildAsync(completion, build, CancellationToken.None);
        }

        return current.WaitAsync(cancellationToken);
    }

    static async Task CompleteBuildAsync<TClient>(TaskCompletionSource<TClient> completion, Func<CancellationToken, Task<TClient>> build, CancellationToken cancellationToken)
    {
        try
        {
            completion.TrySetResult(await build(cancellationToken).ConfigureAwait(false));
        }
        catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
        {
            completion.TrySetCanceled(ex.CancellationToken);
        }
        catch (Exception ex)
        {
            completion.TrySetException(ex);
        }
    }

    async Task<PublisherServiceApiClient> BuildPublisherAdminAsync(CancellationToken cancellationToken)
    {
        var builder = new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = settings.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        var client = await BuildAsync(builder, cancellationToken).ConfigureAwait(false);
        TrackOwnedChannel(builder.LastCreatedChannel);
        return client;
    }

    async Task<SubscriberServiceApiClient> BuildSubscriberAdminAsync(CancellationToken cancellationToken)
    {
        var builder = new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = settings.EmulatorDetection,
            Settings = BuildSubscriberApiSettings()
        };
        ApplyCommonTransportSettings(builder);
        var client = await BuildAsync(builder, cancellationToken).ConfigureAwait(false);
        TrackOwnedChannel(builder.LastCreatedChannel);
        return client;
    }

    // Matches the client library's current default (30 minutes) explicitly, so a future library change
    // to that default cannot silently change when SubscriptionPump must tell a healthy periodic close
    // from a real failure. See docs/decisions/2026-10-20-streaming-pull.md.
    static readonly TimeSpan StreamingPullExpiration = TimeSpan.FromMinutes(30);

    static SubscriberServiceApiSettings BuildSubscriberApiSettings()
    {
        var apiSettings = SubscriberServiceApiSettings.GetDefault();
        apiSettings.StreamingPullSettings = CallSettings.FromExpiration(Expiration.FromTimeout(StreamingPullExpiration));
        return apiSettings;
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
            EmulatorDetection = settings.EmulatorDetection
        };
        ApplyCommonTransportSettings(builder);
        builder.TopicName = topicName;
        var batchingSettings = BuildBatchingSettings();
        if (batchingSettings is not null)
        {
            var publisherSettings = builder.Settings ?? new PublisherClient.Settings();
            publisherSettings.BatchingSettings = batchingSettings;
            builder.Settings = publisherSettings;
        }
        return BuildAsync(builder, cancellationToken);
    }

    void ApplyCommonTransportSettings<TClient>(ClientBuilderBase<TClient> builder) where TClient : class
    {
        if (settings.ServiceEndpoint is not null)
        {
            builder.Endpoint = settings.ServiceEndpoint;
        }
    }

    Task<TClient> BuildAsync<TClient>(ClientBuilderBase<TClient> builder, CancellationToken cancellationToken)
        where TClient : class
    {
        if (serviceProvider is { } provider)
        {
            EnsureGrpcChannelLogging(builder, provider);
            return builder.BuildAsync(provider, cancellationToken);
        }
        return builder.BuildAsync(cancellationToken);
    }

    // GAX needs the service provider on its adapter to route Grpc.Net.Client logs to the host. See docs/logging.md.
    static void EnsureGrpcChannelLogging<TClient>(ClientBuilderBase<TClient> builder, IServiceProvider provider) where TClient : class
    {
        if (builder.GrpcAdapter is not null || HasRegisteredGrpcTransportAdapter(provider))
        {
            return;
        }

        builder.GrpcAdapter = GrpcNetClientAdapter.Default
            .WithAdditionalOptions(opts => opts.ServiceProvider = provider);
    }

    // Pub/Sub clients require a gRPC transport. GAX skips incompatible adapters such as RestGrpcAdapter.
    static bool HasRegisteredGrpcTransportAdapter(IServiceProvider provider) =>
        provider.GetService(typeof(IEnumerable<GrpcAdapter>)) is IEnumerable<GrpcAdapter> adapters
        && adapters.Any(adapter => adapter is GrpcNetClientAdapter or GrpcCoreAdapter);

    // A null threshold here does not mean "use the client default": PublisherClient treats a null
    // count or byte threshold as the API maximum, and a null delay as no flush timer at all. Setting
    // only one of the three options therefore has to fill in the other two from the client default.
    BatchingSettings? BuildBatchingSettings() =>
        settings.PublishBatchMaxMessages.HasValue || settings.PublishBatchMaxBytes.HasValue || settings.PublishBatchDelay.HasValue
            ? new BatchingSettings(
                settings.PublishBatchMaxMessages ?? PublisherClient.DefaultBatchingSettings.ElementCountThreshold,
                settings.PublishBatchMaxBytes ?? PublisherClient.DefaultBatchingSettings.ByteCountThreshold,
                settings.PublishBatchDelay ?? PublisherClient.DefaultBatchingSettings.DelayThreshold)
            : null;
}