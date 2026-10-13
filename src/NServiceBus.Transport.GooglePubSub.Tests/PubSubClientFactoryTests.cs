namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

[TestFixture]
public class PubSubClientFactoryTests
{
    [Test]
    public async Task PublisherAdminCallback_RunsAfterTransportSettings()
    {
        var transport = Transport();

        var builder = await BuildPublisherAdmin(transport, serviceProvider: null, CancellationToken.None).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(builder.Endpoint, Is.EqualTo(transport.Endpoint));
            Assert.That(builder.EmulatorDetection, Is.EqualTo(transport.EmulatorDetection));
        });
    }

    [Test]
    public async Task SubscriberAdminCallback_RunsAfterTransportSettings()
    {
        SubscriberServiceApiClientBuilder? captured = null;
        var transport = Transport();
        transport.CustomizeSubscriberServiceApiClient = builder =>
        {
            UseInsecureCredentials(builder);
            captured = builder;
        };

        var factory = new PubSubClientFactory(transport, serviceProvider: null);
        await factory.GetSubscriberAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(captured, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(captured!.Endpoint, Is.EqualTo(transport.Endpoint));
            Assert.That(captured.EmulatorDetection, Is.EqualTo(transport.EmulatorDetection));
        });
    }

    [Test]
    public async Task PublisherCallback_CannotReplaceTransportOwnedSettings()
    {
        PublisherClientBuilder? captured = null;
        var expectedTopic = TopicName.FromProjectTopic("project", "expected");
        var transport = Transport();
        transport.MaxOutstandingMessages = 10;
        transport.MaxOutstandingBytes = 20;
        transport.PublishDelay = TimeSpan.FromMilliseconds(30);
        transport.CustomizePublisherClient = builder =>
        {
            UseInsecureCredentials(builder);
            builder.TopicName = TopicName.FromProjectTopic("project", "callback");
            captured = builder;
        };

        var factory = new PubSubClientFactory(transport, serviceProvider: null);
        await factory.CreatePublisherClientAsync(expectedTopic, CancellationToken.None).ConfigureAwait(false);

        Assert.That(captured, Is.Not.Null);
        Assert.Multiple(() =>
        {
            Assert.That(captured!.TopicName, Is.EqualTo(expectedTopic));
            Assert.That(captured.Settings.BatchingSettings.ElementCountThreshold, Is.EqualTo(10));
            Assert.That(captured.Settings.BatchingSettings.ByteCountThreshold, Is.EqualTo(20));
            Assert.That(captured.Settings.BatchingSettings.DelayThreshold, Is.EqualTo(TimeSpan.FromMilliseconds(30)));
        });
    }

    [Test]
    public async Task SubscriberCallback_CannotReplaceSubscriptionName()
    {
        SubscriberClientBuilder? captured = null;
        var expectedSubscription = SubscriptionName.FromProjectSubscription("project", "expected");
        var transport = Transport();
        transport.CustomizeSubscriberClient = builder =>
        {
            UseInsecureCredentials(builder);
            builder.SubscriptionName = SubscriptionName.FromProjectSubscription("project", "callback");
            captured = builder;
        };

        var factory = new PubSubClientFactory(transport, serviceProvider: null);
        await factory.CreateSubscriberClientAsync(expectedSubscription, CancellationToken.None).ConfigureAwait(false);

        Assert.That(captured?.SubscriptionName, Is.EqualTo(expectedSubscription));
    }

    [Test]
    public async Task WithoutServiceProvider_DoesNotQueryDependencyInjection()
    {
        var recorder = new RecordingServiceProvider();
        var factory = new PubSubClientFactory(Transport(), serviceProvider: null);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Is.Empty);
    }

    [Test]
    public async Task WithServiceProvider_ResolvesClientLogger()
    {
        var recorder = new RecordingServiceProvider();
        var factory = new PubSubClientFactory(Transport(), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        static bool IsLoggerType(Type? type) =>
            type is { IsGenericType: true } && type.GetGenericTypeDefinition() == typeof(ILogger<>);
        Assert.That(recorder.RequestedTypes, Has.Some.Matches<Type>(IsLoggerType));
    }

    [Test]
    public async Task GoogleCredential_RegisteredInDi_IsResolved()
    {
        var services = new ServiceCollection();
        services.AddGrpcNetClientAdapter();
        services.AddSingleton(GoogleCredential.FromAccessToken("test-token"));
        var recorder = new DelegatingRecordingServiceProvider(services.BuildServiceProvider());
        var factory = new PubSubClientFactory(Transport(insecureCredentials: false), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Contains.Item(typeof(GoogleCredential)));
    }

    [Test]
    public async Task ChannelCredentials_RegisteredInDi_AreResolved()
    {
        var services = new ServiceCollection();
        services.AddSingleton(ChannelCredentials.Insecure);
        var recorder = new DelegatingRecordingServiceProvider(services.BuildServiceProvider());
        var factory = new PubSubClientFactory(Transport(insecureCredentials: false), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Contains.Item(typeof(ChannelCredentials)));
    }

    [Test]
    public async Task RegisteredGrpcChannelOptions_AreApplied()
    {
        var services = new ServiceCollection();
        services.AddSingleton(GrpcChannelOptions.Empty.WithMaxReceiveMessageSize(10));

        var builder = await BuildPublisherAdmin(Transport(), services.BuildServiceProvider(), CancellationToken.None).ConfigureAwait(false);

        Assert.That(builder.GrpcChannelOptions?.MaxReceiveMessageSize, Is.EqualTo(10));
    }

    [Test]
    public async Task RegisteredCallInvoker_TakesPrecedence()
    {
        var callInvoker = new UnusedCallInvoker();
        var services = new ServiceCollection();
        services.AddSingleton<CallInvoker>(callInvoker);

        // GAX rejects a CallInvoker combined with an endpoint or credentials.
        var transport = Transport(endpoint: null, insecureCredentials: false);
        var builder = await BuildPublisherAdmin(transport, services.BuildServiceProvider(), CancellationToken.None).ConfigureAwait(false);

        Assert.That(builder.CallInvoker, Is.SameAs(callInvoker));
    }

    [Test]
    public async Task WithServiceProvider_ChecksForRegisteredGrpcAdapter()
    {
        var recorder = new RecordingServiceProvider();
        var factory = new PubSubClientFactory(Transport(), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Contains.Item(typeof(IEnumerable<GrpcAdapter>)));
    }

    [Test]
    public async Task WithoutRegisteredGrpcAdapter_GrpcLogsFlowThroughServiceProvider()
    {
        var logCapture = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddProvider(logCapture).SetMinimumLevel(LogLevel.Debug));
        var factory = new PubSubClientFactory(Transport(LoggingEndpoint), services.BuildServiceProvider());

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(logCapture.Categories, Contains.Item("Grpc.Net.Client.GrpcChannel"));
    }

    [Test]
    public async Task RegisteredGrpcNetClientAdapter_GrpcLogsFlowThroughServiceProvider()
    {
        var logCapture = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddProvider(logCapture).SetMinimumLevel(LogLevel.Debug));
        services.AddGrpcNetClientAdapter();
        var factory = new PubSubClientFactory(Transport(LoggingEndpoint), services.BuildServiceProvider());

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(logCapture.Categories, Contains.Item("Grpc.Net.Client.GrpcChannel"));
    }

    [Test]
    public async Task RegisteredRestAdapterOnly_DoesNotDisableGrpcLogging()
    {
        var logCapture = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(builder => builder.AddProvider(logCapture).SetMinimumLevel(LogLevel.Debug));
        services.AddRestGrpcAdapter();
        var factory = new PubSubClientFactory(Transport(LoggingEndpoint), services.BuildServiceProvider());

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(logCapture.Categories, Contains.Item("Grpc.Net.Client.GrpcChannel"));
    }

    [Test]
    public async Task RegisteredGrpcNetClientAdapter_AppliesOptions()
    {
        var optionsApplied = false;
        var services = new ServiceCollection();
        services.AddGrpcNetClientAdapter((_, options) =>
        {
            optionsApplied = true;
            options.MaxReceiveMessageSize = 16 * 1024 * 1024;
        });
        var factory = new PubSubClientFactory(Transport(), services.BuildServiceProvider());

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(optionsApplied, Is.True);
    }

    [Test]
    public async Task RegisteredGrpcCoreAdapter_IsNotReplaced()
    {
        var services = new ServiceCollection();
        services.AddGrpcCoreAdapter();
        var factory = new PubSubClientFactory(Transport(), services.BuildServiceProvider());

        // The test project does not reference Grpc.Core, so GAX fails only when it uses GrpcCoreAdapter.
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => factory.GetPublisherAdminAsync(CancellationToken.None)).ConfigureAwait(false);

        Assert.That(exception!.Message, Does.Contain("Grpc.Core"));
    }

    [Test]
    public async Task AdminClients_AreBuiltOncePerFactory()
    {
        var publisherBuilds = 0;
        var subscriberBuilds = 0;
        var transport = Transport();
        transport.CustomizePublisherServiceApiClient = builder =>
        {
            Interlocked.Increment(ref publisherBuilds);
            UseInsecureCredentials(builder);
        };
        transport.CustomizeSubscriberServiceApiClient = builder =>
        {
            Interlocked.Increment(ref subscriberBuilds);
            UseInsecureCredentials(builder);
        };
        var factory = new PubSubClientFactory(transport, serviceProvider: null);

        var publishers = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => factory.GetPublisherAdminAsync(CancellationToken.None))).ConfigureAwait(false);
        var subscribers = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => factory.GetSubscriberAdminAsync(CancellationToken.None))).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(publisherBuilds, Is.EqualTo(1));
            Assert.That(subscriberBuilds, Is.EqualTo(1));
            Assert.That(publishers.Distinct().Count(), Is.EqualTo(1));
            Assert.That(subscribers.Distinct().Count(), Is.EqualTo(1));
        });
    }

    [Test]
    public async Task CanceledCaller_DoesNotPreventLaterCallers()
    {
        var builds = 0;
        using var buildStarted = new SemaphoreSlim(0);
        using var releaseBuild = new SemaphoreSlim(0);
        var transport = Transport();
        transport.CustomizePublisherServiceApiClient = builder =>
        {
            Interlocked.Increment(ref builds);
            buildStarted.Release();
            releaseBuild.Wait();
            UseInsecureCredentials(builder);
        };
        var factory = new PubSubClientFactory(transport, serviceProvider: null);

        using var cancellation = new CancellationTokenSource();
        var canceledCaller = factory.GetPublisherAdminAsync(cancellation.Token);
        await buildStarted.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        await cancellation.CancelAsync().ConfigureAwait(false);

        await Assert.ThrowsAsync<TaskCanceledException>(() => canceledCaller).ConfigureAwait(false);

        releaseBuild.Release();
        var client = await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(client, Is.Not.Null);
        Assert.That(builds, Is.EqualTo(1));
    }

    [Test]
    public async Task FailedAdminBuild_IsRetriedOnNextCall()
    {
        var builds = 0;
        var transport = Transport();
        transport.CustomizePublisherServiceApiClient = builder =>
        {
            if (Interlocked.Increment(ref builds) == 1)
            {
                throw new InvalidOperationException("Simulated transient failure.");
            }

            UseInsecureCredentials(builder);
        };
        var factory = new PubSubClientFactory(transport, serviceProvider: null);

        await Assert.ThrowsAsync<InvalidOperationException>(() => factory.GetPublisherAdminAsync(CancellationToken.None)).ConfigureAwait(false);
        var client = await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(client, Is.Not.Null);
        Assert.That(builds, Is.EqualTo(2));
    }

    [Test]
    public async Task Shutdown_ReleasesOwnedAdminChannels()
    {
        var factory = new PubSubClientFactory(Transport(), serviceProvider: null);
        var admin = await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        await factory.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);

        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            admin.GetTopicAsync(TopicName.FromProjectTopic("project", "topic"))).ConfigureAwait(false);
    }

    [Test]
    public async Task GetAdminClientAfterShutdown_ThrowsObjectDisposedException()
    {
        var factory = new PubSubClientFactory(Transport(), serviceProvider: null);
        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);
        await factory.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.Throws<ObjectDisposedException>(() => factory.GetPublisherAdminAsync(CancellationToken.None));
        Assert.Throws<ObjectDisposedException>(() => factory.GetSubscriberAdminAsync(CancellationToken.None));
    }

    [Test]
    public async Task Shutdown_WaitsForInFlightAdminBuildAndReleasesItsChannel()
    {
        using var buildStarted = new SemaphoreSlim(0);
        using var releaseBuild = new SemaphoreSlim(0);
        var transport = Transport();
        transport.CustomizePublisherServiceApiClient = builder =>
        {
            buildStarted.Release();
            releaseBuild.Wait();
            UseInsecureCredentials(builder);
        };
        var factory = new PubSubClientFactory(transport, serviceProvider: null);

        var build = factory.GetPublisherAdminAsync(CancellationToken.None);
        await buildStarted.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        var shutdown = factory.ShutdownAsync(CancellationToken.None);

        Assert.That(shutdown.IsCompleted, Is.False);
        releaseBuild.Release();
        var admin = await build.ConfigureAwait(false);
        await shutdown.ConfigureAwait(false);

        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            admin.GetTopicAsync(TopicName.FromProjectTopic("project", "topic"))).ConfigureAwait(false);
    }

    // gRPC logs a GrpcChannel diagnostic when the address has a path, so channel construction alone produces a log entry.
    const string LoggingEndpoint = "http://example.invalid/withpath";

    // ProductionOnly keeps tests independent of PUBSUB_EMULATOR_HOST. Insecure credentials avoid an ADC lookup.
    static GooglePubSubTransport Transport(string? endpoint = "localhost:1", bool insecureCredentials = true)
    {
        var transport = new GooglePubSubTransport
        {
            EmulatorDetection = EmulatorDetection.ProductionOnly,
            Endpoint = endpoint
        };

        if (insecureCredentials)
        {
            transport.CustomizePublisherServiceApiClient = UseInsecureCredentials;
            transport.CustomizeSubscriberServiceApiClient = UseInsecureCredentials;
            transport.CustomizePublisherClient = UseInsecureCredentials;
            transport.CustomizeSubscriberClient = UseInsecureCredentials;
        }

        return transport;
    }

    static void UseInsecureCredentials<TClient>(ClientBuilderBase<TClient> builder) where TClient : class =>
        builder.ChannelCredentials = ChannelCredentials.Insecure;

    static async Task<PublisherServiceApiClientBuilder> BuildPublisherAdmin(GooglePubSubTransport transport, IServiceProvider? serviceProvider, CancellationToken cancellationToken)
    {
        PublisherServiceApiClientBuilder? captured = null;
        var configure = transport.CustomizePublisherServiceApiClient;
        transport.CustomizePublisherServiceApiClient = builder =>
        {
            configure?.Invoke(builder);
            captured = builder;
        };

        var factory = new PubSubClientFactory(transport, serviceProvider);
        await factory.GetPublisherAdminAsync(cancellationToken).ConfigureAwait(false);

        return captured ?? throw new InvalidOperationException("The builder callback was not invoked.");
    }

    sealed class RecordingServiceProvider : IServiceProvider
    {
        public List<Type> RequestedTypes { get; } = [];

        public object? GetService(Type serviceType)
        {
            RequestedTypes.Add(serviceType);
            return null;
        }
    }

    sealed class DelegatingRecordingServiceProvider(IServiceProvider inner) : IServiceProvider
    {
        public List<Type> RequestedTypes { get; } = [];

        public object? GetService(Type serviceType)
        {
            RequestedTypes.Add(serviceType);
            return inner.GetService(serviceType);
        }
    }

    sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public ConcurrentBag<string> Categories { get; } = [];

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(categoryName, Categories);

        public void Dispose()
        {
        }

        sealed class CapturingLogger(string category, ConcurrentBag<string> categories) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter) => categories.Add(category);
        }
    }

    sealed class UnusedCallInvoker : CallInvoker
    {
        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();
    }
}