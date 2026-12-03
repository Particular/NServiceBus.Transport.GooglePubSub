namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

[TestFixture]
public class PubSubClientFactoryTests
{
    [Test]
    public async Task PublisherClient_UsesRequestedTopic()
    {
        var topic = TopicName.FromProjectTopic("project", "topic");
        var factory = new PubSubClientFactory(Transport(), ServicesWithInsecureCredentials());

        var client = await factory.CreatePublisherClientAsync(topic, CancellationToken.None).ConfigureAwait(false);

        Assert.That(client.TopicName, Is.EqualTo(topic));
        await client.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);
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
        var factory = new PubSubClientFactory(Transport(), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Contains.Item(typeof(GoogleCredential)));
    }

    [Test]
    public async Task ChannelCredentials_RegisteredInDi_AreResolved()
    {
        var recorder = new DelegatingRecordingServiceProvider(ServicesWithInsecureCredentials());
        var factory = new PubSubClientFactory(Transport(), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Contains.Item(typeof(ChannelCredentials)));
    }

    [Test]
    public async Task RegisteredGrpcChannelOptions_AreResolved()
    {
        var services = new ServiceCollection();
        services.AddSingleton(ChannelCredentials.Insecure);
        services.AddSingleton(GrpcChannelOptions.Empty.WithMaxReceiveMessageSize(10));
        var recorder = new DelegatingRecordingServiceProvider(services.BuildServiceProvider());
        var factory = new PubSubClientFactory(Transport(), recorder);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(recorder.RequestedTypes, Contains.Item(typeof(GrpcChannelOptions)));
    }

    [Test]
    public async Task RegisteredCallInvoker_TakesPrecedence()
    {
        var callInvoker = new UnusedCallInvoker();
        var services = new ServiceCollection();
        services.AddSingleton<CallInvoker>(callInvoker);
        var factory = new PubSubClientFactory(Transport(serviceEndpoint: null), services.BuildServiceProvider());

        var client = await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(async () => await client.GetTopicAsync(TopicName.FromProjectTopic("project", "topic")).ConfigureAwait(false),
            Throws.TypeOf<NotSupportedException>());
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
        services.AddSingleton(ChannelCredentials.Insecure);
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
        services.AddSingleton(ChannelCredentials.Insecure);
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
        services.AddSingleton(ChannelCredentials.Insecure);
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
        services.AddSingleton(ChannelCredentials.Insecure);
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
        services.AddSingleton(ChannelCredentials.Insecure);
        services.AddGrpcCoreAdapter();
        var factory = new PubSubClientFactory(Transport(), services.BuildServiceProvider());

        // The test project does not reference Grpc.Core, so GAX fails only when it uses GrpcCoreAdapter.
        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => factory.GetPublisherAdminAsync(CancellationToken.None)).ConfigureAwait(false);

        Assert.That(exception!.Message, Does.Contain("Grpc.Core"));
    }

    [Test]
    public async Task AdminClients_AreBuiltOncePerFactory()
    {
        var provider = new CountingCredentialServiceProvider();
        var factory = new PubSubClientFactory(Transport(), provider);

        var publishers = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => factory.GetPublisherAdminAsync(CancellationToken.None))).ConfigureAwait(false);
        var subscribers = await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => factory.GetSubscriberAdminAsync(CancellationToken.None))).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(provider.Resolutions, Is.EqualTo(2));
            Assert.That(publishers.Distinct().Count(), Is.EqualTo(1));
            Assert.That(subscribers.Distinct().Count(), Is.EqualTo(1));
        });
    }

    [Test]
    public async Task AdminBuild_StartsOutsideCacheLockWithoutThreadPoolScheduling()
    {
        var callingThread = Environment.CurrentManagedThreadId;
        var provider = new RecordingThreadCredentialServiceProvider();
        var factory = new PubSubClientFactory(Transport(), provider);

        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(provider.ResolutionThread, Is.EqualTo(callingThread));
    }

    [Test]
    public async Task CanceledCaller_DoesNotPreventLaterCallers()
    {
        using var provider = new BlockingCredentialServiceProvider();
        var factory = new PubSubClientFactory(Transport(), provider);

        var build = Task.Run(() => factory.GetPublisherAdminAsync(CancellationToken.None), CancellationToken.None);
        await provider.ResolutionStarted.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        using var cancellation = new CancellationTokenSource();
        await cancellation.CancelAsync().ConfigureAwait(false);

        await Assert.ThrowsAsync<TaskCanceledException>(() => factory.GetPublisherAdminAsync(cancellation.Token)).ConfigureAwait(false);

        provider.ReleaseResolution();
        var client = await build.ConfigureAwait(false);

        Assert.That(client, Is.Not.Null);
        Assert.That(provider.Resolutions, Is.EqualTo(1));
    }

    [Test]
    public async Task FailedAdminBuild_IsRetriedOnNextCall()
    {
        var provider = new FailingOnceCredentialServiceProvider();
        var factory = new PubSubClientFactory(Transport(), provider);

        await Assert.ThrowsAsync<InvalidOperationException>(() => factory.GetPublisherAdminAsync(CancellationToken.None)).ConfigureAwait(false);
        var client = await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.That(client, Is.Not.Null);
        Assert.That(provider.Resolutions, Is.EqualTo(2));
    }

    [Test]
    public async Task Shutdown_ReleasesOwnedAdminChannels()
    {
        var factory = new PubSubClientFactory(Transport(), ServicesWithInsecureCredentials());
        var admin = await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

        await factory.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);

        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            admin.GetTopicAsync(TopicName.FromProjectTopic("project", "topic"))).ConfigureAwait(false);
    }

    [Test]
    public async Task GetAdminClientAfterShutdown_ThrowsObjectDisposedException()
    {
        var factory = new PubSubClientFactory(Transport(), ServicesWithInsecureCredentials());
        await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);
        await factory.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);

        Assert.Throws<ObjectDisposedException>(() => factory.GetPublisherAdminAsync(CancellationToken.None));
        Assert.Throws<ObjectDisposedException>(() => factory.GetSubscriberAdminAsync(CancellationToken.None));
    }

    [Test]
    public async Task Shutdown_WaitsForInFlightAdminBuildAndReleasesItsChannel()
    {
        using var provider = new BlockingCredentialServiceProvider();
        var factory = new PubSubClientFactory(Transport(), provider);

        var build = Task.Run(() => factory.GetPublisherAdminAsync(CancellationToken.None), CancellationToken.None);
        await provider.ResolutionStarted.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        var shutdown = factory.ShutdownAsync(CancellationToken.None);

        Assert.That(shutdown.IsCompleted, Is.False);
        provider.ReleaseResolution();
        var admin = await build.ConfigureAwait(false);
        await shutdown.ConfigureAwait(false);

        await Assert.ThrowsAsync<ObjectDisposedException>(() =>
            admin.GetTopicAsync(TopicName.FromProjectTopic("project", "topic"))).ConfigureAwait(false);
    }

    [Test]
    public async Task PublisherClient_CreatedAfterOptionsMutation_UsesCapturedSettings()
    {
        var options = new GooglePubSubTransportOptions
        {
            ProjectId = "project",
            EmulatorDetection = EmulatorDetection.ProductionOnly,
            PublishBatchMaxMessages = 1,
            PublishBatchMaxBytes = 1024,
            PublishBatchDelay = TimeSpan.FromMilliseconds(25)
        };
        var transport = new GooglePubSubTransport(options);
        var services = new ServiceCollection();
        services.AddSingleton<CallInvoker>(new UnusedCallInvoker());
        using var provider = services.BuildServiceProvider();
        var factory = new PubSubClientFactory(await transport.CreateSettings().ConfigureAwait(false), provider);

        var firstTopic = TopicName.FromProjectTopic("project", "first-topic");
        var first = await factory.CreatePublisherClientAsync(firstTopic).ConfigureAwait(false);
        try
        {
            options.ServiceEndpoint = "localhost:1";
            options.EmulatorDetection = EmulatorDetection.EmulatorOnly;
            options.PublishBatchMaxMessages = 2;
            options.PublishBatchMaxBytes = 2048;
            options.PublishBatchDelay = TimeSpan.FromSeconds(2);

            var secondTopic = TopicName.FromProjectTopic("project", "second-topic");
            var second = await factory.CreatePublisherClientAsync(secondTopic).ConfigureAwait(false);
            try
            {
                Assert.Multiple(() =>
                {
                    Assert.That(first.TopicName, Is.EqualTo(firstTopic));
                    Assert.That(second.TopicName, Is.EqualTo(secondTopic));
                });
            }
            finally
            {
                await second.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        finally
        {
            await first.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    [TestCase(EmulatorDetection.ProductionOnly, "localhost:8085", null, "PUBSUB_EMULATOR_HOST")]
    [TestCase(EmulatorDetection.EmulatorOnly, null, null, "PUBSUB_EMULATOR_HOST")]
    [TestCase(EmulatorDetection.EmulatorOnly, "localhost:8085", "localhost:1", "Endpoint")]
    public void GetPublisherAdminAsync_EmulatorDetectionContradictsEnvironmentOrEndpoint_Throws(
        EmulatorDetection emulatorDetection, string? emulatorHost, string? serviceEndpoint, string namedInMessage)
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", emulatorHost);
        try
        {
            var settings = new GooglePubSubTransportSettings(new GooglePubSubTransportOptions
            {
                EmulatorDetection = emulatorDetection,
                ServiceEndpoint = serviceEndpoint
            }, "project");
            using var provider = new ServiceCollection().BuildServiceProvider();
            var factory = new PubSubClientFactory(settings, provider);

            Assert.That(async () => await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false),
                Throws.InvalidOperationException.With.Message.Contains(namedInMessage));
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }

    [TestCase(typeof(ChannelCredentials), "ChannelCredentials is set")]
    [TestCase(typeof(ICredential), "Credential is set")]
    [TestCase(typeof(GoogleCredential), "GoogleCredential is set")]
    public void GetPublisherAdminAsync_EmulatorOnlyWithRegisteredCredential_Throws(Type credentialType, string messageStart)
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", "localhost:8085");
        try
        {
            var settings = new GooglePubSubTransportSettings(new GooglePubSubTransportOptions
            {
                EmulatorDetection = EmulatorDetection.EmulatorOnly
            }, "project");
            object credential = credentialType == typeof(ChannelCredentials)
                ? ChannelCredentials.Insecure
                : GoogleCredential.FromAccessToken("test-token");
            var services = new ServiceCollection();
            services.AddSingleton(credentialType, credential);
            using var provider = services.BuildServiceProvider();
            var factory = new PubSubClientFactory(settings, provider);

            Assert.That(async () => await factory.GetPublisherAdminAsync(CancellationToken.None).ConfigureAwait(false),
                Throws.InvalidOperationException.With.Message.StartsWith(messageStart));
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }

    // gRPC logs a GrpcChannel diagnostic when the address has a path, so channel construction alone produces a log entry.
    const string LoggingEndpoint = "http://example.invalid/withpath";

    // A single message never reaches a 50-message or 500,000-byte threshold on its own, so each case
    // relies on the client's default flush timer to fire - which only happens when BuildBatchingSettings
    // fills in the thresholds it was not asked to change.
    [TestCase(null, null, null)]
    [TestCase(50L, null, null)]
    [TestCase(null, 500_000L, null)]
    [TestCase(null, null, 25)]
    public async Task CreatePublisherClientAsync_PublishesPromptly_RegardlessOfWhichBatchingOptionIsSet(
        long? publishBatchMaxMessages, long? publishBatchMaxBytes, int? publishBatchDelayMilliseconds)
    {
        var settings = new GooglePubSubTransportSettings(new GooglePubSubTransportOptions
        {
            EmulatorDetection = EmulatorDetection.ProductionOnly,
            PublishBatchMaxMessages = publishBatchMaxMessages,
            PublishBatchMaxBytes = publishBatchMaxBytes,
            PublishBatchDelay = publishBatchDelayMilliseconds is { } ms ? TimeSpan.FromMilliseconds(ms) : null
        }, "project");
        var services = new ServiceCollection();
        CallInvoker invoker = new RespondingCallInvoker();
        services.AddSingleton(invoker);
        using var provider = services.BuildServiceProvider();
        var factory = new PubSubClientFactory(settings, provider);

        var publisher = await factory.CreatePublisherClientAsync(TopicName.FromProjectTopic("project", "topic")).ConfigureAwait(false);
        try
        {
            var publish = publisher.PublishAsync(new PubsubMessage { Data = ByteString.CopyFromUtf8("x") });
            var completed = await Task.WhenAny(publish, Task.Delay(TimeSpan.FromSeconds(2))).ConfigureAwait(false);

            Assert.That(completed, Is.SameAs(publish),
                "The publish did not complete promptly - a batching option left another threshold at the API maximum, or the flush timer disabled.");
            await publish.ConfigureAwait(false);
        }
        finally
        {
            await publisher.ShutdownAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    static GooglePubSubTransportSettings Transport(string? serviceEndpoint = "localhost:1") =>
        new(new GooglePubSubTransportOptions
        {
            EmulatorDetection = EmulatorDetection.ProductionOnly,
            ServiceEndpoint = serviceEndpoint
        }, "project");

    static IServiceProvider ServicesWithInsecureCredentials()
    {
        var services = new ServiceCollection();
        services.AddSingleton(ChannelCredentials.Insecure);
        return services.BuildServiceProvider();
    }

    sealed class RecordingServiceProvider : IServiceProvider
    {
        public List<Type> RequestedTypes { get; } = [];

        public object? GetService(Type serviceType)
        {
            RequestedTypes.Add(serviceType);
            if (serviceType == typeof(ChannelCredentials))
            {
                return ChannelCredentials.Insecure;
            }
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

    sealed class CountingCredentialServiceProvider : IServiceProvider
    {
        public int Resolutions;

        public object? GetService(Type serviceType)
        {
            if (serviceType == typeof(ChannelCredentials))
            {
                Interlocked.Increment(ref Resolutions);
                return ChannelCredentials.Insecure;
            }
            return null;
        }
    }

    sealed class RecordingThreadCredentialServiceProvider : IServiceProvider
    {
        public int ResolutionThread { get; private set; }

        public object? GetService(Type serviceType)
        {
            if (serviceType == typeof(ChannelCredentials))
            {
                ResolutionThread = Environment.CurrentManagedThreadId;
                return ChannelCredentials.Insecure;
            }
            return null;
        }
    }

    sealed class FailingOnceCredentialServiceProvider : IServiceProvider
    {
        public int Resolutions;

        public object? GetService(Type serviceType)
        {
            if (serviceType != typeof(ChannelCredentials))
            {
                return null;
            }

            if (Interlocked.Increment(ref Resolutions) == 1)
            {
                throw new InvalidOperationException("Simulated transient failure.");
            }

            return ChannelCredentials.Insecure;
        }
    }

    sealed class BlockingCredentialServiceProvider : IServiceProvider, IDisposable
    {
        readonly SemaphoreSlim release = new(0);

        public SemaphoreSlim ResolutionStarted { get; } = new(0);
        public int Resolutions;

        public object? GetService(Type serviceType)
        {
            if (serviceType != typeof(ChannelCredentials))
            {
                return null;
            }

            Interlocked.Increment(ref Resolutions);
            ResolutionStarted.Release();
            release.Wait();
            return ChannelCredentials.Insecure;
        }

        public void ReleaseResolution() => release.Release();

        public void Dispose()
        {
            ResolutionStarted.Dispose();
            release.Dispose();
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

    // Answers only a Publish call, immediately, as PublisherClient's flush timer makes it.
    sealed class RespondingCallInvoker : CallInvoker
    {
        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            request is PublishRequest publish
                ? new AsyncUnaryCall<TResponse>(
                    Task.FromResult((TResponse)(object)new PublishResponse { MessageIds = { publish.Messages.Select((_, index) => index.ToString(CultureInfo.InvariantCulture)) } }),
                    Task.FromResult(new Metadata()), () => Status.DefaultSuccess, () => [], () => { })
                : throw new NotSupportedException(request.GetType().Name);

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();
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