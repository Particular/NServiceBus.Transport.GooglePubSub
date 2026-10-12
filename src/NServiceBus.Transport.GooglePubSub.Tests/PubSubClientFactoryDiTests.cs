namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using System;
    using System.Collections.Concurrent;
    using System.Collections.Generic;
    using System.Threading;
    using System.Threading.Tasks;
    using global::Transport.GooglePubSub;
    using Google.Api.Gax;
    using Google.Api.Gax.Grpc;
    using Google.Apis.Auth.OAuth2;
    using Grpc.Core;
    using Microsoft.Extensions.DependencyInjection;
    using Microsoft.Extensions.Logging;
    using NUnit.Framework;

    [TestFixture]
    public class PubSubClientFactoryDiTests
    {
        static GooglePubSubTransport ProductionTransport(bool configureCredentials = true, string endpoint = "localhost:1")
        {
            var transport = new GooglePubSubTransport
            {
                EmulatorDetection = EmulatorDetection.ProductionOnly,
                Endpoint = endpoint
            };
            if (configureCredentials)
            {
                transport.CustomizePublisherServiceApiClient = builder => builder.ChannelCredentials = ChannelCredentials.Insecure;
            }
            return transport;
        }

        [Test]
        public async Task WithServiceProvider_QueriesForGrpcAdapterToEnsureLogging()
        {
            var recorder = new RecordingServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), recorder);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(recorder.RequestedTypes, Contains.Item(typeof(IEnumerable<GrpcAdapter>)),
                "Factory should query DI for IEnumerable<GrpcAdapter> to determine whether to auto-wire gRPC channel logging.");
        }

        [Test]
        public async Task WithServiceProvider_GaxQueriesItForLogger()
        {
            var recorder = new RecordingServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), recorder);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            static bool IsLoggerType(Type? t) =>
                t is { IsGenericType: true } && t.GetGenericTypeDefinition() == typeof(ILogger<>);
            Assert.That(recorder.RequestedTypes, Has.Some.Matches<Type>(IsLoggerType),
                "GAX should query DI for ILogger<T> when a service provider is available.");
        }

        [Test]
        public async Task WithNullServiceProvider_GaxDoesNotQueryServiceProvider()
        {
            var recorder = new RecordingServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), serviceProvider: null);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(recorder.RequestedTypes, Is.Empty,
                "With no service provider, GAX must not query any DI container.");
        }

        [Test]
        public async Task GoogleCredential_RegisteredInDi_IsQueriedDuringBuild()
        {
            var services = new ServiceCollection();
            services.AddGrpcNetClientAdapter();
            services.AddSingleton(GoogleCredential.FromAccessToken("test-token"));

            var recorder = new DelegatingRecordingServiceProvider(services.BuildServiceProvider());
            var factory = new PubSubClientFactory(ProductionTransport(configureCredentials: false), recorder);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(recorder.RequestedTypes, Contains.Item(typeof(GoogleCredential)),
                "GAX should query DI for GoogleCredential when it is registered and a gRPC adapter is available.");
        }

        [Test]
        public async Task ChannelCredentials_RegisteredInDi_AreQueriedDuringBuild()
        {
            var services = new ServiceCollection();
            services.AddSingleton(ChannelCredentials.Insecure);

            var recorder = new DelegatingRecordingServiceProvider(services.BuildServiceProvider());
            var factory = new PubSubClientFactory(ProductionTransport(configureCredentials: false), recorder);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(recorder.RequestedTypes, Contains.Item(typeof(ChannelCredentials)));
        }

        [Test]
        public async Task WithoutRegisteredGrpcAdapter_GrpcLogsFlowThroughServiceProvider()
        {
            var logCapture = new CapturingLoggerProvider();
            var services = new ServiceCollection();
            services.AddLogging(builder => builder.AddProvider(logCapture).SetMinimumLevel(LogLevel.Debug));

            var serviceProvider = services.BuildServiceProvider();
            var transport = ProductionTransport(endpoint: "http://example.invalid/withpath");
            var factory = new PubSubClientFactory(transport, serviceProvider);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(logCapture.Categories, Contains.Item("Grpc.Net.Client.GrpcChannel"));
        }

        [Test]
        public async Task RegisteredGrpcNetClientAdapter_GrpcLogsFlowThroughServiceProvider()
        {
            var logCapture = new CapturingLoggerProvider();
            var services = new ServiceCollection();
            services.AddLogging(builder => builder.AddProvider(logCapture).SetMinimumLevel(LogLevel.Debug));
            services.AddGrpcNetClientAdapter();

            var serviceProvider = services.BuildServiceProvider();
            var transport = ProductionTransport(endpoint: "http://example.invalid/withpath");
            var factory = new PubSubClientFactory(transport, serviceProvider);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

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

            var serviceProvider = services.BuildServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), serviceProvider);

            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(optionsApplied, Is.True);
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
    }
}