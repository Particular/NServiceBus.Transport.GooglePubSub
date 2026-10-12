namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using System;
    using System.Collections.Generic;
    using System.Threading;
    using System.Threading.Tasks;
    using global::Transport.GooglePubSub;
    using Google.Api.Gax;
    using Google.Api.Gax.Grpc;
    using Google.Apis.Auth.OAuth2;
    using Grpc.Core;
    using Microsoft.Extensions.DependencyInjection;
    using NUnit.Framework;

    [TestFixture]
    public class PubSubClientFactoryDiTests
    {
        static GooglePubSubTransport ProductionTransport(bool configureCredentials = true)
        {
            var transport = new GooglePubSubTransport
            {
                EmulatorDetection = EmulatorDetection.ProductionOnly,
                Endpoint = "localhost:1"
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
                t is { IsGenericType: true } && t.GetGenericTypeDefinition() == typeof(Microsoft.Extensions.Logging.ILogger<>);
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
        public void ChannelCredentials_CanBeRegisteredInDi()
        {
            var services = new ServiceCollection();
            services.AddSingleton(ChannelCredentials.Insecure);

            var sp = services.BuildServiceProvider();
            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(ProductionTransport(), sp));
        }

        [Test]
        public void GrpcNetClientAdapter_CanBeRegisteredInDi()
        {
            var services = new ServiceCollection();
            services.AddGrpcNetClientAdapter();

            var sp = services.BuildServiceProvider();
            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(ProductionTransport(), sp));
        }

        [Test]
        public void GrpcNetClientAdapterWithOptions_CanBeRegisteredInDi()
        {
            var services = new ServiceCollection();
            services.AddGrpcNetClientAdapter((_, opts) => opts.MaxReceiveMessageSize = 16 * 1024 * 1024);

            var sp = services.BuildServiceProvider();
            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(ProductionTransport(), sp));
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
    }
}