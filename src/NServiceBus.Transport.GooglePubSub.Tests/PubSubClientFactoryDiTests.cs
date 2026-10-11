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

    /// <summary>
    /// Verifies that <see cref="PubSubClientFactory"/> correctly delegates to
    /// <see cref="ClientBuilderBase{TClient}.BuildAsync(IServiceProvider, CancellationToken)"/>
    /// so that DI-registered credentials and gRPC adapters are picked up by GAX.
    ///
    /// GAX resolves from DI in this order:
    ///   1. <see cref="GrpcAdapter"/> — first registered adapter supporting the service.
    ///   2. Credentials: <see cref="ChannelCredentials"/> → <see cref="ICredential"/> →
    ///      <see cref="GoogleCredential"/>.
    ///
    /// These tests use a <see cref="RecordingServiceProvider"/> to verify the service provider
    /// is queried during build. The build itself fails (no live endpoint) but the DI queries
    /// happen before any network connection is attempted. End-to-end verification lives in
    /// TransportTests and requires the Pub/Sub emulator.
    /// </summary>
    [TestFixture]
    public class PubSubClientFactoryDiTests
    {
        // Use ProductionOnly so GAX doesn't try to connect to the emulator when
        // PUBSUB_EMULATOR_HOST happens to be set in the test environment.
        static GooglePubSubTransport ProductionTransport() => new()
        {
            EmulatorDetection = EmulatorDetection.ProductionOnly
        };

        [Test]
        public async Task WithServiceProvider_QueriesForGrpcAdapterToEnsureLogging()
        {
            var recorder = new RecordingServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), recorder);

            await IgnoringBuildFailure(ct => factory.CreatePublisherAdminAsync(ct), CancellationToken.None).ConfigureAwait(false);

            // The factory checks IEnumerable<GrpcAdapter> to decide whether to wire ServiceProvider
            // into the default adapter for gRPC channel logging. When none is registered, it sets
            // the adapter itself rather than leaving it to GAX's Configure(IServiceProvider).
            Assert.That(recorder.RequestedTypes, Contains.Item(typeof(IEnumerable<GrpcAdapter>)),
                "Factory should query DI for IEnumerable<GrpcAdapter> to determine whether to auto-wire gRPC channel logging.");
        }

        [Test]
        public async Task WithServiceProvider_GaxQueriesItForLogger()
        {
            var recorder = new RecordingServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), recorder);

            await IgnoringBuildFailure(ct => factory.CreatePublisherAdminAsync(ct), CancellationToken.None).ConfigureAwait(false);

            // GAX requests an ILogger<T> from DI so it integrates with the host's logging pipeline.
            static bool IsLoggerType(Type? t) =>
                t is { IsGenericType: true } && t.GetGenericTypeDefinition() == typeof(Microsoft.Extensions.Logging.ILogger<>);
            Assert.That(recorder.RequestedTypes, Has.Some.Matches<Type>(IsLoggerType),
                "GAX should query DI for ILogger<T> when a service provider is available.");
        }

        [Test]
        public async Task WithNullServiceProvider_GaxDoesNotQueryServiceProvider()
        {
            // Verifies the ADC path: no service provider → BuildAsync(ct) called → no DI queries.
            var recorder = new RecordingServiceProvider();
            var factory = new PubSubClientFactory(ProductionTransport(), serviceProvider: null);

            await IgnoringBuildFailure(ct => factory.CreatePublisherAdminAsync(ct), CancellationToken.None).ConfigureAwait(false);

            Assert.That(recorder.RequestedTypes, Is.Empty,
                "With no service provider, GAX must not query any DI container.");
        }

        [Test]
        public async Task GoogleCredential_RegisteredInDi_IsQueriedDuringBuild()
        {
            // GAX resolves credentials only after the adapter is resolved. Wrap a real service
            // provider (so the adapter lookup succeeds) in a recorder so we can observe that
            // GAX subsequently asks for the GoogleCredential.
            var services = new ServiceCollection();
            services.AddGrpcNetClientAdapter();
            services.AddSingleton(GoogleCredential.FromAccessToken("test-token"));

            var recorder = new DelegatingRecordingServiceProvider(services.BuildServiceProvider());
            var factory = new PubSubClientFactory(ProductionTransport(), recorder);

            await IgnoringBuildFailure(ct => factory.CreatePublisherAdminAsync(ct), CancellationToken.None).ConfigureAwait(false);

            // GAX walks ChannelCredentials → ICredential → GoogleCredential; with only
            // GoogleCredential registered the last query must appear in the recorded types.
            Assert.That(recorder.RequestedTypes, Contains.Item(typeof(GoogleCredential)),
                "GAX should query DI for GoogleCredential when it is registered and a gRPC adapter is available.");
        }

        [Test]
        public void ChannelCredentials_CanBeRegisteredInDi()
        {
            // Advanced scenario: pre-built channel credentials (e.g. mTLS, service mesh).
            // Takes precedence over ICredential and GoogleCredential in GAX resolution order.
            var services = new ServiceCollection();
            services.AddSingleton(ChannelCredentials.Insecure);

            var sp = services.BuildServiceProvider();
            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(ProductionTransport(), sp));
        }

        [Test]
        public void GrpcNetClientAdapter_CanBeRegisteredInDi()
        {
            // AddGrpcNetClientAdapter() sets GrpcChannelOptions.ServiceProvider so GrpcChannel
            // can resolve ILoggerFactory from the host. Its only effect is logging; credentials
            // are resolved independently and work whether or not this is registered.
            var services = new ServiceCollection();
            services.AddGrpcNetClientAdapter();

            var sp = services.BuildServiceProvider();
            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(ProductionTransport(), sp));
        }

        [Test]
        public void GrpcNetClientAdapterWithOptions_CanBeRegisteredInDi()
        {
            // Variant that lets the host configure GrpcChannelOptions, e.g. to add interceptors
            // or set MaxReceiveMessageSize without bypassing the rest of the GAX adapter setup.
            var services = new ServiceCollection();
            services.AddGrpcNetClientAdapter((_, opts) => opts.MaxReceiveMessageSize = 16 * 1024 * 1024);

            var sp = services.BuildServiceProvider();
            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(ProductionTransport(), sp));
        }

        // Runs the factory call and swallows any exception; we only care about DI interactions
        // that happen before GAX attempts a network connection.
        static async Task IgnoringBuildFailure(Func<CancellationToken, Task> action, CancellationToken cancellationToken)
        {
            try
            {
                await action(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                // expected — no live GCP endpoint in unit tests
            }
        }

        /// <summary>
        /// A service provider that returns <c>null</c> for every type but records every
        /// <see cref="GetService"/> call so tests can verify which types GAX requested from DI.
        /// </summary>
        sealed class RecordingServiceProvider : IServiceProvider
        {
            public List<Type> RequestedTypes { get; } = [];

            public object? GetService(Type serviceType)
            {
                RequestedTypes.Add(serviceType);
                return null;
            }
        }

        /// <summary>
        /// Delegates all resolutions to a real <see cref="IServiceProvider"/> while recording
        /// every type queried. Used when the adapter must resolve successfully so GAX can
        /// proceed to credential resolution.
        /// </summary>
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