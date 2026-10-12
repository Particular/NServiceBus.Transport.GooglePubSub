namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using global::Transport.GooglePubSub;
    using Google.Api.Gax;
    using Google.Cloud.PubSub.V1;
    using Grpc.Core;
    using NUnit.Framework;

    [TestFixture]
    public class PubSubClientFactoryTests
    {
        [Test]
        public void Constructor_WithNullServiceProvider_DoesNotThrow()
        {
            var transport = new GooglePubSubTransport();

            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(transport, serviceProvider: null));
        }

        [Test]
        public void Constructor_WithServiceProvider_DoesNotThrow()
        {
            var transport = new GooglePubSubTransport();

            Assert.DoesNotThrow(() => _ = new PubSubClientFactory(transport, new NullServiceProvider()));
        }

        [Test]
        public async Task PublisherAdminCallback_IsAppliedDuringBuild()
        {
            PublisherServiceApiClientBuilder? captured = null;
            var transport = ProductionTransport();
            transport.CustomizePublisherServiceApiClient = builder =>
            {
                captured = builder;
                builder.ChannelCredentials = ChannelCredentials.Insecure;
            };

            var factory = new PubSubClientFactory(transport, serviceProvider: null);
            await factory.CreatePublisherAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(captured, Is.Not.Null);
            Assert.That(captured.Endpoint, Is.EqualTo(transport.Endpoint));
            Assert.That(captured.EmulatorDetection, Is.EqualTo(transport.EmulatorDetection));
        }

        [Test]
        public async Task SubscriberAdminCallback_IsAppliedDuringBuild()
        {
            SubscriberServiceApiClientBuilder? captured = null;
            var transport = ProductionTransport();
            transport.CustomizeSubscriberServiceApiClient = builder =>
            {
                captured = builder;
                builder.ChannelCredentials = ChannelCredentials.Insecure;
            };

            var factory = new PubSubClientFactory(transport, serviceProvider: null);
            await factory.CreateSubscriberAdminAsync(CancellationToken.None).ConfigureAwait(false);

            Assert.That(captured, Is.Not.Null);
            Assert.That(captured.Endpoint, Is.EqualTo(transport.Endpoint));
            Assert.That(captured.EmulatorDetection, Is.EqualTo(transport.EmulatorDetection));
        }

        [Test]
        public async Task PublisherCallback_CannotReplaceTransportOwnedSettings()
        {
            PublisherClientBuilder? captured = null;
            var expectedTopic = TopicName.FromProjectTopic("project", "expected");
            var transport = ProductionTransport();
            transport.MaxOutstandingMessages = 10;
            transport.MaxOutstandingBytes = 20;
            transport.PublishDelay = TimeSpan.FromMilliseconds(30);
            transport.CustomizePublisherClient = builder =>
            {
                captured = builder;
                builder.ChannelCredentials = ChannelCredentials.Insecure;
                builder.TopicName = TopicName.FromProjectTopic("project", "callback");
            };

            var factory = new PubSubClientFactory(transport, serviceProvider: null);
            await factory.CreatePublisherClientAsync(expectedTopic, CancellationToken.None).ConfigureAwait(false);

            Assert.That(captured, Is.Not.Null);
            Assert.Multiple(() =>
            {
                Assert.That(captured.TopicName, Is.EqualTo(expectedTopic));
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
            var transport = ProductionTransport();
            transport.CustomizeSubscriberClient = builder =>
            {
                captured = builder;
                builder.ChannelCredentials = ChannelCredentials.Insecure;
                builder.SubscriptionName = SubscriptionName.FromProjectSubscription("project", "callback");
            };

            var factory = new PubSubClientFactory(transport, serviceProvider: null);
            await factory.CreateSubscriberClientAsync(expectedSubscription, CancellationToken.None).ConfigureAwait(false);

            Assert.That(captured, Is.Not.Null);
            Assert.That(captured.SubscriptionName, Is.EqualTo(expectedSubscription));
        }

        static GooglePubSubTransport ProductionTransport() => new()
        {
            EmulatorDetection = EmulatorDetection.ProductionOnly,
            Endpoint = "localhost:1"
        };

        sealed class NullServiceProvider : IServiceProvider
        {
            public object? GetService(Type serviceType) => null;
        }
    }
}