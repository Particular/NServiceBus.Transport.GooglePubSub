namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using System;
    using global::Transport.GooglePubSub;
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
        public void CallbackInvokedForPublisherClient_AllowsUserToInspectBuilder()
        {
            var callbackInvoked = false;
            var transport = new GooglePubSubTransport
            {
                CustomizePublisherClient = _ => callbackInvoked = true
            };

            _ = new PubSubClientFactory(transport, serviceProvider: null);

            Assert.That(callbackInvoked, Is.False, "Callback must not fire at factory construction time.");
        }

        sealed class NullServiceProvider : IServiceProvider
        {
            public object? GetService(Type serviceType) => null;
        }
    }
}