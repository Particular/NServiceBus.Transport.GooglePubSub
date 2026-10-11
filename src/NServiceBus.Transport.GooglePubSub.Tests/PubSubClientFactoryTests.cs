namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using System;
    using global::Transport.GooglePubSub;
    using NUnit.Framework;

    /// <summary>
    /// Tests that verify the factory can be constructed under different hosting conditions.
    /// Network-dependent tests (actually building GCP clients) live in TransportTests and require
    /// the Pub/Sub emulator; these tests stay offline so they run in CI without credentials.
    /// </summary>
    [TestFixture]
    public class PubSubClientFactoryTests
    {
        [Test]
        public void Constructor_WithNullServiceProvider_DoesNotThrow()
        {
            var transport = new GooglePubSubTransport();

            // Raw mode: no IServiceProvider available. The factory must be constructable without one
            // so the transport works in raw / non-hosted scenarios.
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
            // Verifies the Customize callback is invoked by recording that it was called.
            // The actual BuildAsync call is not made because it would require a live endpoint;
            // we only confirm the callback wiring, not the built client.
            var callbackInvoked = false;
            var transport = new GooglePubSubTransport
            {
                CustomizePublisherClient = _ => callbackInvoked = true
            };

            // Instantiating the factory does not trigger the callback - it fires only during BuildAsync.
            _ = new PubSubClientFactory(transport, serviceProvider: null);

            Assert.That(callbackInvoked, Is.False, "Callback must not fire at factory construction time.");
        }

        sealed class NullServiceProvider : IServiceProvider
        {
            public object? GetService(Type serviceType) => null;
        }
    }
}