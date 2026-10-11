namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using System;
    using System.Collections.Generic;
    using global::Transport.GooglePubSub;
    using Google.Api.Gax;
    using Microsoft.Extensions.Configuration;
    using NUnit.Framework;

    /// <summary>
    /// Demonstrates and verifies the standard IConfiguration.Bind approach for configuring
    /// the transport from appsettings.json (or any other configuration source) without any
    /// transport-specific factory method.
    /// </summary>
    [TestFixture]
    public class GooglePubSubTransportBindTests
    {
        [Test]
        public void Bind_SetsAllScalarProperties()
        {
            var config = BuildConfig(new Dictionary<string, string?>
            {
                ["ProjectId"] = "my-project",
                ["ThrowOnMissingTopicWhenPublishing"] = "true",
                ["Endpoint"] = "pubsub.europe-west1.rep.googleapis.com",
                ["EmulatorDetection"] = "ProductionOnly",
                ["MaxOutstandingMessages"] = "50",
                ["MaxOutstandingBytes"] = "524288",
                ["PublishDelay"] = "00:00:00.025"
            });

            var transport = new GooglePubSubTransport();
            config.Bind(transport);

            Assert.Multiple(() =>
            {
                Assert.That(transport.ProjectId, Is.EqualTo("my-project"));
                Assert.That(transport.ThrowOnMissingTopicWhenPublishing, Is.True);
                Assert.That(transport.Endpoint, Is.EqualTo("pubsub.europe-west1.rep.googleapis.com"));
                Assert.That(transport.EmulatorDetection, Is.EqualTo(EmulatorDetection.ProductionOnly));
                Assert.That(transport.MaxOutstandingMessages, Is.EqualTo(50));
                Assert.That(transport.MaxOutstandingBytes, Is.EqualTo(524_288));
                Assert.That(transport.PublishDelay, Is.EqualTo(TimeSpan.FromMilliseconds(25)));
            });
        }

        [Test]
        public void Bind_PartialConfig_LeavesUnsetPropertiesAtDefault()
        {
            var config = BuildConfig(new Dictionary<string, string?>
            {
                ["ProjectId"] = "my-project"
            });

            var transport = new GooglePubSubTransport();
            config.Bind(transport);

            Assert.Multiple(() =>
            {
                Assert.That(transport.ProjectId, Is.EqualTo("my-project"));
                Assert.That(transport.MaxOutstandingMessages, Is.Null);
                Assert.That(transport.MaxOutstandingBytes, Is.Null);
                Assert.That(transport.PublishDelay, Is.Null);
                Assert.That(transport.ThrowOnMissingTopicWhenPublishing, Is.False);
            });
        }

        [Test]
        public void Bind_EmptyConfig_LeavesAllPropertiesAtDefault()
        {
            var config = BuildConfig([]);

            var transport = new GooglePubSubTransport();
            config.Bind(transport);

            Assert.That(transport.ProjectId, Is.Null);
        }

        static IConfiguration BuildConfig(Dictionary<string, string?> values) =>
            new ConfigurationBuilder().AddInMemoryCollection(values).Build();
    }
}