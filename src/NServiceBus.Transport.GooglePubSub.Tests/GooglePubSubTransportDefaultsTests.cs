namespace NServiceBus.Transport.GooglePubSub.Tests
{
    using global::Transport.GooglePubSub;
    using Google.Api.Gax;
    using NUnit.Framework;

    [TestFixture]
    public class GooglePubSubTransportDefaultsTests
    {
        GooglePubSubTransport transport = null!;

        [SetUp]
        public void SetUp() => transport = new GooglePubSubTransport();

        [Test]
        public void ProjectId_DefaultsToNull() =>
            Assert.That(transport.ProjectId, Is.Null);

        [Test]
        public void EmulatorDetection_DefaultsToEmulatorOrProduction() =>
            Assert.That(transport.EmulatorDetection, Is.EqualTo(EmulatorDetection.EmulatorOrProduction));

        [Test]
        public void Endpoint_DefaultsToNull() =>
            Assert.That(transport.Endpoint, Is.Null);

        [Test]
        public void CustomizePublisherServiceApiClient_DefaultsToNull() =>
            Assert.That(transport.CustomizePublisherServiceApiClient, Is.Null);

        [Test]
        public void CustomizeSubscriberServiceApiClient_DefaultsToNull() =>
            Assert.That(transport.CustomizeSubscriberServiceApiClient, Is.Null);

        [Test]
        public void CustomizePublisherClient_DefaultsToNull() =>
            Assert.That(transport.CustomizePublisherClient, Is.Null);

        [Test]
        public void CustomizeSubscriberClient_DefaultsToNull() =>
            Assert.That(transport.CustomizeSubscriberClient, Is.Null);

        [Test]
        public void ThrowOnMissingTopicWhenPublishing_DefaultsToFalse() =>
            Assert.That(transport.ThrowOnMissingTopicWhenPublishing, Is.False);

        [Test]
        public void MaxOutstandingMessages_DefaultsToNull() =>
            Assert.That(transport.MaxOutstandingMessages, Is.Null);

        [Test]
        public void MaxOutstandingBytes_DefaultsToNull() =>
            Assert.That(transport.MaxOutstandingBytes, Is.Null);

        [Test]
        public void PublishDelay_DefaultsToNull() =>
            Assert.That(transport.PublishDelay, Is.Null);
    }
}