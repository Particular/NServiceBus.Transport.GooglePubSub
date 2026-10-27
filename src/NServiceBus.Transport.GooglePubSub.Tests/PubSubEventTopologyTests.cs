namespace NServiceBus.Transport.GooglePubSub.Tests;

using global::Transport.GooglePubSub;
using NUnit.Framework;

[TestFixture]
public class PubSubEventTopologyTests
{
    [Test]
    public void GetPublishTopic_NoPrefix_ReturnsDefaultTopic()
    {
        var topology = new PubSubEventTopology();

        Assert.That(topology.GetPublishTopic(typeof(SomeEvent)), Is.EqualTo($"events.{typeof(SomeEvent).FullName}"));
    }

    [Test]
    public void GetPublishTopic_WithPrefix_PrependsPrefixToDefaultTopic()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };

        Assert.That(topology.GetPublishTopic(typeof(SomeEvent)), Is.EqualTo($"dev-events.{typeof(SomeEvent).FullName}"));
    }

    [Test]
    public void GetPublishTopic_ExplicitMapping_WithPrefix_IsNotPrefixed()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };
        topology.PublishTo<SomeEvent>("explicit-topic");

        Assert.That(topology.GetPublishTopic(typeof(SomeEvent)), Is.EqualTo("explicit-topic"));
    }

    [Test]
    public void GetSubscribeTopics_NoPrefix_ReturnsDefaultTopic()
    {
        var topology = new PubSubEventTopology();

        Assert.That(topology.GetSubscribeTopics(typeof(SomeEvent)), Is.EqualTo(new[] { $"events.{typeof(SomeEvent).FullName}" }));
    }

    [Test]
    public void GetSubscribeTopics_WithPrefix_PrependsPrefixToDefaultTopic()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };

        Assert.That(topology.GetSubscribeTopics(typeof(SomeEvent)), Is.EqualTo(new[] { $"dev-events.{typeof(SomeEvent).FullName}" }));
    }

    [Test]
    public void GetSubscribeTopics_ExplicitMapping_WithPrefix_IsNotPrefixed()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };
        topology.SubscribeTo<SomeEvent>("explicit-topic");

        Assert.That(topology.GetSubscribeTopics(typeof(SomeEvent)), Is.EqualTo(new[] { "explicit-topic" }));
    }

    [Test]
    public void GetSubscribeTopics_ViaConcreteType_WithPrefix_UsesConcreteTypesPrefixedDefaultTopic()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };
        topology.SubscribeTo<IBaseEvent, SomeEvent>();

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { $"dev-events.{typeof(SomeEvent).FullName}" }));
    }

    interface IBaseEvent : IEvent;

    sealed class SomeEvent : IBaseEvent;
}
