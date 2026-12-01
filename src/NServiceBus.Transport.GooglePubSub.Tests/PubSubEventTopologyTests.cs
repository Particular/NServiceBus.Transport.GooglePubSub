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

    [Test]
    public void Publishes_InterfaceType_Throws()
    {
        var topology = new PubSubEventTopology();

        Assert.That(() => topology.Publishes<IBaseEvent>(), Throws.ArgumentException);
    }

    [Test]
    public void Publishes_AbstractType_Throws()
    {
        var topology = new PubSubEventTopology();

        Assert.That(() => topology.Publishes(typeof(AbstractEvent)), Throws.ArgumentException);
    }

    [Test]
    public void GetDeclaredPublishTopics_NothingDeclaredOrMapped_IsEmpty()
    {
        var topology = new PubSubEventTopology();

        Assert.That(topology.GetDeclaredPublishTopics(), Is.Empty);
    }

    [Test]
    public void GetDeclaredPublishTopics_DeclaredType_WithPrefix_ReturnsPrefixedDefaultTopic()
    {
        var topology = new PubSubEventTopology();
        topology.Publishes<SomeEvent>();
        topology.ResourceNamePrefix = "dev-";

        Assert.That(topology.GetDeclaredPublishTopics(), Is.EquivalentTo(new[] { $"dev-events.{typeof(SomeEvent).FullName}" }));
    }

    [Test]
    public void GetDeclaredPublishTopics_DeclaredBeforeMapping_ReturnsOnlyMappedTopic()
    {
        var topology = new PubSubEventTopology();
        topology.Publishes<SomeEvent>();
        topology.PublishTo<SomeEvent>("explicit-topic");

        Assert.That(topology.GetDeclaredPublishTopics(), Is.EquivalentTo(new[] { "explicit-topic" }));
    }

    [Test]
    public void GetDeclaredPublishTopics_MappedBeforeDeclaring_ReturnsOnlyMappedTopic()
    {
        var topology = new PubSubEventTopology();
        topology.PublishTo<SomeEvent>("explicit-topic");
        topology.Publishes<SomeEvent>();

        Assert.That(topology.GetDeclaredPublishTopics(), Is.EquivalentTo(new[] { "explicit-topic" }));
    }

    [Test]
    public void GetDeclaredPublishTopics_MappedTypes_ReturnsMappedTopicsWithoutDeclaration()
    {
        var topology = new PubSubEventTopology();
        topology.PublishTo<SomeEvent>("explicit-topic");
        topology.Publishes<OtherEvent>();

        Assert.That(topology.GetDeclaredPublishTopics(), Is.EquivalentTo(new[] { "explicit-topic", $"events.{typeof(OtherEvent).FullName}" }));
    }

    [Test]
    public void GetDeclaredPublishTopics_InvalidMappedTopic_Throws()
    {
        var topology = new PubSubEventTopology();
        topology.PublishTo<SomeEvent>("goog-topic");

        Assert.That(() => topology.GetDeclaredPublishTopics(), Throws.ArgumentException);
    }

    interface IBaseEvent : IEvent;

    abstract class AbstractEvent : IEvent;

    sealed class SomeEvent : IBaseEvent;

    sealed class OtherEvent : IEvent;
}