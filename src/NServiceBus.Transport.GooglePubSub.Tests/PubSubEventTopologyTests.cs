namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using NUnit.Framework;

[TestFixture]
public class PubSubEventTopologyTests
{
    [Test]
    public void GetTopicToPublishTo_WithPrefix_PrependsPrefixToDefaultTopic()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };

        Assert.That(topology.GetTopicToPublishTo(typeof(SomeEvent)), Is.EqualTo($"dev-events.{typeof(SomeEvent).FullName}"));
    }

    [Test]
    public void GetTopicToPublishTo_ExplicitMapping_WithPrefix_IsNotPrefixed()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };
        topology.PublishTo<SomeEvent>("explicit-topic");

        Assert.That(topology.GetTopicToPublishTo(typeof(SomeEvent)), Is.EqualTo("explicit-topic"));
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
    public void GetSubscribeTopics_ViaConcreteType_ConcreteSubscribeMappingBefore_UsesMappedTopic()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };
        topology.SubscribeTo<SomeEvent>("explicit-topic");
        topology.SubscribeTo<IBaseEvent, SomeEvent>();

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { "explicit-topic" }));
    }

    [Test]
    public void GetSubscribeTopics_ViaConcreteType_ConcreteSubscribeMappingAfter_UsesMappedTopic()
    {
        var topology = new PubSubEventTopology { ResourceNamePrefix = "dev-" };
        topology.SubscribeTo<IBaseEvent, SomeEvent>();
        topology.SubscribeTo<SomeEvent>("explicit-topic");

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { "explicit-topic" }));
    }

    [Test]
    public void GetSubscribeTopics_ViaConcreteType_ConcreteSubscribeMappingToTwoTopics_UsesBothTopics()
    {
        var topology = new PubSubEventTopology();
        topology.SubscribeTo<IBaseEvent, SomeEvent>();
        topology.SubscribeTo<SomeEvent>("explicit-topic");
        topology.SubscribeTo<SomeEvent>("other-topic");

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EquivalentTo(new[] { "explicit-topic", "other-topic" }));
    }

    [Test]
    public void GetSubscribeTopics_ViaConcreteType_ConcretePublishMapping_UsesDefaultTopic()
    {
        var topology = new PubSubEventTopology();
        topology.SubscribeTo<IBaseEvent, SomeEvent>();
        topology.PublishTo<SomeEvent>("published-topic");

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { $"events.{typeof(SomeEvent).FullName}" }));
    }

    [Test]
    public void GetSubscribeTopics_ViaConcreteType_ConcreteSubscribeAndPublishMappings_UsesOnlySubscribeTopic()
    {
        var topology = new PubSubEventTopology();
        topology.PublishTo<SomeEvent>("published-topic");
        topology.SubscribeTo<SomeEvent>("explicit-topic");
        topology.SubscribeTo<IBaseEvent, SomeEvent>();

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { "explicit-topic" }));
    }

    [Test]
    public void GetSubscribeTopics_ViaConcreteType_ConcreteTypeWithOwnConcreteTypeMapping_UsesConcreteTypesDefaultTopic()
    {
        var topology = new PubSubEventTopology();
        topology.SubscribeTo<IBaseEvent, ParentEvent>();
        topology.SubscribeTo<ParentEvent, ChildEvent>();

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { $"events.{typeof(ParentEvent).FullName}" }));
    }

    [TestCase(typeof(IBaseEvent), "PubSubEventTopologyTests.IBaseEvent")]
    [TestCase(typeof(AbstractEvent), "PubSubEventTopologyTests.AbstractEvent")]
    public void GetTopicToPublishTo_UnmappedInterfaceOrAbstractType_ThrowsNamingTypeAndFixes(Type eventType, string typeNameInCode)
    {
        var topology = new PubSubEventTopology();

        var exception = Assert.Throws<InvalidOperationException>(() => topology.GetTopicToPublishTo(eventType));

        Assert.That(exception!.Message, Does.Contain(eventType.FullName).And.Contain($"Topology.Publishes<{typeNameInCode}>()").And.Contain($"Topology.PublishTo<{typeNameInCode}>(topicId)"));
    }

    [Test]
    public void GetSubscribeTopics_UnmappedInterface_ThrowsNamingNestedType()
    {
        var topology = new PubSubEventTopology();

        var exception = Assert.Throws<InvalidOperationException>(() => topology.GetSubscribeTopics(typeof(IBaseEvent)));

        Assert.That(exception!.Message, Does.Contain("Topology.SubscribeTo<PubSubEventTopologyTests.IBaseEvent, YourConcreteEventType>()"));
    }

    [TestCase(typeof(IBaseEvent))]
    [TestCase(typeof(AbstractEvent))]
    public void GetTopicToPublishTo_DeclaredInterfaceOrAbstractType_WithPrefix_ReturnsPrefixedDefaultTopic(Type eventType)
    {
        var topology = new PubSubEventTopology();
        topology.Publishes(eventType);
        topology.ResourceNamePrefix = "dev-";

        Assert.That(topology.GetTopicToPublishTo(eventType), Is.EqualTo($"dev-events.{eventType.FullName}"));
    }

    [Test]
    public void GetTopicToPublishTo_MappedInterface_ReturnsMappedTopic()
    {
        var topology = new PubSubEventTopology();
        topology.PublishTo<IBaseEvent>("explicit-topic");

        Assert.That(topology.GetTopicToPublishTo(typeof(IBaseEvent)), Is.EqualTo("explicit-topic"));
    }

    [Test]
    public void GetTopicToPublishTo_UnmappedConcreteType_ReturnsDefaultTopic()
    {
        var topology = new PubSubEventTopology();

        Assert.That(topology.GetTopicToPublishTo(typeof(SomeEvent)), Is.EqualTo($"events.{typeof(SomeEvent).FullName}"));
    }

    [Test]
    public void GetSubscribeTopics_ViaUnmappedInterface_ReturnsInterfacesDefaultTopic()
    {
        var topology = new PubSubEventTopology();
        topology.SubscribeTo<IBaseEvent, IBaseEvent>();

        Assert.That(topology.GetSubscribeTopics(typeof(IBaseEvent)), Is.EqualTo(new[] { $"events.{typeof(IBaseEvent).FullName}" }));
    }

    [Test]
    public void GetDeclaredPublishTopics_DeclaredInterface_ReturnsItsDefaultTopic()
    {
        var topology = new PubSubEventTopology();
        topology.Publishes<IBaseEvent>();

        Assert.That(topology.GetDeclaredPublishTopics(), Is.EquivalentTo(new[] { $"events.{typeof(IBaseEvent).FullName}" }));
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

    class ParentEvent : IBaseEvent;

    sealed class ChildEvent : ParentEvent;
}