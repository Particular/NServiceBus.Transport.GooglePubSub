namespace NServiceBus.TransportTests;

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Extensibility;
using global::Transport.GooglePubSub;
using NUnit.Framework;
using Routing;
using Transport;
using Unicast.Messages;

public abstract class GooglePubSubTransportTest : NServiceBusTransportTest
{
    // Each test publishes to its own topic, named after its input queue, so that runs with different
    // PUBSUB_TEST_PREFIX values do not share topics and the cleanup script finds them by prefix.
    [SetUp]
    public void MapEventTopic() =>
        CustomizeTransportDefinition = transportDefinition =>
        {
            var topology = ((GooglePubSubTransport)transportDefinition).Topology;
            topology.PublishTo<TestEvent>(EventTopicId);
            topology.SubscribeTo<TestEvent>(EventTopicId);
        };

    protected string EventTopicId => $"{InputQueueName}-event";

    protected Task SubscribeToEvent(CancellationToken cancellationToken = default) =>
        receiver.Subscriptions.SubscribeAll([new MessageMetadata(typeof(TestEvent))], new ContextBag(), cancellationToken);

    protected Task UnsubscribeFromEvent(CancellationToken cancellationToken = default) =>
        receiver.Subscriptions.Unsubscribe(new MessageMetadata(typeof(TestEvent)), new ContextBag(), cancellationToken);

    protected Task PublishEvent(CancellationToken cancellationToken = default) =>
        SendMessage(new MulticastAddressTag(typeof(TestEvent)), new Dictionary<string, string> { [KindHeader] = EventKind }, cancellationToken: cancellationToken);

    protected static bool IsEvent(MessageContext context) =>
        context.Headers.TryGetValue(KindHeader, out var kind) && kind == EventKind;

    const string KindHeader = "TransportTest.Kind";
    const string EventKind = "event";

    protected sealed class TestEvent : IEvent;
}