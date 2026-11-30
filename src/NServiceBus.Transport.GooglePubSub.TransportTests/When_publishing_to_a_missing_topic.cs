namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NUnit.Framework;
using Transport;

// With installers enabled, the publisher creates a missing event topic itself instead of relying on a
// subscriber to create it first. See docs/decisions/2026-11-20-publisher-creates-missing-event-topics.md.
public class When_publishing_to_a_missing_topic : GooglePubSubTransportTest
{
    PubSubEventTopology topology;

    // The installer creates the topic of a PublishTo mapping, so this test maps it only after startup.
    [SetUp]
    public void SubscribeOnlyBeforeStartup() =>
        CustomizeTransportDefinition = transportDefinition =>
        {
            topology = ((GooglePubSubTransport)transportDefinition).Topology;
            topology.SubscribeTo<TestEvent>(EventTopicId);
        };

    [Test]
    public async Task Should_create_the_topic_so_a_later_subscriber_receives_the_next_publish()
    {
        var eventReceived = CreateTaskCompletionSource();

        await StartPump(
            (context, _) =>
            {
                if (IsEvent(context))
                {
                    eventReceived.SetResult();
                }

                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        topology.PublishTo<TestEvent>(EventTopicId);

        var admin = await PublisherServiceApiClient.CreateAsync(TestTimeoutCancellationToken);
        var topicName = TopicName.FromProjectTopic(ConfigureGooglePubSubTransportInfrastructure.ProjectId, EventTopicId);

        // Topic names repeat across runs with the same PUBSUB_TEST_PREFIX, so an earlier run can leave the topic behind.
        Assert.That(
            async () => await admin.GetTopicAsync(topicName, TestTimeoutCancellationToken),
            Throws.TypeOf<RpcException>().With.Property(nameof(RpcException.StatusCode)).EqualTo(StatusCode.NotFound),
            $"Topic '{topicName.TopicId}' already exists, so this test cannot show that publishing creates it. Remove it with scripts/Remove-PubSubResources.ps1 or use a different PUBSUB_TEST_PREFIX.");

        await PublishEvent();

        // Checked before SubscribeToEvent runs, because subscribing also creates the topic.
        await admin.GetTopicAsync(topicName, TestTimeoutCancellationToken);

        await SubscribeToEvent();
        await PublishEvent();

        await eventReceived.Task;
    }
}