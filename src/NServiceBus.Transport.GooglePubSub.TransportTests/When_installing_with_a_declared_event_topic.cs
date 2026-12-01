namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NUnit.Framework;
using Transport;

// Unlike the base MapEventTopic SetUp, this declares TestEvent with no PublishTo mapping, so the
// installer must create its default topic from the declaration alone.
// See docs/decisions/2026-11-26-declare-published-event-types.md.
public class When_installing_with_a_declared_event_topic : GooglePubSubTransportTest
{
    [SetUp]
    public void DeclareWithoutMappingBeforeStartup() =>
        CustomizeTransportDefinition = transportDefinition =>
        {
            // Topic names repeat across runs with the same PUBSUB_TEST_PREFIX, so an earlier run can leave the topic behind.
            // This runs after InputQueueName is known and before the transport initializes.
            try
            {
                PublisherServiceApiClient.Create().DeleteTopic(DeclaredEventTopicName);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
            {
            }

            ((GooglePubSubTransport)transportDefinition).Topology.Publishes<TestEvent>();
        };

    [Test]
    public async Task Should_create_the_default_topic_before_any_publish_or_subscribe()
    {
        await StartPump(
            (_, _) => Task.CompletedTask,
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        var admin = await PublisherServiceApiClient.CreateAsync(TestTimeoutCancellationToken);
        await admin.GetTopicAsync(DeclaredEventTopicName, TestTimeoutCancellationToken);
    }

    TopicName DeclaredEventTopicName => TopicName.FromProjectTopic(
        ConfigureGooglePubSubTransportInfrastructure.ProjectId,
        $"{ConfigureGooglePubSubTransportInfrastructure.Prefix}events.{typeof(TestEvent).FullName}");
}
