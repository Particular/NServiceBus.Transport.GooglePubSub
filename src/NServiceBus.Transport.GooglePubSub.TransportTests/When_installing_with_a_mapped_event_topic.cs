namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NUnit.Framework;
using Transport;

// See docs/decisions/2026-11-26-declare-published-event-types.md.
public class When_installing_with_a_mapped_event_topic : GooglePubSubTransportTest
{
    [SetUp]
    public void DeleteTopicBeforeStartup()
    {
        var mapEventTopic = CustomizeTransportDefinition;

        // Topic names repeat across runs with the same PUBSUB_TEST_PREFIX, so an earlier run can leave the topic behind.
        // This runs after InputQueueName is known and before the transport initializes.
        CustomizeTransportDefinition = transportDefinition =>
        {
            try
            {
                PublisherServiceApiClient.Create().DeleteTopic(EventTopicName);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
            {
            }

            mapEventTopic(transportDefinition);
        };
    }

    [Test]
    public async Task Should_create_the_topic_before_any_publish_or_subscribe()
    {
        await StartPump(
            (_, _) => Task.CompletedTask,
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        var admin = await PublisherServiceApiClient.CreateAsync(TestTimeoutCancellationToken);
        await admin.GetTopicAsync(EventTopicName, TestTimeoutCancellationToken);
    }

    TopicName EventTopicName => TopicName.FromProjectTopic(ConfigureGooglePubSubTransportInfrastructure.ProjectId, EventTopicId);
}