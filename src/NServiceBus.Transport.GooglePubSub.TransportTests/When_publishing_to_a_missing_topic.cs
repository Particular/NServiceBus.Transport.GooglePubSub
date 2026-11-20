namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using NUnit.Framework;
using Transport;

// With installers enabled, the publisher creates a missing event topic itself instead of relying on a
// subscriber to create it first. See docs/decisions/2026-11-20-publisher-creates-missing-event-topics.md.
public class When_publishing_to_a_missing_topic : GooglePubSubTransportTest
{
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

        // Nobody has subscribed yet, so the topic does not exist. This must not throw.
        await PublishEvent();

        // Confirmed directly, and before SubscribeToEvent runs, so a later subscribe cannot also explain it:
        // the publish above created the topic itself.
        var admin = await PublisherServiceApiClient.CreateAsync();
        var topicName = TopicName.FromProjectTopic(ConfigureGooglePubSubTransportInfrastructure.ProjectId, $"{InputQueueName}-event");
        Assert.DoesNotThrowAsync(() => admin.GetTopicAsync(topicName, TestTimeoutCancellationToken));

        await SubscribeToEvent();
        await PublishEvent();

        await eventReceived.Task;
    }
}
