namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NUnit.Framework;
using Transport;

// Core registers the audit queue for sending, so the sender's installer is the only one that creates it.
// Pub/Sub discards a message published to a topic without subscriptions, so the queue needs its subscription.
public class When_sending_to_queue_registered_for_sending : NServiceBusTransportTest
{
    [Test]
    public async Task Should_create_the_subscription()
    {
        var configurer = TransportTestsConfiguration.Current.CreateTransportConfiguration();
        var queue = configurer.GetInputQueueName(GetTestName(), TransportTransactionMode.ReceiveOnly);
        var subscriptionName = SubscriptionName.FromProjectSubscription(ConfigureGooglePubSubTransportInfrastructure.ProjectId, queue);

        var admin = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }
            .BuildAsync(TestTimeoutCancellationToken);

        // Queue names repeat across runs with the same PUBSUB_TEST_PREFIX, so an earlier run can leave the subscription behind.
        try
        {
            await admin.DeleteSubscriptionAsync(subscriptionName, TestTimeoutCancellationToken);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
        }

        var hostSettings = new HostSettings(queue, string.Empty, new StartupDiagnosticEntries(), (_, _, _) => { }, true);
        var sender = await configurer.CreateTransportDefinition().Initialize(hostSettings, [], [queue], TestTimeoutCancellationToken);

        try
        {
            var subscription = await admin.GetSubscriptionAsync(subscriptionName, TestTimeoutCancellationToken);

            Assert.That(subscription.TopicAsTopicName, Is.EqualTo(TopicName.FromProjectTopic(ConfigureGooglePubSubTransportInfrastructure.ProjectId, queue)));
        }
        finally
        {
            await sender.Shutdown(TestTimeoutCancellationToken);
        }
    }
}