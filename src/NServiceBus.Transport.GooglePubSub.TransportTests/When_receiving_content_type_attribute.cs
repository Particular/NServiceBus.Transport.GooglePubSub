namespace NServiceBus.TransportTests;

using System.Collections.Generic;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NUnit.Framework;
using Transport;

// A producer that follows Google's Pub/Sub binding for CloudEvents sets a content-type attribute. See docs/message-headers.md.
public class When_receiving_content_type_attribute : NServiceBusTransportTest
{
    [Test]
    public async Task Should_set_the_content_type_header()
    {
        var headersReceived = CreateTaskCompletionSource<Dictionary<string, string>>();

        await StartPump(
            (context, _) =>
            {
                headersReceived.SetResult(context.Headers);
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        var publisher = await PublisherServiceApiClient.CreateAsync(TestTimeoutCancellationToken);
        await publisher.PublishAsync(
            TopicName.FromProjectTopic(ConfigureGooglePubSubTransportInfrastructure.ProjectId, InputQueueName),
            [
                new PubsubMessage
                {
                    Data = ByteString.CopyFromUtf8("""{"specversion":"1.0","type":"com.example.someevent","id":"1","source":"/s","data":{}}"""),
                    Attributes = { ["content-type"] = "application/cloudevents+json; charset=utf-8" }
                }
            ],
            TestTimeoutCancellationToken);

        var headers = await headersReceived.Task;

        Assert.Multiple(() =>
        {
            Assert.That(headers[Headers.ContentType], Is.EqualTo("application/cloudevents+json; charset=utf-8"));
            Assert.That(headers["content-type"], Is.EqualTo("application/cloudevents+json; charset=utf-8"));
        });
    }
}