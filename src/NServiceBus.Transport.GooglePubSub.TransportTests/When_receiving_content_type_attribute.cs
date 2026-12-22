namespace NServiceBus.TransportTests;

using System.Collections.Generic;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NUnit.Framework;
using Transport;

// A producer that does not use NServiceBus states the content type as an attribute. See docs/message-headers.md.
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
                    Data = ByteString.CopyFromUtf8("""{"OrderId":"1"}"""),
                    Attributes = { ["content-type"] = "application/json; charset=utf-8" }
                }
            ],
            TestTimeoutCancellationToken);

        var headers = await headersReceived.Task;

        Assert.Multiple(() =>
        {
            Assert.That(headers[Headers.ContentType], Is.EqualTo("application/json; charset=utf-8"));
            Assert.That(headers["content-type"], Is.EqualTo("application/json; charset=utf-8"));
        });
    }
}