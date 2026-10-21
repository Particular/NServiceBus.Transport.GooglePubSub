namespace NServiceBus.TransportTests;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

// Fails if Google Cloud Pub/Sub starts delivering attributes with empty values. See docs/message-headers.md.
public class When_sending_header_with_empty_value : NServiceBusTransportTest
{
    [Test]
    public async Task Should_not_receive_the_header()
    {
        if (!string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST")))
        {
            Assert.Ignore("The Pub/Sub emulator delivers attributes with empty values.");
        }

        var headersReceived = CreateTaskCompletionSource<Dictionary<string, string>>();

        await StartPump(
            (context, _) =>
            {
                headersReceived.SetResult(context.Headers);
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        await SendMessage(InputQueueName, new Dictionary<string, string>
        {
            ["EmptyHeader"] = string.Empty,
            ["NonEmptyHeader"] = bool.TrueString
        });

        var headers = await headersReceived.Task;

        Assert.That(headers, Does.ContainKey("NonEmptyHeader"));
        Assert.That(headers, Does.Not.ContainKey("EmptyHeader"));
    }
}