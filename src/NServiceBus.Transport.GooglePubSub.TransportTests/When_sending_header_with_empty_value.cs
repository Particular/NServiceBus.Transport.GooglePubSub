namespace NServiceBus.TransportTests;

using System.Collections.Generic;
using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_sending_header_with_empty_value : NServiceBusTransportTest
{
    [Test]
    public async Task Should_not_receive_the_header()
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