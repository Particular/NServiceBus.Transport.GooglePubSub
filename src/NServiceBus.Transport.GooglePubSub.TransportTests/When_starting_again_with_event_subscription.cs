namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_starting_again_with_event_subscription : GooglePubSubTransportTest
{
    [Test]
    public async Task Should_receive_published_events()
    {
        var eventReceived = CreateTaskCompletionSource();

        await StartPump(
            (_, _) =>
            {
                eventReceived.SetResult();
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        await SubscribeToEvent();
        await receiver.StopReceive();
        await receiver.StartReceive();

        await PublishEvent();

        await eventReceived.Task;
    }
}