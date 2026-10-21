namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_subscribing_while_stopping : GooglePubSubTransportTest
{
    [Test]
    public async Task Should_receive_events_after_starting_again()
    {
        var handlerEntered = CreateTaskCompletionSource();
        var releaseHandler = CreateTaskCompletionSource();
        var eventReceived = CreateTaskCompletionSource();

        await StartPump(
            async (context, _) =>
            {
                if (IsEvent(context))
                {
                    eventReceived.SetResult();
                    return;
                }

                handlerEntered.TrySetResult();
                await releaseHandler.Task;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        await SendMessage(InputQueueName);
        await handlerEntered.Task;

        // The held handler keeps StopReceive waiting, so the subscription lands while the receiver is stopping.
        var stop = receiver.StopReceive();
        await SubscribeToEvent();
        releaseHandler.SetResult();
        await stop;

        await receiver.StartReceive();
        await PublishEvent();

        await eventReceived.Task;
    }
}