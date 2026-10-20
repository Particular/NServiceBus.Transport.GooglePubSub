namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_subscribing_while_changing_concurrency : GooglePubSubTransportTest
{
    [Test]
    public async Task Should_receive_published_events()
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

        // The held handler keeps ChangeConcurrency stopping the pumps, so the subscription lands in between.
        var change = receiver.ChangeConcurrency(new PushRuntimeSettings(1));
        await SubscribeToEvent();
        releaseHandler.SetResult();
        await change;

        await PublishEvent();

        await eventReceived.Task;
    }
}