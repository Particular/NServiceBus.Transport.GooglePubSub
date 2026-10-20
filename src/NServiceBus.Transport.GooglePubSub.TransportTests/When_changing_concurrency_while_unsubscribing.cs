namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_changing_concurrency_while_unsubscribing : GooglePubSubTransportTest
{
    [Test]
    public async Task Should_complete_both_and_keep_receiving()
    {
        var handlerEntered = CreateTaskCompletionSource();
        var releaseHandler = CreateTaskCompletionSource();
        var messageReceived = CreateTaskCompletionSource();

        await StartPump(
            async (context, _) =>
            {
                if (!IsEvent(context))
                {
                    messageReceived.SetResult();
                    return;
                }

                handlerEntered.TrySetResult();
                await releaseHandler.Task;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        await SubscribeToEvent();
        await PublishEvent();
        await handlerEntered.Task;

        var unsubscribe = UnsubscribeFromEvent();
        var change = receiver.ChangeConcurrency(new PushRuntimeSettings(1));
        releaseHandler.SetResult();
        await Task.WhenAll(unsubscribe, change);

        await SendMessage(InputQueueName);

        await messageReceived.Task;
    }
}