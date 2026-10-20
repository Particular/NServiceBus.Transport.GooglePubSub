namespace NServiceBus.TransportTests;

using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_stopping_while_unsubscribing : GooglePubSubTransportTest
{
    [Test]
    public async Task Should_wait_for_the_event_handler()
    {
        var handlerEntered = CreateTaskCompletionSource();
        var releaseHandler = CreateTaskCompletionSource();
        var handlerExited = CreateTaskCompletionSource();

        await StartPump(
            async (context, _) =>
            {
                if (!IsEvent(context))
                {
                    return;
                }

                handlerEntered.TrySetResult();
                await releaseHandler.Task;
                handlerExited.TrySetResult();
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        await SubscribeToEvent();
        await PublishEvent();
        await handlerEntered.Task;

        // Unsubscribe takes the event pump out of the receiver before StopReceive runs, so StopReceive
        // has to wait for the stop that Unsubscribe started.
        var unsubscribe = UnsubscribeFromEvent();
        var stop = receiver.StopReceive();
        var handlerRunningWhenStopped = stop.ContinueWith(_ => !handlerExited.Task.IsCompleted, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        releaseHandler.SetResult();
        await Task.WhenAll(unsubscribe, stop);

        Assert.That(await handlerRunningWhenStopped, Is.False);
    }
}