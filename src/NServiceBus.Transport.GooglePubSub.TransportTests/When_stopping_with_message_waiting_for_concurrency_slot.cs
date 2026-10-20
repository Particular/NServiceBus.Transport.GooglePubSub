namespace NServiceBus.TransportTests;

using System;
using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

public class When_stopping_with_message_waiting_for_concurrency_slot : GooglePubSubTransportTest
{
    [Test]
    public async Task Should_redeliver_it_without_waiting_for_the_ack_deadline()
    {
        var handlerEntered = CreateTaskCompletionSource();
        var releaseHandler = CreateTaskCompletionSource();
        var eventReceived = CreateTaskCompletionSource();

        await StartPump(
            async (context, _) =>
            {
                if (IsEvent(context))
                {
                    eventReceived.TrySetResult();
                    return;
                }

                handlerEntered.TrySetResult();
                await releaseHandler.Task;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly,
            pushRuntimeSettings: new PushRuntimeSettings(1));

        await SubscribeToEvent();
        await SendMessage(InputQueueName);
        await handlerEntered.Task;

        // The input message holds the only concurrency slot, which the event subscription pump shares.
        await PublishEvent();

        // Nothing outside the pump shows when the event is waiting for the slot, so give Pub/Sub time
        // to deliver it. If it has not arrived yet, the test passes without covering the nack.
        await Task.Delay(TimeSpan.FromSeconds(2), TestTimeoutCancellationToken);

        var stop = receiver.StopReceive();

        // Frees the slot only after the stop has canceled the event's wait for it.
        await Task.Delay(TimeSpan.FromSeconds(1), TestTimeoutCancellationToken);
        releaseHandler.SetResult();
        await stop;

        await receiver.StartReceive();

        // Without the nack, Pub/Sub redelivers the event only after its 60-second ack deadline, which
        // is longer than the test timeout.
        await eventReceived.Task;
    }
}