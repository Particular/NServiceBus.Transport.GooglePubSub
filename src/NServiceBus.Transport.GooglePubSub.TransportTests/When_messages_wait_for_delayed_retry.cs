namespace NServiceBus.TransportTests;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using DelayedDelivery;
using NUnit.Framework;
using Routing;
using Transport;

public class When_messages_wait_for_delayed_retry : NServiceBusTransportTest
{
    [Test]
    public async Task Should_receive_other_messages_while_they_wait()
    {
        var retryDelay = TimeSpan.FromSeconds(25);
        var delayedRetriesScheduled = 0;
        var bothRetriesScheduled = CreateTaskCompletionSource();
        var otherMessageReceived = CreateTaskCompletionSource();

        // Satellite recoverability requests a delayed retry by dispatching a delayed copy, which the
        // dispatcher turns into an ack deadline on the received message.
        var dispatcher = await CreateSender([]);

        await StartPump(
            (context, _) =>
            {
                if (context.Headers.ContainsKey("Fail"))
                {
                    throw new Exception("Simulated exception");
                }

                otherMessageReceived.TrySetResult();
                return Task.CompletedTask;
            },
            async (context, cancellationToken) =>
            {
                var headers = new Dictionary<string, string>(context.Headers)
                {
                    [Headers.DelayedRetries] = "1",
                    [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.UtcNow)
                };
                var retryCopy = new TransportOperation(
                    new OutgoingMessage(context.NativeMessageId, headers, context.Body),
                    new UnicastAddressTag(receiver.ReceiveAddress),
                    new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(retryDelay) });

                await dispatcher.Dispatch(new TransportOperations(retryCopy), context.TransportTransaction, cancellationToken);

                if (Interlocked.Increment(ref delayedRetriesScheduled) == 2)
                {
                    bothRetriesScheduled.TrySetResult();
                }

                return ErrorHandleResult.Handled;
            },
            TransportTransactionMode.ReceiveOnly,
            pushRuntimeSettings: new PushRuntimeSettings(2));

        await SendMessage(InputQueueName, new Dictionary<string, string> { ["Fail"] = bool.TrueString });
        await SendMessage(InputQueueName, new Dictionary<string, string> { ["Fail"] = bool.TrueString });
        await bothRetriesScheduled.Task;

        var waiting = Stopwatch.StartNew();
        await SendMessage(InputQueueName);
        await otherMessageReceived.Task;

        // With a stream limit equal to the concurrency, the two messages in delayed retry hold both
        // places, and Pub/Sub delivers the third only after they come back.
        Assert.That(waiting.Elapsed, Is.LessThan(retryDelay));
    }
}
