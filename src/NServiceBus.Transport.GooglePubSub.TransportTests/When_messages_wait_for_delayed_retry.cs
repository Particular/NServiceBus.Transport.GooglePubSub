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

        IMessageDispatcher dispatcher = null;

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

        // Satellite recoverability requests a delayed retry by dispatching a delayed copy with the received message's ID,
        // which the dispatcher turns into an ack deadline. The base class sends only with new message IDs.
        var hostSettings = new HostSettings(InputQueueName, string.Empty, new StartupDiagnosticEntries(), (_, _, _) => { }, false);
        var sender = await TransportTestsConfiguration.Current.CreateTransportConfiguration().CreateTransportDefinition()
            .Initialize(hostSettings, [], [], TestTimeoutCancellationToken);
        dispatcher = sender.Dispatcher;

        try
        {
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
        finally
        {
            // Stop the pump first, so that onError cannot dispatch through a sender that has shut down.
            await StopPump();
            await sender.Shutdown();
        }
    }
}