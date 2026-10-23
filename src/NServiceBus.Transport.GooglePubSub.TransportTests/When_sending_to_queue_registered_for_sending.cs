namespace NServiceBus.TransportTests;

using System.Threading.Tasks;
using NUnit.Framework;
using Transport;

// Core registers the audit queue for sending, so the sender's installer is the only one that creates it.
public class When_sending_to_queue_registered_for_sending : NServiceBusTransportTest
{
    [Test]
    public async Task Should_keep_messages_sent_before_the_queue_has_a_receiver()
    {
        var messageReceived = CreateTaskCompletionSource();
        var queue = GetInputQueueName(TransportTransactionMode.ReceiveOnly);

        var sender = await CreateSender([queue]);
        await SendMessage(sender, queue);

        await StartPump(
            (_, _) =>
            {
                messageReceived.SetResult();
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            TransportTransactionMode.ReceiveOnly);

        await messageReceived.Task;
    }
}