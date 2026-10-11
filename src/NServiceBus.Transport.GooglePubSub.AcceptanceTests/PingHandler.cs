namespace NServiceBus.Transport.GooglePubSub.AcceptanceTests;

using System.Threading;
using System.Threading.Tasks;
using NServiceBus;

class PingHandler(TaskCompletionSource<bool> received) : IHandleMessages<PingMessage>
{
    public Task Handle(PingMessage message, IMessageHandlerContext context)
    {
        received.TrySetResult(true);
        return Task.CompletedTask;
    }
}
