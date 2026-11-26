namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;

/// <summary>
/// An error queue for tests that do not expect a message to be moved there. A move fails, so the
/// processor raises a critical error.
/// </summary>
static class UnexpectedErrorQueue
{
    public static ManualErrorQueueMove Instance { get; } = new("error", new FailingDispatcher(), TimeProvider.System);

    sealed class FailingDispatcher : IMessageDispatcher
    {
        public Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default) =>
            Task.FromException(new InvalidOperationException("The test does not expect a move to the error queue."));
    }
}