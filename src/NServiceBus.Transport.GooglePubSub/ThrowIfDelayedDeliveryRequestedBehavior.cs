namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Threading.Tasks;
using NServiceBus.Pipeline;
using NServiceBus.Transport;

/// <summary>
/// Rejects delayed sends and saga timeouts when they are requested, rather than when the message is dispatched.
/// </summary>
sealed class ThrowIfDelayedDeliveryRequestedBehavior : IBehavior<IRoutingContext, IRoutingContext>
{
    public Task Invoke(IRoutingContext context, Func<IRoutingContext, Task> next)
    {
        if (context.Extensions.TryGet(out DispatchProperties? dispatchProperties))
        {
            DelayedDeliveryNotSupported.ThrowIfRequested(dispatchProperties, context.Message.MessageId);
        }

        return next(context);
    }
}