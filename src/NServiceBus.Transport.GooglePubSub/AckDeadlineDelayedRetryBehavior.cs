namespace Transport.GooglePubSub;

using System;
using System.Threading.Tasks;
using NServiceBus;
using NServiceBus.Pipeline;

/// <summary>
/// Replaces each delayed retry with an <see cref="AckDeadlineDelayedRetry"/>.
/// </summary>
sealed class AckDeadlineDelayedRetryBehavior : Behavior<IRecoverabilityContext>
{
    public override Task Invoke(IRecoverabilityContext context, Func<Task> next)
    {
        if (context.RecoverabilityAction is DelayedRetry delayedRetry and not AckDeadlineDelayedRetry)
        {
            AckDeadlineDelayedRetry.ValidateDelay(delayedRetry.Delay, context.MessageId);

            context.RecoverabilityAction = new AckDeadlineDelayedRetry(delayedRetry.Delay);
        }

        return next();
    }
}