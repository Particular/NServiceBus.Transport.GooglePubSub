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
            if (delayedRetry.Delay > AckDeadlineDelayedRetry.MaxDelay)
            {
                throw new NotSupportedException(
                    $"The Google Pub/Sub transport supports delayed retries of up to {AckDeadlineDelayedRetry.MaxDelay.TotalSeconds} seconds, but the recoverability policy requested a delay of {delayedRetry.Delay} for message '{context.MessageId}'. " +
                    "Reduce the delayed retries time increase or the number of delayed retries, or change the custom recoverability policy.");
            }

            context.RecoverabilityAction = new AckDeadlineDelayedRetry(delayedRetry.Delay);
        }

        return next();
    }
}