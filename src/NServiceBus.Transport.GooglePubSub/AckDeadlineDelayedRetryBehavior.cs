namespace Transport.GooglePubSub;

using System;
using System.Threading.Tasks;
using NServiceBus;
using NServiceBus.Faults;
using NServiceBus.Pipeline;
using NServiceBus.Transport;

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

            if (context.Extensions.Get<TransportTransaction>().TryGet(out MessageRetention? retention)
                && !retention.CanDelay(delayedRetry.Delay))
            {
                context.Metadata[FaultsHeaderKeys.Message] = SubscriptionRetentionPolicy.FailureReason;
                context.RecoverabilityAction = RecoverabilityAction.MoveToError(context.RecoverabilityConfiguration.Failed.ErrorQueue);
                return next();
            }

            context.RecoverabilityAction = new AckDeadlineDelayedRetry(delayedRetry.Delay);
        }

        return next();
    }
}