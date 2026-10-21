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

            // This is the pipeline-sourced move-to-error path, built on core's own
            // RecoverabilityAction.MoveToError so the fault pipeline stamps headers normally.
            // SubscriptionRetentionPolicy.MoveToError is the deliberately separate satellite-sourced
            // path: satellites bypass this behavior entirely, so MessageProcessor checks the same
            // CanDelay condition itself and hand-builds the fault headers there instead. The two are
            // not meant to be consolidated - keep both in sync if retention failure reporting changes.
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