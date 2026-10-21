namespace Transport.GooglePubSub;

using System;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using NServiceBus;
using NServiceBus.Pipeline;
using NServiceBus.Transport;

/// <summary>
/// Replaces each delayed retry with an <see cref="AckDeadlineDelayedRetry"/>, or with a move to the
/// error queue when the transport cannot schedule it.
/// </summary>
sealed class AckDeadlineDelayedRetryBehavior(ILogger logger) : Behavior<IRecoverabilityContext>
{
    public override Task Invoke(IRecoverabilityContext context, Func<Task> next)
    {
        if (context.RecoverabilityAction is DelayedRetry delayedRetry and not AckDeadlineDelayedRetry)
        {
            context.RecoverabilityAction = SelectAction(context, delayedRetry.Delay);
        }

        return next();
    }

    // Satellites bypass this behavior, so SubscriptionRetentionPolicy applies the same checks for them.
    RecoverabilityAction SelectAction(IRecoverabilityContext context, TimeSpan delay)
    {
        var errorQueue = context.RecoverabilityConfiguration.Failed.ErrorQueue;

        if (delay > AckDeadlineDelayedRetry.MaxDelay)
        {
            DelayedRetryLog.DelayOverMax(logger, context.MessageId, errorQueue, delay, AckDeadlineDelayedRetry.MaxDelay.TotalSeconds);
            return RecoverabilityAction.MoveToError(errorQueue);
        }

        if (context.Extensions.Get<TransportTransaction>().TryGet(out MessageRetention? retention) && !retention.CanDelay(delay))
        {
            DelayedRetryLog.RetentionExhausted(logger, context.MessageId, errorQueue, delay, MessageRetention.SafetyMargin.TotalSeconds);
            return RecoverabilityAction.MoveToError(errorQueue);
        }

        return new AckDeadlineDelayedRetry(delay);
    }
}