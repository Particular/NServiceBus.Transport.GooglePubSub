namespace NServiceBus.Transport.GooglePubSub;

using System;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using NServiceBus;
using NServiceBus.Pipeline;
using NServiceBus.Transport;

/// <summary>
/// Replaces each delayed retry with an <see cref="AckDeadlineDelayedRetry"/>, or with a move to the
/// error queue when the transport cannot schedule it. On a message's last delivery, also replaces
/// immediate retries with a move to the error queue.
/// </summary>
sealed class AckDeadlineDelayedRetryBehavior(ILogger logger) : Behavior<IRecoverabilityContext>
{
    public override Task Invoke(IRecoverabilityContext context, Func<Task> next)
    {
        if (context.RecoverabilityAction is ImmediateRetry or DelayedRetry
            && context.Extensions.Get<TransportTransaction>().TryGet(out LastDelivery? lastDelivery))
        {
            context.RecoverabilityAction = MoveToErrorOnLastDelivery(context, lastDelivery);
        }
        else if (context.RecoverabilityAction is DelayedRetry delayedRetry and not AckDeadlineDelayedRetry)
        {
            context.RecoverabilityAction = SelectAction(context, delayedRetry.Delay);
        }

        return next();
    }

    // Satellites bypass this behavior, so SubscriptionDeadLetterPolicy applies the same check for them.
    // See docs/decisions/2026-11-18-dead-letter-topic.md.
    RecoverabilityAction MoveToErrorOnLastDelivery(IRecoverabilityContext context, LastDelivery lastDelivery)
    {
        var errorQueue = context.RecoverabilityConfiguration.Failed.ErrorQueue;
        var retry = context.RecoverabilityAction is DelayedRetry delayedRetry
            ? DeadLetterLog.DelayedRetry(delayedRetry.Delay)
            : DeadLetterLog.ImmediateRetry;

        DeadLetterLog.RetrySkipped(logger, context.MessageId, errorQueue, retry, lastDelivery);
        return RecoverabilityAction.MoveToError(errorQueue);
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