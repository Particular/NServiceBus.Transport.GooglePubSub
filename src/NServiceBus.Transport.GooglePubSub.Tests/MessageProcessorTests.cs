namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using NUnit.Framework;

[TestFixture]
public class MessageProcessorTests
{
    const string Subscription = "input";
    const string RetryTimestamp = "2026-10-15 10:00:00:000000 Z";

    readonly List<ErrorContext> errorContexts = [];
    readonly Queue<Func<ErrorContext, ErrorHandleResult>> errorHandlers = new();
    Func<MessageContext, Task> handler = _ => throw new InvalidOperationException("Simulated failure");

    [SetUp]
    public void Reset()
    {
        errorContexts.Clear();
        errorHandlers.Clear();
        handler = _ => throw new InvalidOperationException("Simulated failure");
    }

    [Test]
    public async Task DelayedRetry_InjectsRetryHeadersAndResetsImmediateFailures()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromSeconds(10), retries: "1"));
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        var outcomes = new List<ProcessingOutcome>();
        for (var delivery = 0; delivery < 4; delivery++)
        {
            outcomes.Add(await processor.Process(Subscription, Message()).ConfigureAwait(false));
        }

        Assert.Multiple(() =>
        {
            Assert.That(outcomes, Is.EqualTo(new[] { ProcessingOutcome.Nack, ProcessingOutcome.RedeliverAfter(10), ProcessingOutcome.Nack, ProcessingOutcome.Nack }));
            Assert.That(errorContexts.ConvertAll(c => c.ImmediateProcessingFailures), Is.EqualTo(new[] { 1, 2, 1, 2 }));
            Assert.That(errorContexts.ConvertAll(c => c.DelayedDeliveriesPerformed), Is.EqualTo(new[] { 0, 0, 1, 1 }));
            Assert.That(errorContexts[1].Headers, Does.Not.ContainKey(Headers.DelayedRetries));
            Assert.That(errorContexts[2].Headers[Headers.DelayedRetries], Is.EqualTo("1"));
            Assert.That(errorContexts[2].Headers[Headers.DelayedRetriesTimestamp], Is.EqualTo(RetryTimestamp));
        });
    }

    [Test]
    public async Task DelayedRetry_InjectsHeadersIntoTheMessagePassedToThePipeline()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromSeconds(10), retries: "1"));
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Dictionary<string, string>? receivedHeaders = null;
        handler = context =>
        {
            receivedHeaders = context.Headers;
            return Task.CompletedTask;
        };
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.That(receivedHeaders![Headers.DelayedRetries], Is.EqualTo("1"));
    }

    [Test]
    public async Task DelayedRetry_RoundsDelayUpToWholeSeconds()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromMilliseconds(1200), retries: "1"));

        var outcome = await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.That(outcome, Is.EqualTo(ProcessingOutcome.RedeliverAfter(2)));
    }

    [Test]
    public async Task Success_ClearsRetryState()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromSeconds(10), retries: "1"));
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        handler = _ => Task.CompletedTask;
        var outcome = await processor.Process(Subscription, Message()).ConfigureAwait(false);

        handler = _ => throw new InvalidOperationException("Simulated failure");
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(errorContexts[^1].ImmediateProcessingFailures, Is.EqualTo(1));
            Assert.That(errorContexts[^1].Headers, Does.Not.ContainKey(Headers.DelayedRetries));
        });
    }

    [Test]
    public async Task HandledWithoutDelayedRetry_AcksAndClearsRetryState()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromSeconds(10), retries: "1"));
        errorHandlers.Enqueue(_ => ErrorHandleResult.Handled);
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        await processor.Process(Subscription, Message()).ConfigureAwait(false);
        var movedToError = await processor.Process(Subscription, Message()).ConfigureAwait(false);
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(movedToError, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(errorContexts[^1].ImmediateProcessingFailures, Is.EqualTo(1));
            Assert.That(errorContexts[^1].Headers, Does.Not.ContainKey(Headers.DelayedRetries));
        });
    }

    [Test]
    public async Task RetryState_IsTrackedPerSubscription()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromSeconds(10), retries: "1"));
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        await processor.Process(Subscription, Message()).ConfigureAwait(false);
        await processor.Process("other-subscription", Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(errorContexts[1].ImmediateProcessingFailures, Is.EqualTo(1));
            Assert.That(errorContexts[1].Headers, Does.Not.ContainKey(Headers.DelayedRetries));
        });
    }

    [Test]
    public async Task HandlerCancellation_WithoutShutdown_GoesThroughRecoverability()
    {
        var processor = CreateProcessor();
        handler = _ => throw new TaskCanceledException("Simulated timeout");
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        var outcome = await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Nack));
            Assert.That(errorContexts, Has.Count.EqualTo(1));
            Assert.That(errorContexts[0].ImmediateProcessingFailures, Is.EqualTo(1));
            Assert.That(errorContexts[0].Exception, Is.TypeOf<TaskCanceledException>());
        });
    }

    [Test]
    public async Task OnError_ReceivesHeadersAsReceived()
    {
        var processor = CreateProcessor();
        handler = context =>
        {
            context.Headers["custom"] = "modified";
            throw new InvalidOperationException("Simulated failure");
        };
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.That(errorContexts[0].Headers["custom"], Is.EqualTo("original"));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task RecoveringMarker_ExistsOnlyDuringOnError(bool recoverabilityThrows)
    {
        TransportTransaction? transaction = null;
        RecoveringMessage? marker = null;
        var markedDuringProcessing = false;
        var criticalErrors = 0;
        var processor = new MessageProcessor("satellite-input",
            (context, _) =>
            {
                transaction = context.TransportTransaction;
                markedDuringProcessing = transaction.TryGet(out RecoveringMessage? _);
                throw new InvalidOperationException("Simulated handler failure");
            },
            (context, _) =>
            {
                marker = context.TransportTransaction.Get<RecoveringMessage>();
                if (recoverabilityThrows)
                {
                    throw new InvalidOperationException("Simulated recoverability failure");
                }

                return Task.FromResult(ErrorHandleResult.Handled);
            },
            (_, _, _) => criticalErrors++, new RetryStateTracker());

        var outcome = await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(markedDuringProcessing, Is.False);
            Assert.That(marker, Is.EqualTo(new RecoveringMessage("satellite-input", "native-id", 1)));
            Assert.That(transaction!.TryGet(out RecoveringMessage? _), Is.False);
            Assert.That(criticalErrors, Is.EqualTo(recoverabilityThrows ? 1 : 0));
            Assert.That(outcome, Is.EqualTo(recoverabilityThrows ? ProcessingOutcome.Nack : ProcessingOutcome.Ack));
        });
    }

    MessageProcessor CreateProcessor() =>
        new(
            "input",
            (context, _) => handler(context),
            (context, _) =>
            {
                errorContexts.Add(context);
                return Task.FromResult(errorHandlers.Dequeue()(context));
            },
            (_, _, _) => Assert.Fail("Critical error raised"),
            new RetryStateTracker());

    // Simulates AckDeadlineDelayedRetry, which stores the retry in the transport transaction.
    static Func<ErrorContext, ErrorHandleResult> ScheduleDelayedRetry(TimeSpan delay, string retries) => context =>
    {
        context.TransportTransaction.Set(new PendingDelayedRetry(delay, new Dictionary<string, string>
        {
            [Headers.DelayedRetries] = retries,
            [Headers.DelayedRetriesTimestamp] = RetryTimestamp
        }));
        return ErrorHandleResult.Handled;
    };

    static PubsubMessage Message() => new()
    {
        MessageId = "native-id",
        Data = ByteString.CopyFromUtf8("{}"),
        Attributes = { ["custom"] = "original" }
    };
}