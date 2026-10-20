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
    public async Task Success_ClearsRetryState()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        handler = _ => Task.CompletedTask;
        var outcome = await processor.Process(Subscription, Message()).ConfigureAwait(false);

        handler = _ => throw new InvalidOperationException("Simulated failure");
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(errorContexts[^1].ImmediateProcessingFailures, Is.EqualTo(1), "Failure count should restart after a success, not keep accumulating");
        });
    }

    [Test]
    public async Task Handled_AcksAndClearsRetryState()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(_ => ErrorHandleResult.Handled);
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        var movedToError = await processor.Process(Subscription, Message()).ConfigureAwait(false);
        await processor.Process(Subscription, Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(movedToError, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(errorContexts[^1].ImmediateProcessingFailures, Is.EqualTo(1), "Failure count should restart after a Handled result, not keep accumulating");
        });
    }

    [Test]
    public async Task RetryState_IsTrackedPerSubscription()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);
        errorHandlers.Enqueue(_ => ErrorHandleResult.RetryRequired);

        await processor.Process(Subscription, Message()).ConfigureAwait(false);
        await processor.Process("other-subscription", Message()).ConfigureAwait(false);

        Assert.That(errorContexts[1].ImmediateProcessingFailures, Is.EqualTo(1), "A different subscription id should have its own, independent failure count");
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

    MessageProcessor CreateProcessor() =>
        new(
            "input",
            (context, _) => handler(context),
            (context, _) =>
            {
                errorContexts.Add(context);
                return Task.FromResult(errorHandlers.Dequeue()(context));
            },
            (_, _, _) => Assert.Fail("Critical error raised"));

    static PubsubMessage Message() => new()
    {
        MessageId = "native-id",
        Data = ByteString.CopyFromUtf8("{}"),
        Attributes = { ["custom"] = "original" }
    };
}
