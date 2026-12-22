namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Faults;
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
    public async Task ContentTypeAttribute_ReachesThePipelineAndRecoverabilityAsContentTypeHeader()
    {
        var processor = CreateProcessor();
        errorHandlers.Enqueue(_ => ErrorHandleResult.Handled);
        Dictionary<string, string>? pipelineHeaders = null;
        handler = context =>
        {
            pipelineHeaders = new Dictionary<string, string>(context.Headers);
            throw new InvalidOperationException("Simulated failure");
        };
        var message = Message();
        message.Attributes[PubSubMessageMapper.ContentTypeAttribute] = "application/cloudevents+json";

        await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(pipelineHeaders![Headers.ContentType], Is.EqualTo("application/cloudevents+json"));
            Assert.That(errorContexts.Single().Headers[Headers.ContentType], Is.EqualTo("application/cloudevents+json"));
        });
    }

    [Test]
    public async Task DelayedRetries_ReplaceHeadersWithSnapshotsAcrossRedeliveries()
    {
        var processor = CreateProcessor();
        var message = Message();
        message.Attributes["removed-by-core"] = "original";
        var receivedHeaders = new List<Dictionary<string, string>>();
        handler = context =>
        {
            receivedHeaders.Add(new Dictionary<string, string>(context.Headers));
            context.Headers["pipeline-only"] = "must not persist";
            context.Headers["custom"] = "failed pipeline mutation";
            return receivedHeaders.Count < 3
                ? Task.FromException(new InvalidOperationException("Simulated failure"))
                : Task.CompletedTask;
        };
        errorHandlers.Enqueue(context =>
        {
            var retryHeaders = new Dictionary<string, string>(context.Headers)
            {
                ["custom"] = "updated by core",
                ["future-core-header"] = "added by core"
            };
            retryHeaders.Remove("removed-by-core");
            return ScheduleDelayedRetry(TimeSpan.FromSeconds(5), "1", retryHeaders)(context);
        });
        errorHandlers.Enqueue(ScheduleDelayedRetry(TimeSpan.FromSeconds(10), "2"));

        var first = await processor.Process(Subscription, message).ConfigureAwait(false);
        var second = await processor.Process(Subscription, message).ConfigureAwait(false);
        var third = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(first, Is.EqualTo(ProcessingOutcome.RedeliverAfter(5)));
            Assert.That(second, Is.EqualTo(ProcessingOutcome.RedeliverAfter(10)));
            Assert.That(third, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(receivedHeaders[0]["custom"], Is.EqualTo("original"));
            Assert.That(receivedHeaders[0]["removed-by-core"], Is.EqualTo("original"));
            for (var delivery = 1; delivery < 3; delivery++)
            {
                Assert.That(receivedHeaders[delivery]["custom"], Is.EqualTo("updated by core"));
                Assert.That(receivedHeaders[delivery]["future-core-header"], Is.EqualTo("added by core"));
                Assert.That(receivedHeaders[delivery], Does.Not.ContainKey("removed-by-core"));
                Assert.That(receivedHeaders[delivery], Does.Not.ContainKey("pipeline-only"));
                Assert.That(receivedHeaders[delivery][Headers.DelayedRetries], Is.EqualTo(delivery.ToString()));
            }

            Assert.That(errorContexts[1].Headers["custom"], Is.EqualTo("updated by core"));
            Assert.That(errorContexts[1].Headers, Does.Not.ContainKey("pipeline-only"));
            Assert.That(message.Attributes["custom"], Is.EqualTo("original"));
            Assert.That(message.Attributes["removed-by-core"], Is.EqualTo("original"));
        });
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
            Assert.That(errorContexts[^1].ImmediateProcessingFailures, Is.EqualTo(1), "Failure count should restart after a success, not keep accumulating");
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
            Assert.That(errorContexts[^1].ImmediateProcessingFailures, Is.EqualTo(1), "Failure count should restart after a Handled result, not keep accumulating");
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
            Assert.That(errorContexts[1].ImmediateProcessingFailures, Is.EqualTo(1), "A different subscription id should have its own, independent failure count");
            Assert.That(errorContexts[1].Headers, Does.Not.ContainKey(Headers.DelayedRetries));
        });
    }

    [Test]
    public async Task FailedAcknowledgement_AcknowledgesRedeliveryWithoutProcessing()
    {
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };
        var processor = CreateProcessor();

        processor.RecordFailedAcknowledgement(Subscription, "native-id");
        var redelivered = await processor.Process(Subscription, Message()).ConfigureAwait(false);
        var otherSubscription = await processor.Process("other-subscription", Message()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(redelivered, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(otherSubscription, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(1), "Only the message on the other subscription should be processed");
            Assert.That(errorContexts, Is.Empty);
        });
    }

    [Test]
    public void RetryState_EvictsLeastRecentlyUsedEntriesAtCapacity()
    {
        var tracker = new RetryStateTracker(capacity: 10);
        tracker.RecordFailure(Subscription, "first");

        for (var i = 0; i < 100; i++)
        {
            tracker.RecordFailure(Subscription, $"message-{i}");
        }

        Assert.That(tracker.RecordFailure(Subscription, "first"), Is.EqualTo(1), "The evicted entry should restart its count");
    }

    [Test]
    public void RetryState_KeepsRecentlyUsedEntries()
    {
        var tracker = new RetryStateTracker(capacity: 10);

        for (var i = 0; i < 100; i++)
        {
            tracker.RecordFailure(Subscription, "recent");
            tracker.RecordFailure(Subscription, $"message-{i}");
        }

        Assert.That(tracker.RecordFailure(Subscription, "recent"), Is.EqualTo(101));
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

    [TestCase(false)]
    [TestCase(true)]
    public async Task RecoveringMarker_ExistsOnlyDuringOnError(bool recoverabilityThrows)
    {
        TransportTransaction? transaction = null;
        RecoveringMessage? marker = null;
        var markedDuringProcessing = false;
        var criticalErrors = 0;
        var processor = TestMessageProcessor.Create("satellite-input",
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
            (_, _, _) => criticalErrors++,
            NullLogger.Instance,
            UnexpectedErrorQueue.Instance);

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

    static readonly DateTimeOffset Published = new(2026, 11, 18, 12, 0, 0, TimeSpan.Zero);

    [Test]
    public async Task Process_TimeToBeReceivedExpired_DiscardsWithoutProcessing()
    {
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };
        var clock = new FixedTimeProvider(Published + TimeSpan.FromMinutes(1) + TimeSpan.FromTicks(1));
        var processor = CreateProcessor(clock);
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Published);
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = TimeSpan.FromMinutes(1).ToString("c");

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(0));
            Assert.That(errorContexts, Is.Empty);
        });
    }

    [Test]
    public async Task Process_TimeToBeReceivedExactlyAtBoundary_IsNotExpired()
    {
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };
        var clock = new FixedTimeProvider(Published + TimeSpan.FromMinutes(1));
        var processor = CreateProcessor(clock);
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Published);
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = TimeSpan.FromMinutes(1).ToString("c");

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(1), "Elapsed time equal to TimeToBeReceived has not yet expired.");
        });
    }

    [Test]
    public async Task Process_TimeToBeReceivedNotExpired_ProcessesAndStripsAttribute()
    {
        Dictionary<string, string>? receivedHeaders = null;
        handler = context =>
        {
            receivedHeaders = context.Headers;
            return Task.CompletedTask;
        };
        var clock = new FixedTimeProvider(Published);
        var processor = CreateProcessor(clock);
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Published);
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = TimeSpan.FromMinutes(5).ToString("c");

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(receivedHeaders, Does.Not.ContainKey(PubSubMessageMapper.TimeToBeReceivedAttribute));
        });
    }

    [Test]
    public async Task Process_LocalClockAheadButServerClockOffsetCorrectsIt_ProcessesNormally()
    {
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };

        // The local clock runs 2 seconds ahead of Pub/Sub's. Without correction, a message published
        // at this moment would already look 2 seconds old, past its 1-second TimeToBeReceived.
        var clock = new FixedTimeProvider(Published + TimeSpan.FromSeconds(2));
        var serverClockOffset = new ServerClockOffset(clock);
        serverClockOffset.Record(new Metadata { { "date", Published.ToString("r", CultureInfo.InvariantCulture) } });

        var processor = CreateProcessor(clock, serverClockOffset: serverClockOffset);
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Published);
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = TimeSpan.FromSeconds(1).ToString("c");

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(1), "Corrected for the measured 2-second drift, the message has not expired.");
        });
    }

    [Test]
    public async Task Process_TimeToBeReceivedWithoutPublishTime_ProcessesNormally()
    {
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };
        var processor = CreateProcessor();
        var message = Message();
        message.PublishTime = null;
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = TimeSpan.FromSeconds(1).ToString("c");

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Process_TimeToBeReceivedUnparseable_ProcessesNormally()
    {
        // A non-NServiceBus publisher, or a future format change, could write a value TimeSpan can't parse.
        // Failing open matches the behavior for a missing PublishTime, instead of throwing out of Process.
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };
        var processor = CreateProcessor();
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Published);
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = "not-a-timespan";

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(1));
        });
    }

    [Test]
    public async Task Process_TimeToBeReceivedVeryLarge_DoesNotOverflow()
    {
        // The dispatcher only rejects exactly TimeSpan.MaxValue, so a very large but finite value can
        // still reach here. Adding it to PublishTime would overflow DateTimeOffset; subtracting avoids that.
        var handlerInvocations = 0;
        handler = _ =>
        {
            handlerInvocations++;
            return Task.CompletedTask;
        };
        var clock = new FixedTimeProvider(Published);
        var processor = CreateProcessor(clock);
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Published);
        message.Attributes[PubSubMessageMapper.TimeToBeReceivedAttribute] = TimeSpan.FromDays(3_000_000).ToString("c");

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvocations, Is.EqualTo(1));
        });
    }

    // Behavior common to every unreadable message (Ack, OnMessage/OnError never called, one dispatch to
    // the error queue) is covered for all three FromPubsubMessage failure causes by
    // UnreadableMessage_AnyMappingFailure_MovesToErrorQueueWithoutCallingOnMessageOrOnError. This test is
    // about the content of the error queue copy specifically.
    [Test]
    public async Task UnreadableMessage_BuildsErrorQueueCopyWithTransformedHeaders()
    {
        var dispatcher = new RecordingDispatcher();
        var processor = CreateProcessor(errorQueue: new ManualErrorQueueMove("error", dispatcher, TimeProvider.System));

        await processor.Process(Subscription, UnreadableMessage()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            var sent = dispatcher.Operations.Single();
            Assert.That(sent.Destination, Is.EqualTo("error"));
            Assert.That(sent.Message.MessageId, Is.EqualTo("native-id"));
            Assert.That(sent.Message.Body.ToArray(), Is.EqualTo(UnreadableMessage().Data.ToByteArray()));
            Assert.That(sent.Message.Headers["custom"], Is.EqualTo("original"), "Unrelated attributes carry over unchanged");
            Assert.That(sent.Message.Headers, Does.Not.ContainKey(PubSubMessageMapper.OverflowHeadersLengthAttribute));
            Assert.That(sent.Message.Headers, Does.Not.ContainKey(PubSubMessageMapper.TimeToBeReceivedAttribute));
            Assert.That(sent.Message.Headers[PubSubMessageMapper.UnreadableOverflowHeadersLengthAttribute], Is.EqualTo("not-a-number"));
            Assert.That(sent.Message.Headers[Headers.MessageId], Is.EqualTo("native-id"));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.FailedQ], Is.EqualTo("input"));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(FormatException).FullName));
        });
    }

    [TestCaseSource(nameof(UnreadableMessages))]
    public async Task UnreadableMessage_AnyMappingFailure_MovesToErrorQueueWithoutCallingOnMessageOrOnError(PubsubMessage message)
    {
        var handlerInvoked = false;
        handler = _ =>
        {
            handlerInvoked = true;
            return Task.CompletedTask;
        };
        var dispatcher = new RecordingDispatcher();
        var processor = CreateProcessor(errorQueue: new ManualErrorQueueMove("error", dispatcher, TimeProvider.System));

        var outcome = await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(handlerInvoked, Is.False);
            Assert.That(errorContexts, Is.Empty);
            Assert.That(dispatcher.Operations, Has.Count.EqualTo(1));
            Assert.That(dispatcher.Operations.Single().Destination, Is.EqualTo("error"));
        });
    }

    // FromPubsubMessage throws for three reasons; see docs/decisions/2026-11-18-unreadable-messages.md.
    static IEnumerable<TestCaseData> UnreadableMessages()
    {
        yield return new TestCaseData(UnreadableMessage()).SetName("{m}(OverflowHeadersLength is not a decimal number)");

        yield return new TestCaseData(new PubsubMessage
        {
            MessageId = "native-id",
            Data = ByteString.CopyFromUtf8("{}"),
            Attributes = { [PubSubMessageMapper.OverflowHeadersLengthAttribute] = "999999" }
        }).SetName("{m}(OverflowHeadersLength exceeds the size of Data)");

        var invalidJson = "[1,2]"u8.ToArray();
        var data = new byte[invalidJson.Length + 2];
        invalidJson.CopyTo(data, 0);
        "{}"u8.CopyTo(data.AsSpan(invalidJson.Length));
        yield return new TestCaseData(new PubsubMessage
        {
            MessageId = "native-id",
            Data = ByteString.CopyFrom(data),
            Attributes = { [PubSubMessageMapper.OverflowHeadersLengthAttribute] = invalidJson.Length.ToString() }
        }).SetName("{m}(the JSON at the start of Data is not a JSON object)");
    }

    [Test]
    public async Task UnreadableMessage_FaultHeadersOverflow_RoundTripsThroughRealSerialization()
    {
        // RecordingDispatcher captures the OutgoingMessage as built, bypassing ToPubsubMessage entirely, so
        // this exercises the real mapper to confirm it, not just MoveUnreadable's own output, round-trips.
        var dispatcher = new RecordingDispatcher();
        var errorQueue = new ManualErrorQueueMove("error", dispatcher, TimeProvider.System);
        var exception = new InvalidOperationException(new string('x', 5_000));

        await errorQueue.MoveUnreadable("input", UnreadableMessage(), exception).ConfigureAwait(false);

        var wireMessage = PubSubMessageMapper.ToPubsubMessage(dispatcher.Operations.Single());
        var (receivedHeaders, receivedBody) = PubSubMessageMapper.FromPubsubMessage(wireMessage);

        Assert.Multiple(() =>
        {
            Assert.That(wireMessage.Attributes, Contains.Key(PubSubMessageMapper.OverflowHeadersLengthAttribute),
                "The oversized fault headers should overflow into the body, the same as any other message");
            Assert.That(receivedBody.ToArray(), Is.EqualTo(UnreadableMessage().Data.ToByteArray()),
                "The original unreadable message's raw body must still come through unchanged");
            Assert.That(receivedHeaders[FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(InvalidOperationException).FullName));
            Assert.That(receivedHeaders[FaultsHeaderKeys.Message], Is.EqualTo(exception.Message));
            Assert.That(receivedHeaders[PubSubMessageMapper.UnreadableOverflowHeadersLengthAttribute], Is.EqualTo("not-a-number"));
        });
    }

    [Test]
    public async Task UnreadableMessage_LogsOnceAtError()
    {
        var logger = new CapturingLogger();
        var dispatcher = new RecordingDispatcher();
        var processor = TestMessageProcessor.Create("input",
            (_, _) => throw new InvalidOperationException("Must not be called"),
            (_, _) => throw new InvalidOperationException("Must not be called"),
            (_, _, _) => Assert.Fail("Critical error raised"),
            logger,
            new ManualErrorQueueMove("error", dispatcher, TimeProvider.System));

        await processor.Process(Subscription, UnreadableMessage()).ConfigureAwait(false);

        Assert.That(logger.Errors.Single(), Does.Contain("native-id").And.Contain(Subscription));
    }

    [Test]
    public async Task UnreadableMessage_MessageIdHeaderAlreadyPresent_IsNotOverwritten()
    {
        var dispatcher = new RecordingDispatcher();
        var processor = CreateProcessor(errorQueue: new ManualErrorQueueMove("error", dispatcher, TimeProvider.System));
        var message = UnreadableMessage();
        message.Attributes[Headers.MessageId] = "sender-assigned-id";

        await processor.Process(Subscription, message).ConfigureAwait(false);

        Assert.That(dispatcher.Operations.Single().Message.Headers[Headers.MessageId], Is.EqualTo("sender-assigned-id"));
    }

    [Test]
    public async Task UnreadableMessage_AlreadyAcknowledged_DoesNotMoveAgain()
    {
        var dispatcher = new RecordingDispatcher();
        var processor = CreateProcessor(errorQueue: new ManualErrorQueueMove("error", dispatcher, TimeProvider.System));
        processor.RecordFailedAcknowledgement(Subscription, "native-id");

        var outcome = await processor.Process(Subscription, UnreadableMessage()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(dispatcher.Operations, Is.Empty);
        });
    }

    [Test]
    public async Task UnreadableMessage_MoveFails_RaisesCriticalErrorAndRedeliversAfter10Seconds()
    {
        var dispatcher = new RecordingDispatcher { Fail = true };
        var criticalErrors = 0;
        var processor = TestMessageProcessor.Create("input",
            (_, _) => throw new InvalidOperationException("Must not be called"),
            (_, _) => throw new InvalidOperationException("Must not be called"),
            (_, _, _) => criticalErrors++,
            NullLogger.Instance,
            new ManualErrorQueueMove("error", dispatcher, TimeProvider.System));

        var outcome = await processor.Process(Subscription, UnreadableMessage()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.RedeliverAfter(10)));
            Assert.That(criticalErrors, Is.EqualTo(1));
        });
    }

    sealed class RecordingDispatcher : IMessageDispatcher
    {
        public List<UnicastTransportOperation> Operations { get; } = [];
        public bool Fail { get; init; }

        public Task Dispatch(TransportOperations outgoingMessages, TransportTransaction transaction, CancellationToken cancellationToken = default)
        {
            Operations.AddRange(outgoingMessages.UnicastTransportOperations);
            return Fail ? Task.FromException(new InvalidOperationException("Error queue unavailable")) : Task.CompletedTask;
        }
    }

    static PubsubMessage UnreadableMessage() => new()
    {
        MessageId = "native-id",
        Data = ByteString.CopyFromUtf8("{}"),
        Attributes =
        {
            ["custom"] = "original",
            [PubSubMessageMapper.OverflowHeadersLengthAttribute] = "not-a-number",
            [PubSubMessageMapper.TimeToBeReceivedAttribute] = "00:01:00"
        }
    };

    MessageProcessor CreateProcessor(TimeProvider? timeProvider = null, ManualErrorQueueMove? errorQueue = null, ServerClockOffset? serverClockOffset = null) =>
        TestMessageProcessor.Create(
            "input",
            (context, _) => handler(context),
            (context, _) =>
            {
                errorContexts.Add(context);
                return Task.FromResult(errorHandlers.Dequeue()(context));
            },
            (_, _, _) => Assert.Fail("Critical error raised"),
            NullLogger.Instance,
            errorQueue ?? UnexpectedErrorQueue.Instance,
            timeProvider: timeProvider,
            serverClockOffset: serverClockOffset);

    sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    // Simulates AckDeadlineDelayedRetry, which stores the retry in the transport transaction.
    static Func<ErrorContext, ErrorHandleResult> ScheduleDelayedRetry(TimeSpan delay, string retries, Dictionary<string, string>? retryHeaders = null) => context =>
    {
        var snapshot = new Dictionary<string, string>(retryHeaders ?? context.Headers)
        {
            [Headers.DelayedRetries] = retries,
            [Headers.DelayedRetriesTimestamp] = RetryTimestamp
        };
        context.TransportTransaction.Set(AckDeadlineDelayedRetry.CreatePendingRetry(delay,
            new OutgoingMessage(context.MessageId, snapshot, context.Body)));
        return ErrorHandleResult.Handled;
    };

    // Published now, so subscription retention leaves room for a delayed retry.
    static PubsubMessage Message() => new()
    {
        MessageId = "native-id",
        Data = ByteString.CopyFromUtf8("{}"),
        Attributes = { ["custom"] = "original" },
        PublishTime = Timestamp.FromDateTimeOffset(DateTimeOffset.UtcNow)
    };
}