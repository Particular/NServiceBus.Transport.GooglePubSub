namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Faults;
using NUnit.Framework;

[TestFixture]
public class SubscriptionRetentionPolicyTests
{
    static readonly DateTimeOffset Now = new(2026, 10, 15, 12, 0, 0, TimeSpan.Zero);

    [TestCase(600)]
    [TestCase(86_399)]
    [TestCase(86_400)]
    public void Configure_RejectsRetentionAtOrBelowOneDay(int seconds)
    {
        var policy = CreatePolicy(new RecordingDispatcher());

        var exception = Assert.Throws<InvalidOperationException>(() => policy.Configure("input", Subscription(TimeSpan.FromSeconds(seconds))));

        Assert.That(exception!.Message, Does.Contain("input").And.Contain("greater than 24 hours"));
    }

    [TestCase(86_401)]
    [TestCase(604_800)]
    public void Configure_AcceptsRetentionOverOneDay(int seconds)
    {
        var policy = CreatePolicy(new RecordingDispatcher());
        policy.Configure("input", Subscription(TimeSpan.FromSeconds(seconds)));

        var budget = policy.ForMessage("input", Message());

        Assert.That(budget.ExpiresAt, Is.EqualTo(Now + TimeSpan.FromSeconds(seconds)));
    }

    [Test]
    public void Configure_RejectsMissingRetention()
    {
        var policy = CreatePolicy(new RecordingDispatcher());

        var exception = Assert.Throws<InvalidOperationException>(() => policy.Configure("input", new Subscription()));

        Assert.That(exception!.Message, Does.Contain("did not return message retention"));
    }

    [TestCase(34, false)]
    [TestCase(35, false)]
    [TestCase(36, true)]
    public void CanDelay_RequiresDelayPlusSafetyMargin(int remainingSeconds, bool expected)
    {
        var budget = new MessageRetention(Now.AddSeconds(remainingSeconds), new FixedTimeProvider(Now));

        Assert.That(budget.CanDelay(TimeSpan.FromSeconds(5)), Is.EqualTo(expected));
    }

    [Test]
    public void CanDelay_AccountsForRoundedAckDeadline()
    {
        var budget = new MessageRetention(Now.AddSeconds(31.5), new FixedTimeProvider(Now));

        Assert.That(budget.CanDelay(TimeSpan.FromSeconds(1.2)), Is.False);
    }

    [Test]
    public void CanDelay_RechecksTheClockAfterProcessing()
    {
        var clock = new FixedTimeProvider(Now);
        var budget = new MessageRetention(Now.AddSeconds(60), clock);
        Assert.That(budget.CanDelay(TimeSpan.FromSeconds(5)), Is.True);

        clock.Now = Now.AddSeconds(30);

        Assert.That(budget.CanDelay(TimeSpan.FromSeconds(5)), Is.False);
    }

    [Test]
    public void CanDelay_RejectsMissingPublishTime()
    {
        var policy = CreatePolicy(new RecordingDispatcher());
        policy.Configure("input", Subscription(TimeSpan.FromDays(7)));

        Assert.That(policy.ForMessage("input", new PubsubMessage()).CanDelay(TimeSpan.FromSeconds(5)), Is.False);
    }

    [Test]
    public void ForMessage_UsesEachSubscriptionsActualRetention()
    {
        var policy = CreatePolicy(new RecordingDispatcher());
        policy.Configure("short", Subscription(TimeSpan.FromDays(2)));
        policy.Configure("long", Subscription(TimeSpan.FromDays(7)));
        var message = Message();
        message.PublishTime = Timestamp.FromDateTimeOffset(Now.AddDays(-3));

        Assert.Multiple(() =>
        {
            Assert.That(policy.ForMessage("short", message).CanDelay(TimeSpan.FromSeconds(5)), Is.False);
            Assert.That(policy.ForMessage("long", message).CanDelay(TimeSpan.FromSeconds(5)), Is.True);
        });
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task Processor_ForwardsUnsafeRetryBeforeAcknowledging(bool publishFails, bool delayOverMax)
    {
        var dispatcher = new RecordingDispatcher { Fail = publishFails };
        var logger = new CapturingLogger();
        var policy = CreatePolicy(dispatcher, logger);
        policy.Configure("input", Subscription(TimeSpan.FromDays(7)));
        var message = Message();
        var delay = delayOverMax ? TimeSpan.FromSeconds(601) : TimeSpan.FromSeconds(5);
        if (!delayOverMax)
        {
            message.PublishTime = Timestamp.FromDateTimeOffset(Now.AddDays(-7).AddSeconds(35));
        }

        var criticalErrors = 0;
        Dictionary<string, string>? redeliveredHeaders = null;
        var processor = new MessageProcessor("input",
            (context, _) =>
            {
                if (redeliveredHeaders is not null)
                {
                    redeliveredHeaders = context.Headers;
                    return Task.CompletedTask;
                }

                throw new InvalidOperationException("Handler failed");
            },
            (context, _) =>
            {
                context.TransportTransaction.Set(new PendingDelayedRetry(delay, new Dictionary<string, string>
                {
                    [Headers.DelayedRetries] = "1",
                    [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(Now)
                }));
                return Task.FromResult(ErrorHandleResult.Handled);
            }, (_, _, _) => criticalErrors++, policy);

        var outcome = await processor.Process("input", message).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(publishFails ? ProcessingOutcome.Nack : ProcessingOutcome.Ack));
            Assert.That(criticalErrors, Is.EqualTo(publishFails ? 1 : 0));
            Assert.That(dispatcher.Operations, Has.Count.EqualTo(1));
            var sent = dispatcher.Operations[0];
            Assert.That(sent.Destination, Is.EqualTo("error"));
            Assert.That(sent.Message.MessageId, Is.EqualTo("native-id"));
            Assert.That(sent.Message.Body.ToArray(), Is.EqualTo(message.Data.ToByteArray()));
            Assert.That(sent.Message.Headers["custom"], Is.EqualTo("original"));
            Assert.That(sent.Message.Headers, Does.Not.ContainKey(Headers.DelayedRetries));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.FailedQ], Is.EqualTo("input"));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(InvalidOperationException).FullName));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.Message], Is.EqualTo("Handler failed"));
            Assert.That(sent.Properties.DelayDeliveryWith, Is.Null);
            Assert.That(logger.Warnings.Single(), Does.Contain("native-id").And.Contain(delayOverMax ? "600 seconds" : "remaining Pub/Sub retention"));
        });

        redeliveredHeaders = [];
        await processor.Process("input", Message()).ConfigureAwait(false);
        Assert.That(redeliveredHeaders, Does.Not.ContainKey(Headers.DelayedRetries), "An unsafe retry must not advance the retry state");
    }

    static SubscriptionRetentionPolicy CreatePolicy(IMessageDispatcher dispatcher, ILogger? logger = null) =>
        new("error", dispatcher, logger ?? NullLogger.Instance, new FixedTimeProvider(Now));

    static Subscription Subscription(TimeSpan retention) => new() { MessageRetentionDuration = Duration.FromTimeSpan(retention) };

    static PubsubMessage Message() => new()
    {
        MessageId = "native-id",
        PublishTime = Timestamp.FromDateTimeOffset(Now),
        Data = ByteString.CopyFromUtf8("original body"),
        Attributes = { ["custom"] = "original" }
    };

    sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = now;

        public override DateTimeOffset GetUtcNow() => Now;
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
}