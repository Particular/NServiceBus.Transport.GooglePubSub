namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using NServiceBus.Faults;
using NUnit.Framework;

[TestFixture]
public class SubscriptionDeadLetterPolicyTests
{
    static readonly DefaultPolicyRetries DefaultRetries = new(5, 3);

    [Test]
    public void ForDelivery_WithoutDeadLetterPolicy_IsNeverTheLastDelivery()
    {
        var policy = CreatePolicy(new CapturingLogger());
        policy.Configure("input", new Subscription());

        Assert.Multiple(() =>
        {
            Assert.That(policy.ForDelivery("input", 0), Is.Null);
            Assert.That(policy.ForDelivery("input", 100), Is.Null);
            Assert.That(policy.ForDelivery("never-configured", 100), Is.Null);
        });
    }

    [Test]
    public void ForDelivery_WithDeadLetterPolicyWithoutTopic_IsNeverTheLastDelivery()
    {
        var policy = CreatePolicy(new CapturingLogger());
        policy.Configure("input", new Subscription { DeadLetterPolicy = new DeadLetterPolicy { MaxDeliveryAttempts = 5 } });

        Assert.That(policy.ForDelivery("input", 5), Is.Null);
    }

    [TestCase(10, 0, false)]
    [TestCase(10, 9, false)]
    [TestCase(10, 10, true)]
    [TestCase(10, 11, true)]
    [TestCase(0, 4, false)]
    [TestCase(0, 5, true)]
    public void ForDelivery_IsTheLastDeliveryFromMaxDeliveryAttempts(int maxDeliveryAttempts, int deliveryAttempt, bool expected)
    {
        var policy = CreatePolicy(new CapturingLogger());
        policy.Configure("input", WithDeadLetterPolicy(maxDeliveryAttempts));

        var lastDelivery = policy.ForDelivery("input", deliveryAttempt);

        var effectiveMax = maxDeliveryAttempts == 0 ? 5 : maxDeliveryAttempts;
        Assert.That(lastDelivery, expected ? Is.EqualTo(new LastDelivery("input", effectiveMax, 24)) : Is.Null);
    }

    [Test]
    public void ForDelivery_WithoutCoreSettings_LeavesTheLastDeliveryToPubSub()
    {
        var logger = new CapturingLogger();
        var policy = CreatePolicy(logger, defaultPolicyRetries: null);
        policy.Configure("input", WithDeadLetterPolicy(5));

        Assert.Multiple(() =>
        {
            Assert.That(policy.ForDelivery("input", 5), Is.Null);
            Assert.That(policy.ForDelivery("input", 6), Is.Null);
            Assert.That(logger.Warnings, Has.Exactly(1).Contains("did not forward"), "The missing roles warning does not need core settings");
        });
    }

    [Test]
    public void ForDelivery_AboveMax_WarnsAboutMissingRolesOncePerSubscription()
    {
        var logger = new CapturingLogger();
        var policy = CreatePolicy(logger);
        policy.Configure("first", WithDeadLetterPolicy(5));
        policy.Configure("second", WithDeadLetterPolicy(5));

        policy.ForDelivery("first", 5);
        policy.ForDelivery("first", 6);
        policy.ForDelivery("first", 7);
        policy.ForDelivery("second", 8);
        policy.ForDelivery("second", 6);

        var warnings = logger.Warnings.Where(warning => warning.Contains("did not forward")).ToArray();
        Assert.Multiple(() =>
        {
            Assert.That(warnings, Has.Length.EqualTo(2));
            Assert.That(warnings[0], Does.Contain("'first'").And.Contain("delivery attempt 6").And.Contain("roles/pubsub.publisher").And.Contain("roles/pubsub.subscriber"));
            Assert.That(warnings[1], Does.Contain("'second'").And.Contain("delivery attempt 8"));
        });
    }

    [TestCase(0, 0, 5, false)]
    [TestCase(5, 3, 23, true)]
    [TestCase(5, 3, 24, false)]
    [TestCase(1, 1, 0, false)]
    [TestCase(2, 2, 0, true)]
    public void Configure_WarnsWhenMaxDeliveryAttemptsIsBelowDefaultPolicy(int immediateRetries, int delayedRetries, int maxDeliveryAttempts, bool warns)
    {
        var logger = new CapturingLogger();
        var retries = new DefaultPolicyRetries(immediateRetries, delayedRetries);
        var policy = CreatePolicy(logger, retries);

        policy.Configure("input", WithDeadLetterPolicy(maxDeliveryAttempts));

        var effectiveMax = maxDeliveryAttempts == 0 ? 5 : maxDeliveryAttempts;
        Assert.That(logger.Warnings, warns
            ? Has.Exactly(1).Contains("'input'").And.Contains($"MaxDeliveryAttempts of {effectiveMax},").And.Contains($"needs {retries.DeliveryAttempts} delivery attempts")
            : Is.Empty);
    }

    [Test]
    public void Configure_WarnsOncePerSubscription()
    {
        var logger = new CapturingLogger();
        var policy = CreatePolicy(logger);

        policy.Configure("input", WithDeadLetterPolicy(5));
        policy.Configure("input", WithDeadLetterPolicy(5));
        policy.Configure("other", WithDeadLetterPolicy(5));

        Assert.That(logger.Warnings.ToArray(), Has.Length.EqualTo(2));
    }

    [Test]
    public void Configure_WithoutCoreSettings_DoesNotWarn()
    {
        var logger = new CapturingLogger();
        var policy = CreatePolicy(logger, defaultPolicyRetries: null);

        policy.Configure("input", WithDeadLetterPolicy(5));

        Assert.That(logger.Warnings, Is.Empty);
    }

    [TestCase(5, 3, 24)]
    [TestCase(0, 0, 1)]
    [TestCase(0, 3, 4)]
    [TestCase(int.MaxValue, int.MaxValue, int.MaxValue)]
    public void DefaultPolicyRetries_NeedOneAttemptPerImmediateRetryForEachDelayedRetry(int immediateRetries, int delayedRetries, int expected) =>
        Assert.That(new DefaultPolicyRetries(immediateRetries, delayedRetries).DeliveryAttempts, Is.EqualTo(expected));

    [TestCase(false)]
    [TestCase(true)]
    public async Task Processor_OnLastDelivery_MovesSatelliteRetryToError(bool delayedRetry)
    {
        var dispatcher = new RecordingDispatcher();
        var logger = new CapturingLogger();
        var policy = CreatePolicy(logger, dispatcher: dispatcher);
        policy.Configure("input", WithDeadLetterPolicy(5));
        var processor = CreateSatelliteProcessor(policy, logger, delayedRetry);

        var outcome = await processor.Process("input", Message(), deliveryAttempt: 5).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            var sent = dispatcher.Operations.Single();
            Assert.That(sent.Destination, Is.EqualTo("error"));
            Assert.That(sent.Message.MessageId, Is.EqualTo("native-id"));
            Assert.That(sent.Message.Body.ToArray(), Is.EqualTo(Message().Data.ToByteArray()));
            Assert.That(sent.Message.Headers["custom"], Is.EqualTo("original"));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.FailedQ], Is.EqualTo("input"));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.ExceptionType], Is.EqualTo(typeof(InvalidOperationException).FullName));
            Assert.That(sent.Message.Headers[FaultsHeaderKeys.Message], Is.EqualTo("Handler failed"));
            Assert.That(sent.Message.Headers, Does.Not.ContainKey(Headers.DelayedRetries));
            Assert.That(sent.Properties.DelayDeliveryWith, Is.Null);
            Assert.That(logger.Warnings.Single(warning => warning.Contains("instead of performing")), Does.Contain("native-id")
                .And.Contain("'error'")
                .And.Contain(delayedRetry ? "delayed retry of 00:00:10" : "immediate retry")
                .And.Contain("'input'")
                .And.Contain("MaxDeliveryAttempts of 5,")
                .And.Contain("to 24"));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task Processor_BeforeLastDelivery_RetriesSatellite(bool delayedRetry)
    {
        var dispatcher = new RecordingDispatcher();
        var policy = CreatePolicy(new CapturingLogger(), dispatcher: dispatcher);
        policy.Configure("input", WithDeadLetterPolicy(5));
        var processor = CreateSatelliteProcessor(policy, new CapturingLogger(), delayedRetry);

        var outcome = await processor.Process("input", Message(), deliveryAttempt: 4).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(delayedRetry ? ProcessingOutcome.RedeliverAfter(10) : ProcessingOutcome.Nack));
            Assert.That(dispatcher.Operations, Is.Empty);
        });
    }

    [Test]
    public async Task Processor_OnLastDelivery_LeavesHandledMessageToRecoverability()
    {
        var dispatcher = new RecordingDispatcher();
        var policy = CreatePolicy(new CapturingLogger(), dispatcher: dispatcher);
        policy.Configure("input", WithDeadLetterPolicy(5));
        var processor = TestMessageProcessor.Create("input",
            (_, _) => throw new InvalidOperationException("Handler failed"),
            (_, _) => Task.FromResult(ErrorHandleResult.Handled),
            (_, _, _) => Assert.Fail("Critical error raised"),
            new CapturingLogger(),
            UnexpectedErrorQueue.Instance,
            deadLetterPolicy: policy);

        var outcome = await processor.Process("input", Message(), deliveryAttempt: 5).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Ack));
            Assert.That(dispatcher.Operations, Is.Empty);
        });
    }

    [Test]
    public async Task Processor_OnLastDelivery_RaisesCriticalErrorWhenTheMoveFails()
    {
        var dispatcher = new RecordingDispatcher { Fail = true };
        var policy = CreatePolicy(new CapturingLogger(), dispatcher: dispatcher);
        policy.Configure("input", WithDeadLetterPolicy(5));
        var criticalErrors = 0;
        var processor = TestMessageProcessor.Create("input",
            (_, _) => throw new InvalidOperationException("Handler failed"),
            (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired),
            (_, _, _) => criticalErrors++,
            new CapturingLogger(),
            UnexpectedErrorQueue.Instance,
            deadLetterPolicy: policy);

        var outcome = await processor.Process("input", Message(), deliveryAttempt: 5).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(outcome, Is.EqualTo(ProcessingOutcome.Nack));
            Assert.That(criticalErrors, Is.EqualTo(1));
        });
    }

    static MessageProcessor CreateSatelliteProcessor(SubscriptionDeadLetterPolicy policy, CapturingLogger logger, bool delayedRetry) =>
        TestMessageProcessor.Create("input",
            (_, _) => throw new InvalidOperationException("Handler failed"),
            (context, _) =>
            {
                if (!delayedRetry)
                {
                    return Task.FromResult(ErrorHandleResult.RetryRequired);
                }

                // Simulates the dispatcher capturing a satellite's delayed retry.
                context.TransportTransaction.Set(new PendingDelayedRetry(TimeSpan.FromSeconds(10), new Dictionary<string, string>(context.Headers)
                {
                    [Headers.DelayedRetries] = "1",
                    [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.UtcNow)
                }));
                return Task.FromResult(ErrorHandleResult.Handled);
            },
            (_, _, _) => Assert.Fail("Critical error raised"),
            logger,
            UnexpectedErrorQueue.Instance,
            deadLetterPolicy: policy);

    static SubscriptionDeadLetterPolicy CreatePolicy(CapturingLogger logger, RecordingDispatcher? dispatcher = null) =>
        CreatePolicy(logger, DefaultRetries, dispatcher);

    static SubscriptionDeadLetterPolicy CreatePolicy(CapturingLogger logger, DefaultPolicyRetries? defaultPolicyRetries, RecordingDispatcher? dispatcher = null) =>
        new(new ManualErrorQueueMove("error", dispatcher ?? new RecordingDispatcher(), TimeProvider.System), logger, defaultPolicyRetries);

    static Subscription WithDeadLetterPolicy(int maxDeliveryAttempts) => new()
    {
        MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7)),
        DeadLetterPolicy = new DeadLetterPolicy
        {
            DeadLetterTopic = "projects/project/topics/dead-letter",
            MaxDeliveryAttempts = maxDeliveryAttempts
        }
    };

    // Published now, so subscription retention leaves room for a delayed retry.
    static PubsubMessage Message() => new()
    {
        MessageId = "native-id",
        Data = ByteString.CopyFromUtf8("original body"),
        Attributes = { ["custom"] = "original" },
        PublishTime = Timestamp.FromDateTimeOffset(DateTimeOffset.UtcNow)
    };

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