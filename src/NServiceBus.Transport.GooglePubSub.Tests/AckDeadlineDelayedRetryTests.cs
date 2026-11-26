namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Pipeline;
using NUnit.Framework;

[TestFixture]
public class AckDeadlineDelayedRetryTests
{
    [Test]
    public async Task Behavior_ReplacesDelayedRetry()
    {
        var context = new FakeRecoverabilityContext(RecoverabilityAction.DelayedRetry(TimeSpan.FromSeconds(10)));

        await CreateBehavior().Invoke(context, () => Task.CompletedTask).ConfigureAwait(false);

        Assert.That(context.RecoverabilityAction, Is.TypeOf<AckDeadlineDelayedRetry>());
        Assert.That(((DelayedRetry)context.RecoverabilityAction).Delay, Is.EqualTo(TimeSpan.FromSeconds(10)));
    }

    [Test]
    public async Task Behavior_AcceptsMaxDelay()
    {
        var context = new FakeRecoverabilityContext(RecoverabilityAction.DelayedRetry(TimeSpan.FromSeconds(600)));

        await CreateBehavior().Invoke(context, () => Task.CompletedTask).ConfigureAwait(false);

        Assert.That(context.RecoverabilityAction, Is.TypeOf<AckDeadlineDelayedRetry>());
    }

    [TestCase(601_000)]
    [TestCase(600_001)]
    public async Task Behavior_MovesDelayOverMaxToErrorAndWarns(int delayMilliseconds)
    {
        var context = new FakeRecoverabilityContext(RecoverabilityAction.DelayedRetry(TimeSpan.FromMilliseconds(delayMilliseconds)));
        var logger = new CapturingLogger();
        var nextInvoked = false;

        await new AckDeadlineDelayedRetryBehavior(logger).Invoke(context, () =>
        {
            nextInvoked = true;
            return Task.CompletedTask;
        }).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(context.RecoverabilityAction, Is.TypeOf<MoveToError>());
            Assert.That(((MoveToError)context.RecoverabilityAction).ErrorQueue, Is.EqualTo("error"));
            Assert.That(context.Metadata, Is.Empty, "The handler's exception information must reach the error queue unchanged");
            Assert.That(logger.Warnings.Single(), Does.Contain("message-id").And.Contain("600 seconds"));
            Assert.That(nextInvoked, Is.True);
        });
    }

    [TestCase(1, 600)]
    [TestCase(3, 200)]
    [TestCase(0, 10_000)]
    public void ValidateConfiguration_AcceptsLastDelayUpToMax(int numberOfRetries, int timeIncreaseSeconds) =>
        Assert.DoesNotThrow(() => AckDeadlineDelayedRetry.ValidateConfiguration(numberOfRetries, TimeSpan.FromSeconds(timeIncreaseSeconds)));

    [TestCase(1, 601)]
    [TestCase(3, 201)]
    [TestCase(int.MaxValue, 1)]
    public void ValidateConfiguration_RejectsLastDelayOverMax(int numberOfRetries, int timeIncreaseSeconds)
    {
        var exception = Assert.Throws<InvalidOperationException>(() => AckDeadlineDelayedRetry.ValidateConfiguration(numberOfRetries, TimeSpan.FromSeconds(timeIncreaseSeconds)));

        Assert.That(exception!.Message, Does.Contain("600 seconds").And.Contain("Recoverability().Delayed"));
    }

    [Test]
    public void ValidateConfiguration_DescribesOverflowingLastDelayWithoutGarbling()
    {
        // timeIncrease.Ticks * numberOfRetries overflows long here, which must not surface as a
        // wrapped/negative TimeSpan in the exception message.
        var exception = Assert.Throws<InvalidOperationException>(() => AckDeadlineDelayedRetry.ValidateConfiguration(int.MaxValue, TimeSpan.FromSeconds(1000)));

        Assert.That(exception!.Message, Does.Contain("longer than a TimeSpan can represent"));
    }

    [TestCaseSource(nameof(OtherActions))]
    public async Task Behavior_LeavesOtherActionsUnchanged(RecoverabilityAction action)
    {
        var context = new FakeRecoverabilityContext(action);

        await CreateBehavior().Invoke(context, () => Task.CompletedTask).ConfigureAwait(false);

        Assert.That(context.RecoverabilityAction, Is.SameAs(action));
    }

    [TestCaseSource(nameof(RetriesOnLastDelivery))]
    public async Task Behavior_OnLastDelivery_MovesRetryToErrorAndWarns(RecoverabilityAction action, string expectedRetry)
    {
        var context = new FakeRecoverabilityContext(action);
        context.TransportTransaction.Set(new LastDelivery("input-subscription", 5, 24));
        var logger = new CapturingLogger();
        var nextInvoked = false;

        await new AckDeadlineDelayedRetryBehavior(logger).Invoke(context, () =>
        {
            nextInvoked = true;
            return Task.CompletedTask;
        }).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(context.RecoverabilityAction, Is.TypeOf<MoveToError>());
            Assert.That(((MoveToError)context.RecoverabilityAction).ErrorQueue, Is.EqualTo("error"));
            Assert.That(context.Metadata, Is.Empty, "Core adds the fault headers for the handler's exception");
            Assert.That(logger.Warnings.Single(), Does.Contain("message-id")
                .And.Contain("'error'")
                .And.Contain(expectedRetry)
                .And.Contain("'input-subscription'")
                .And.Contain("MaxDeliveryAttempts of 5,")
                .And.Contain("to 24"));
            Assert.That(nextInvoked, Is.True);
        });
    }

    static IEnumerable<TestCaseData> RetriesOnLastDelivery()
    {
        yield return new TestCaseData(RecoverabilityAction.ImmediateRetry(), "immediate retry");
        yield return new TestCaseData(RecoverabilityAction.DelayedRetry(TimeSpan.FromSeconds(10)), "delayed retry of 00:00:10");
        yield return new TestCaseData(RecoverabilityAction.DelayedRetry(TimeSpan.FromSeconds(601)), "delayed retry of 00:10:01");
    }

    [TestCaseSource(nameof(NonRetryActions))]
    public async Task Behavior_OnLastDelivery_LeavesOtherActionsUnchanged(RecoverabilityAction action)
    {
        var context = new FakeRecoverabilityContext(action);
        context.TransportTransaction.Set(new LastDelivery("input-subscription", 5, 24));
        var logger = new CapturingLogger();

        await new AckDeadlineDelayedRetryBehavior(logger).Invoke(context, () => Task.CompletedTask).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(context.RecoverabilityAction, Is.SameAs(action));
            Assert.That(logger.Warnings, Is.Empty);
        });
    }

    static IEnumerable<RecoverabilityAction> NonRetryActions()
    {
        yield return RecoverabilityAction.MoveToError("error");
        yield return RecoverabilityAction.Discard("reason");
        yield return new CustomAction();
    }

    [Test]
    public async Task Behavior_BeforeLastDelivery_KeepsImmediateRetry()
    {
        var action = RecoverabilityAction.ImmediateRetry();
        var context = new FakeRecoverabilityContext(action);

        await CreateBehavior().Invoke(context, () => Task.CompletedTask).ConfigureAwait(false);

        Assert.That(context.RecoverabilityAction, Is.SameAs(action));
    }

    static AckDeadlineDelayedRetryBehavior CreateBehavior() => new(NullLogger.Instance);

    static IEnumerable<RecoverabilityAction> OtherActions()
    {
        yield return RecoverabilityAction.ImmediateRetry();
        yield return RecoverabilityAction.MoveToError("error");
        yield return RecoverabilityAction.Discard("reason");
        yield return new CustomAction();
        yield return new AckDeadlineDelayedRetry(TimeSpan.FromSeconds(10));
    }

    [Test]
    public void DelayedRetry_ReturnsNoRoutingContextsAndStoresTheRetry()
    {
        var context = new FakeRecoverabilityContext(RecoverabilityAction.ImmediateRetry(), delayedDeliveriesPerformed: 2);
        var before = DateTimeOffset.UtcNow.AddSeconds(-1);

        var routingContexts = new AckDeadlineDelayedRetry(TimeSpan.FromSeconds(15)).GetRoutingContexts(context);

        Assert.That(routingContexts, Is.Empty);
        Assert.That(context.TransportTransaction.TryGet(out PendingDelayedRetry? delayedRetry), Is.True);
        Assert.Multiple(() =>
        {
            Assert.That(delayedRetry!.Delay, Is.EqualTo(TimeSpan.FromSeconds(15)));
            Assert.That(delayedRetry.RetryHeaders[Headers.DelayedRetries], Is.EqualTo("3"));
            Assert.That(DateTimeOffsetHelper.ToDateTimeOffset(delayedRetry.RetryHeaders[Headers.DelayedRetriesTimestamp]), Is.GreaterThan(before));
            Assert.That(delayedRetry.RetryHeaders, Does.Not.ContainKey(Headers.StartNewTrace));
        });
    }

    [Test]
    public void CreatePendingRetry_SnapshotsAllHeadersWithoutSharingTheDictionary()
    {
        var headers = new Dictionary<string, string>
        {
            [Headers.DelayedRetries] = "1",
            [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.UtcNow),
            ["future-core-header"] = "value"
        };
        var expected = new Dictionary<string, string>(headers);

        var pending = AckDeadlineDelayedRetry.CreatePendingRetry(TimeSpan.FromSeconds(5),
            new OutgoingMessage("message-id", headers, ReadOnlyMemory<byte>.Empty));
        headers["future-core-header"] = "modified after capture";
        headers.Remove(Headers.DelayedRetriesTimestamp);

        Assert.That(pending.RetryHeaders, Is.EquivalentTo(expected));
    }

    [TestCase(Headers.DelayedRetries)]
    [TestCase(Headers.DelayedRetriesTimestamp)]
    public void CreatePendingRetry_RequiresCoreRetryHeaders(string missingHeader)
    {
        var headers = new Dictionary<string, string>
        {
            [Headers.DelayedRetries] = "1",
            [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.UtcNow)
        };
        headers.Remove(missingHeader);

        var exception = Assert.Throws<InvalidOperationException>(() => AckDeadlineDelayedRetry.CreatePendingRetry(
            TimeSpan.FromSeconds(5), new OutgoingMessage("message-id", headers, ReadOnlyMemory<byte>.Empty)));

        Assert.That(exception!.Message, Does.Contain("NServiceBus.Retries").And.Contain("NServiceBus.Retries.Timestamp"));
    }

    [Test]
    public void DelayedRetry_CarriesStartNewTrace()
    {
        var context = new FakeRecoverabilityContext(RecoverabilityAction.ImmediateRetry());
        context.Metadata[Headers.StartNewTrace] = bool.TrueString;

        _ = new AckDeadlineDelayedRetry(TimeSpan.FromSeconds(15)).GetRoutingContexts(context);

        Assert.That(context.TransportTransaction.TryGet(out PendingDelayedRetry? delayedRetry), Is.True);
        Assert.That(delayedRetry!.RetryHeaders[Headers.StartNewTrace], Is.EqualTo(bool.TrueString));
    }

    [Test]
    public Task RoutingBehavior_RejectsDelayDeliveryWith() =>
        AssertRoutingBehaviorRejects(new DispatchProperties { DelayDeliveryWith = new DelayedDelivery.DelayDeliveryWith(TimeSpan.FromSeconds(5)) }, CancellationToken.None);

    [Test]
    public Task RoutingBehavior_RejectsDoNotDeliverBefore() =>
        AssertRoutingBehaviorRejects(new DispatchProperties { DoNotDeliverBefore = new DelayedDelivery.DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1)) }, CancellationToken.None);

    [Test]
    public async Task RoutingBehavior_PassesMessagesWithoutDelay()
    {
        var withProperties = CreateRoutingContext();
        withProperties.Extensions.Set(new DispatchProperties());
        var withoutProperties = CreateRoutingContext();
        var invocations = 0;

        await new ThrowIfDelayedDeliveryRequestedBehavior().Invoke(withProperties, _ => Task.FromResult(invocations++)).ConfigureAwait(false);
        await new ThrowIfDelayedDeliveryRequestedBehavior().Invoke(withoutProperties, _ => Task.FromResult(invocations++)).ConfigureAwait(false);

        Assert.That(invocations, Is.EqualTo(2));
    }

    static async Task AssertRoutingBehaviorRejects(DispatchProperties dispatchProperties, CancellationToken cancellationToken)
    {
        var routingContext = CreateRoutingContext();
        routingContext.Extensions.Set(dispatchProperties);

        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => new ThrowIfDelayedDeliveryRequestedBehavior().Invoke(routingContext, _ =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        })).ConfigureAwait(false);

        Assert.That(exception!.Message, Is.EqualTo(DispatcherTests.ExpectedDelayedDeliveryMessage("message-id")));
    }

    // Core creates routing contexts internally, so the test takes one from a core delayed retry and
    // replaces its dispatch properties.
    static IRoutingContext CreateRoutingContext()
    {
        var routingContext = RecoverabilityAction.DelayedRetry(TimeSpan.FromSeconds(1))
            .GetRoutingContexts(new FakeRecoverabilityContext(RecoverabilityAction.ImmediateRetry()))
            .Single();
        routingContext.Extensions.Remove<DispatchProperties>();
        return routingContext;
    }

    sealed class CustomAction : RecoverabilityAction
    {
        public override ErrorHandleResult ErrorHandleResult => ErrorHandleResult.Handled;

        public override IReadOnlyCollection<IRoutingContext> GetRoutingContexts(IRecoverabilityActionContext context) => [];
    }
}