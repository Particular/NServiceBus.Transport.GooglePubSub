namespace DelayedRetries.Spike.Tests.ScenarioTests;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DelayedRetries.Spike;
using DelayedRetries.Spike.Strategies;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using NUnit.Framework;

[TestFixture]
[Category("StrategyB")]
public sealed class StrategyBTests : StrategyTestBase
{
    [Test]
    public async Task DefaultPolicy_ImmediateRetries_Then_DelayedRetries_Then_Error()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("b-default", ct: TestCancellation);
        var relayTopicId = $"b-relay-{Guid.NewGuid():N}";
        var relaySubId = relayTopicId;
        await Fixture.CreateTopicIfMissing(relayTopicId, TestCancellation);
        await Fixture.CreateSubscriptionIfMissing(relayTopicId, relaySubId, ct: TestCancellation);

        var attempts = new List<DateTimeOffset>();

        var strategy = new StrategyB_RepublishHop(
            PubSubFixture.ProjectId,
            topicId, relayTopicId, Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                attempts.Add(DateTimeOffset.UtcNow);
                throw new Exception("fail");
            });

        await strategy.InitializeAsync(TestCancellation);

        // Start the relay pump.
        var relayClient = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(TestCancellation);
        var relaySub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, relaySubId);
        using var relayCts = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
        var relayTask = strategy.RunRelayAsync(relayClient, relaySub, relayCts.Token);

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 3, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        // Wait for error queue.
        IReadOnlyList<PubsubMessage> errorMessages = [];
        var deadline = DateTimeOffset.UtcNow.AddSeconds(90);
        while (DateTimeOffset.UtcNow < deadline)
        {
            errorMessages = await Fixture.DrainAsync(Fixture.ErrorSubscriptionId, ct: TestCancellation);
            if (errorMessages.Count > 0) break;
            await Task.Delay(500, TestCancellation);
        }

        await pump.StopAsync();
        await relayCts.CancelAsync();
        try { await relayTask; } catch (OperationCanceledException) { }
        await strategy.DisposeAsync();

        TestContext.Out.WriteLine($"Total attempts: {attempts.Count}");
        for (var i = 1; i < attempts.Count; i++)
        {
            TestContext.Out.WriteLine(
                $"  Gap before attempt {i + 1}: {(attempts[i] - attempts[i - 1]).TotalSeconds:F1}s");
        }

        Assert.That(errorMessages.Count, Is.GreaterThan(0), "Message never arrived on error topic.");
        Assert.That(attempts.Count, Is.GreaterThanOrEqualTo(5), "Expected at least 5 handle attempts.");
    }

    [Test]
    public async Task CustomDelay_5Seconds_DelayIsAccurate()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("b-5s", ct: TestCancellation);
        var relayTopicId = $"b-relay-5s-{Guid.NewGuid():N}";
        var relaySubId = relayTopicId;
        await Fixture.CreateTopicIfMissing(relayTopicId, TestCancellation);
        await Fixture.CreateSubscriptionIfMissing(relayTopicId, relaySubId, ct: TestCancellation);

        var deliveredAt = new List<DateTimeOffset>();
        var attempt = 0;
        var succeeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var strategy = new StrategyB_RepublishHop(
            PubSubFixture.ProjectId,
            topicId, relayTopicId, Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                attempt++;
                if (attempt == 1) throw new Exception("fail");
                succeeded.TrySetResult(true);
                return Task.CompletedTask;
            });

        await strategy.InitializeAsync(TestCancellation);

        var relayClient = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(TestCancellation);
        var relaySub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, relaySubId);
        using var relayCts = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
        var relayTask = strategy.RunRelayAsync(relayClient, relaySub, relayCts.Token);

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(succeeded.Task, Task.Delay(TimeSpan.FromSeconds(30), TestCancellation));

        await pump.StopAsync();
        await relayCts.CancelAsync();
        try { await relayTask; } catch (OperationCanceledException) { }
        await strategy.DisposeAsync();

        Assert.That(succeeded.Task.IsCompletedSuccessfully, Is.True, "Message was not redelivered.");

        var elapsed = deliveredAt[1] - deliveredAt[0];
        TestContext.Out.WriteLine($"Observed delay: {elapsed.TotalSeconds:F1}s (requested: 5s)");
        Assert.That(elapsed.TotalSeconds, Is.GreaterThan(3).And.LessThan(30));
    }

    [Test]
    [Description("A message that waits longer than republishAfter is republished to the relay and still delivered when due. " +
                 "Scaled down: 2 s hops and republishing after 3 s stand in for 590 s hops and 6 days.")]
    public async Task LongWait_RelayRepublishes_AndMessageIsStillDelivered()
    {
        var result = await RunDelayedRetryThroughRelayAsync(
            "b-renew",
            delay: TimeSpan.FromSeconds(12),
            hopSize: TimeSpan.FromSeconds(2),
            republishAfter: TimeSpan.FromSeconds(3),
            relayRetention: null,
            timeout: TimeSpan.FromSeconds(60),
            TestCancellation);

        TestContext.Out.WriteLine($"Observed delay: {result.ObservedDelay.TotalSeconds:F1}s (requested 12s), relay republishes: {result.Republishes}");
        Assert.That(result.Succeeded, Is.True, "Message was not delivered after the delay.");
        Assert.That(result.Republishes, Is.GreaterThanOrEqualTo(2), "Relay did not republish the waiting message.");
        Assert.That(result.ObservedDelay.TotalSeconds, Is.GreaterThanOrEqualTo(11), "Message was delivered before it was due.");
    }

    [Test]
    [Explicit("Takes about 14 minutes.")]
    [Description("With 10-minute retention on the relay subscription, a 13-minute delay only survives because the relay " +
                 "republishes. Without republishing, a message is dropped at about 10 minutes (RealProjectProbeTests).")]
    public async Task DelayLongerThanRelayRetention_IsDelivered()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(20));

        var result = await RunDelayedRetryThroughRelayAsync(
            "b-retention",
            delay: TimeSpan.FromMinutes(13),
            hopSize: TimeSpan.FromSeconds(60),
            republishAfter: TimeSpan.FromMinutes(5),
            relayRetention: TimeSpan.FromMinutes(10),
            timeout: TimeSpan.FromMinutes(17),
            cts.Token);

        TestContext.Out.WriteLine($"Observed delay: {result.ObservedDelay.TotalMinutes:F1} min (requested 13 min, relay retention 10 min), " +
                                  $"relay republishes: {result.Republishes}");
        Assert.That(result.Succeeded, Is.True, "Message was not delivered after the delay.");
        Assert.That(result.Republishes, Is.GreaterThanOrEqualTo(2));
        Assert.That(result.ObservedDelay.TotalMinutes, Is.GreaterThanOrEqualTo(12.9));
    }

    // Fails the first attempt, schedules one delayed retry through the relay, and waits for the second attempt.
    async Task<(bool Succeeded, TimeSpan ObservedDelay, int Republishes)> RunDelayedRetryThroughRelayAsync(
        string prefix, TimeSpan delay, TimeSpan hopSize, TimeSpan republishAfter, TimeSpan? relayRetention,
        TimeSpan timeout, CancellationToken ct)
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync(prefix, ct: ct);
        var relayTopicId = $"{prefix}-relay-{Guid.NewGuid():N}";
        await Fixture.CreateTopicIfMissing(relayTopicId, ct);
        await Fixture.CreateSubscriptionIfMissing(relayTopicId, relayTopicId, new SubscriptionConfig { MessageRetention = relayRetention }, ct);

        var deliveredAt = new List<DateTimeOffset>();
        var succeeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var strategy = new StrategyB_RepublishHop(
            PubSubFixture.ProjectId,
            topicId, relayTopicId, Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                if (deliveredAt.Count == 1) throw new Exception("fail");
                succeeded.TrySetResult(true);
                return Task.CompletedTask;
            },
            hopSize,
            republishAfter);

        await strategy.InitializeAsync(ct);

        var relayClient = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct);
        var relaySub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, relayTopicId);
        using var relayCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var relayTask = strategy.RunRelayAsync(relayClient, relaySub, relayCts.Token);

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 1,
            delayedRetryDelay: delay);

        await pump.StartAsync(ct);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), ct);

        await Task.WhenAny(succeeded.Task, Task.Delay(timeout, ct));

        await pump.StopAsync();
        await relayCts.CancelAsync();
        try { await relayTask; } catch (OperationCanceledException) { }
        await strategy.DisposeAsync();

        var observedDelay = deliveredAt.Count >= 2 ? deliveredAt[1] - deliveredAt[0] : TimeSpan.Zero;
        return (succeeded.Task.IsCompletedSuccessfully, observedDelay, strategy.RelayRepublishes);
    }

    [Test]
    public async Task DelayedRetryHeaders_AreUpdatedOnCopy()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("b-headers", ct: TestCancellation);
        var relayTopicId = $"b-relay-hdr-{Guid.NewGuid():N}";
        var relaySubId = relayTopicId;
        await Fixture.CreateTopicIfMissing(relayTopicId, TestCancellation);
        await Fixture.CreateSubscriptionIfMissing(relayTopicId, relaySubId, ct: TestCancellation);

        Dictionary<string, string>? secondAttemptHeaders = null;
        var attempt = 0;
        var succeeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var strategy = new StrategyB_RepublishHop(
            PubSubFixture.ProjectId,
            topicId, relayTopicId, Fixture.ErrorTopicId,
            handler: (_, headers, _) =>
            {
                attempt++;
                if (attempt == 1) throw new Exception("fail");
                secondAttemptHeaders = new Dictionary<string, string>(headers);
                succeeded.TrySetResult(true);
                return Task.CompletedTask;
            });

        await strategy.InitializeAsync(TestCancellation);

        var relayClient = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(TestCancellation);
        var relaySub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, relaySubId);
        using var relayCts = CancellationTokenSource.CreateLinkedTokenSource(TestCancellation);
        var relayTask = strategy.RunRelayAsync(relayClient, relaySub, relayCts.Token);

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(succeeded.Task, Task.Delay(TimeSpan.FromSeconds(30), TestCancellation));

        await pump.StopAsync();
        await relayCts.CancelAsync();
        try { await relayTask; } catch (OperationCanceledException) { }
        await strategy.DisposeAsync();

        Assert.That(succeeded.Task.IsCompletedSuccessfully, Is.True);
        Assert.That(secondAttemptHeaders, Is.Not.Null);
        Assert.That(secondAttemptHeaders![RetryHeaders.DelayedRetries], Is.EqualTo("1"),
            "NServiceBus.Retries should be '1' on the first delayed retry.");
        Assert.That(secondAttemptHeaders.ContainsKey(RetryHeaders.DelayedRetriesTimestamp), Is.True,
            "NServiceBus.Retries.Timestamp should be present on the first delayed retry.");
    }
}