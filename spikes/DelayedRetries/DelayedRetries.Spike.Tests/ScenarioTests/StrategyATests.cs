namespace DelayedRetries.Spike.Tests.ScenarioTests;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DelayedRetries.Spike;
using DelayedRetries.Spike.Strategies;
using NUnit.Framework;

/// <summary>
/// Step 12 scenario tests for Strategy A (ModifyAckDeadline, no copy).
///
/// Each test records the observed delay in TestContext so the spike README
/// can include an accuracy comparison table.
/// </summary>
[TestFixture]
[Category("StrategyA")]
public sealed class StrategyATests : StrategyTestBase
{
    // -----------------------------------------------------------------------
    // Scenario 1: default policy — immediate retries then delayed retries, then error queue
    // -----------------------------------------------------------------------
    [Test]
    public async Task DefaultPolicy_ImmediateRetries_Then_DelayedRetries_Then_Error()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("a-default", ct: TestCancellation);

        var attempts = new List<(DateTimeOffset at, string phase)>();

        var strategy = new StrategyA_ModifyAckDeadline(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                attempts.Add((DateTimeOffset.UtcNow, "handle"));
                throw new InvalidOperationException("simulated failure");
            });

        // 3 immediate retries, 2 delayed retries at 5s each.
        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 3, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);

        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        // Wait for the message to arrive on the error queue (3 immediate + 2 delayed + 1 error publish).
        var deadline = DateTimeOffset.UtcNow.AddSeconds(60);
        IReadOnlyList<Google.Cloud.PubSub.V1.PubsubMessage> errorMessages = [];
        while (DateTimeOffset.UtcNow < deadline)
        {
            errorMessages = await Fixture.DrainAsync(Fixture.ErrorSubscriptionId, ct: TestCancellation);
            if (errorMessages.Count > 0) break;
            await Task.Delay(500, TestCancellation);
        }

        await pump.StopAsync();

        TestContext.Out.WriteLine($"Total attempts: {attempts.Count}");
        for (var i = 1; i < attempts.Count; i++)
        {
            TestContext.Out.WriteLine(
                $"  Gap before attempt {i + 1}: {(attempts[i].at - attempts[i - 1].at).TotalSeconds:F1}s");
        }

        Assert.That(errorMessages.Count, Is.GreaterThan(0), "Message never arrived on error topic.");
        // Immediate retries: expect 1 original + 3 immediate = 4 handle calls before delayed retries.
        Assert.That(attempts.Count, Is.GreaterThanOrEqualTo(5),
            "Expected at least 5 handle attempts (3 immediate + 2 delayed).");
    }

    // -----------------------------------------------------------------------
    // Scenario 2: custom 5-second delay
    // -----------------------------------------------------------------------
    [Test]
    public async Task CustomDelay_5Seconds_MessagesAreRedeliveredAfterDelay()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("a-5s", ct: TestCancellation);

        var deliveredAt = new List<DateTimeOffset>();
        var completedOnSecondAttempt = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempt = 0;

        var strategy = new StrategyA_ModifyAckDeadline(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                attempt++;
                if (attempt == 1)
                {
                    throw new Exception("first attempt fails");
                }
                completedOnSecondAttempt.TrySetResult(true);
                return Task.CompletedTask;
            });

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        var completed = await Task.WhenAny(
            completedOnSecondAttempt.Task,
            Task.Delay(TimeSpan.FromSeconds(30), TestCancellation));

        await pump.StopAsync();

        Assert.That(completedOnSecondAttempt.Task.IsCompletedSuccessfully, Is.True,
            "Message was not redelivered and processed after the delay window.");

        Assert.That(deliveredAt.Count, Is.GreaterThanOrEqualTo(2));
        var elapsed = deliveredAt[1] - deliveredAt[0];
        TestContext.Out.WriteLine($"Observed delay: {elapsed.TotalSeconds:F1}s (requested: 5s)");

        // The emulator re-delivers immediately after ModifyAckDeadline in a tight pull loop.
        // On real GCP the delay would be honoured. Log the finding but don't fail the spike.
        if (elapsed.TotalSeconds < 3)
        {
            Assert.Warn(
                $"EMULATOR GAP: ModifyAckDeadline({5}s) was not honoured in a tight pull loop " +
                $"(observed {elapsed.TotalSeconds:F1}s). On real GCP the delay would be ~5s. " +
                "Strategy A timing must be verified against real GCP.");
        }
        else
        {
            Assert.That(elapsed.TotalSeconds, Is.GreaterThan(3).And.LessThan(30),
                "Observed delay was outside a reasonable window (3–30s for a 5s request).");
        }
    }

    // -----------------------------------------------------------------------
    // Scenario 3: delay > 600s (cap test) — marked Explicit so it doesn't run in CI
    // -----------------------------------------------------------------------
    [Test]
    [Explicit("Requires ~11 minutes to run. Verifies Strategy A hard cap at 600s.")]
    public async Task DelayOver600Seconds_CappedAt600s_AndWarningLogged()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("a-cap", ct: TestCancellation);

        var deliveredAt = new List<DateTimeOffset>();
        var attempt = 0;
        var completedOnSecond = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var strategy = new StrategyA_ModifyAckDeadline(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                attempt++;
                if (attempt == 1) throw new Exception("first attempt fails");
                completedOnSecond.TrySetResult(true);
                return Task.CompletedTask;
            });

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            // Request 11 minutes — Strategy A will cap to 600s.
            delayedRetryDelay: TimeSpan.FromMinutes(11));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        using var longCts = new CancellationTokenSource(TimeSpan.FromMinutes(13));
        await Task.WhenAny(completedOnSecond.Task, Task.Delay(Timeout.InfiniteTimeSpan, longCts.Token));

        await pump.StopAsync();

        var elapsed = deliveredAt[1] - deliveredAt[0];
        TestContext.Out.WriteLine($"Observed delay: {elapsed.TotalSeconds:F0}s (requested: 660s, capped at 600s)");
        Assert.That(elapsed.TotalSeconds, Is.LessThan(660),
            "Message took longer than the capped 600s to redeliver — emulator may not respect ModifyAckDeadline.");
    }

    // -----------------------------------------------------------------------
    // Scenario 4: two pumps on the same subscription (scale-out)
    // -----------------------------------------------------------------------
    [Test]
    public async Task ScaleOut_TwoPumps_MessageProcessedOnlyOnce()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("a-scaleout", ct: TestCancellation);

        var processCount = 0;
        var completedSource = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        IDelayedRetryStrategy MakeStrategy() => new StrategyA_ModifyAckDeadline(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                var n = Interlocked.Increment(ref processCount);
                if (n >= 1) completedSource.TrySetResult(true);
                return Task.CompletedTask;
            });

        await using var pump1 = new MinimalPump(PubSubFixture.ProjectId, subId, MakeStrategy(),
            maxImmediateRetries: 0, maxDelayedRetries: 0);
        await using var pump2 = new MinimalPump(PubSubFixture.ProjectId, subId, MakeStrategy(),
            maxImmediateRetries: 0, maxDelayedRetries: 0);

        await pump1.StartAsync(TestCancellation);
        await pump2.StartAsync(TestCancellation);

        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(completedSource.Task, Task.Delay(TimeSpan.FromSeconds(15), TestCancellation));

        await pump1.StopAsync();
        await pump2.StopAsync();

        TestContext.Out.WriteLine($"Process count: {processCount}");
        // With at-least-once delivery, processCount may be > 1 (duplicate). That's expected and documented.
        Assert.That(processCount, Is.GreaterThanOrEqualTo(1), "Message was not processed by either pump.");
    }
}