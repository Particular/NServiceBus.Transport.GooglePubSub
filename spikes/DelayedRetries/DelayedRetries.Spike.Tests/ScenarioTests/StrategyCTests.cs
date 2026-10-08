namespace DelayedRetries.Spike.Tests.ScenarioTests;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DelayedRetries.Spike;
using DelayedRetries.Spike.Strategies;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using NUnit.Framework;

/// <summary>
/// Strategy C tests: uses the subscription dead-letter / retry-policy mechanism.
/// These tests are primarily investigative — they document what the emulator
/// actually does, including gaps, so the spike README can record whether this
/// strategy is viable for the production transport.
/// </summary>
[TestFixture]
[Category("StrategyC")]
public sealed class StrategyCTests : StrategyTestBase
{
    [Test]
    [Description("Verifies that delivery_attempt is populated when a dead-letter policy is set.")]
    public async Task DeliveryAttempt_IsPopulatedWithDeadLetterPolicy()
    {
        var dlTopicId = $"c-dl-{Guid.NewGuid():N}";
        var dlSubId = dlTopicId;
        await Fixture.CreateTopicIfMissing(dlTopicId, TestCancellation);
        await Fixture.CreateSubscriptionIfMissing(dlTopicId, dlSubId, ct: TestCancellation);

        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync(
            "c-attempt",
            new SubscriptionConfig
            {
                RetryPolicy = new RetryPolicy
                {
                    MinimumBackoff = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)),
                    MaximumBackoff = Duration.FromTimeSpan(TimeSpan.FromSeconds(2))
                },
                DeadLetterPolicy = new DeadLetterPolicy
                {
                    DeadLetterTopic = $"projects/{PubSubFixture.ProjectId}/topics/{dlTopicId}",
                    MaxDeliveryAttempts = 5
                }
            },
            TestCancellation);

        var deliveryAttempts = new List<int>();

        var strategy = new StrategyC_DeadLetterChain(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            handler: (msg, _, _) =>
            {
                deliveryAttempts.Add(0); // delivery_attempt not available via handler — recorded by pump
                throw new Exception("always fail");
            });

        // For this probe we drive the pump manually (low-level pull) so we can read delivery_attempt.
        var client = await new Google.Cloud.PubSub.V1.SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = Google.Api.Gax.EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(TestCancellation);

        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        var seenAttempts = new List<int>();
        var sub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId);
        var deadline = DateTimeOffset.UtcNow.AddSeconds(30);

        while (DateTimeOffset.UtcNow < deadline && seenAttempts.Count < 5)
        {
            var pull = await client.PullAsync(sub, maxMessages: 1, TestCancellation);
            if (pull.ReceivedMessages.Count == 0)
            {
                await Task.Delay(500, TestCancellation);
                continue;
            }

            var received = pull.ReceivedMessages[0];
            seenAttempts.Add(received.DeliveryAttempt);
            TestContext.Out.WriteLine($"DeliveryAttempt={received.DeliveryAttempt}");

            // Nack to drive toward dead-lettering.
            await client.ModifyAckDeadlineAsync(sub, [received.AckId], 0, TestCancellation);
            await Task.Delay(300, TestCancellation);
        }

        if (seenAttempts.TrueForAll(a => a == 0))
        {
            Assert.Warn("EMULATOR GAP: delivery_attempt is always 0. " +
                        "Strategy A2 (delivery_attempt for retry counting) and Strategy C cannot be fully validated.");
        }
        else
        {
            Assert.That(seenAttempts, Has.Some.GreaterThan(0),
                "Expected delivery_attempt > 0 on at least one redelivery.");
            TestContext.Out.WriteLine($"delivery_attempt values seen: [{string.Join(", ", seenAttempts)}]");
        }
    }

    [Test]
    [Description("Documents the delay accuracy achievable with subscription RetryPolicy.")]
    public async Task RetryPolicy_DelayIsApproximate_NotPerMessage()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync(
            "c-accuracy",
            new SubscriptionConfig
            {
                RetryPolicy = new RetryPolicy
                {
                    MinimumBackoff = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)),
                    MaximumBackoff = Duration.FromTimeSpan(TimeSpan.FromSeconds(5))
                }
            },
            TestCancellation);

        var deliveredAt = new List<DateTimeOffset>();
        var attempt = 0;
        var completed = new System.Threading.Tasks.TaskCompletionSource<bool>(
            System.Threading.Tasks.TaskCreationOptions.RunContinuationsAsynchronously);

        var strategy = new StrategyC_DeadLetterChain(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                attempt++;
                if (attempt == 1) throw new Exception("fail");
                completed.TrySetResult(true);
                return Task.CompletedTask;
            });

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(completed.Task, Task.Delay(TimeSpan.FromSeconds(30), TestCancellation));
        await pump.StopAsync();

        if (completed.Task.IsCompletedSuccessfully && deliveredAt.Count >= 2)
        {
            var elapsed = deliveredAt[1] - deliveredAt[0];
            TestContext.Out.WriteLine(
                $"Observed delay with RetryPolicy(5s): {elapsed.TotalSeconds:F1}s. " +
                "Note: per-subscription, not per-message. All messages on this subscription share the backoff.");
        }
        else
        {
            Assert.Warn("EMULATOR GAP: RetryPolicy backoff not enforced. Message was not redelivered after nack + backoff.");
        }

        // Document the limitation regardless.
        TestContext.Out.WriteLine(
            "FINDING: Strategy C delay is per-subscription, not per-message. " +
            "Two messages needing different delays would need separate subscriptions — impractical.");
    }
}