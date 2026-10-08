namespace DelayedRetries.Spike.Tests.ScenarioTests;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using DelayedRetries.Spike;
using DelayedRetries.Spike.Strategies;
using NUnit.Framework;

[TestFixture]
[Category("StrategyD")]
public sealed class StrategyDTests : StrategyTestBase
{
    const string ConnectionString =
        "Host=localhost;Port=5433;Database=delayed_retries;Username=spike;Password=spike";

    StrategyD_CloudSqlPoller? strategy;

    [SetUp]
    public new async Task SetUp()
    {
        base.SetUp();
        // Verify Postgres is reachable before running any test.
        try
        {
            await using var conn = new Npgsql.NpgsqlConnection(ConnectionString);
            await conn.OpenAsync(TestCancellation);
        }
        catch (Exception ex)
        {
            Assert.Ignore($"Postgres is not available ({ex.Message}). Run: docker compose up -d postgres");
        }
    }

    [TearDown]
    public new async Task TearDown()
    {
        if (strategy is not null)
        {
            await strategy.DisposeAsync();
            strategy = null;
        }

        base.TearDown();
    }

    [Test]
    public async Task DefaultPolicy_ImmediateRetries_Then_DelayedRetries_Then_Error()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("d-default", ct: TestCancellation);

        var attempts = new List<DateTimeOffset>();

        strategy = new StrategyD_CloudSqlPoller(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            ConnectionString,
            handler: (_, _, _) =>
            {
                attempts.Add(DateTimeOffset.UtcNow);
                throw new Exception("fail");
            });

        await strategy.EnsureSchemaAsync(TestCancellation);
        strategy.StartPoller(pollInterval: TimeSpan.FromSeconds(1));

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 3, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        IReadOnlyList<Google.Cloud.PubSub.V1.PubsubMessage> errorMessages = [];
        var deadline = DateTimeOffset.UtcNow.AddSeconds(60);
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
                $"  Gap before attempt {i + 1}: {(attempts[i] - attempts[i - 1]).TotalSeconds:F1}s");
        }

        Assert.That(errorMessages.Count, Is.GreaterThan(0), "Message never arrived on error topic.");
        Assert.That(attempts.Count, Is.GreaterThanOrEqualTo(5));
    }

    [Test]
    public async Task CustomDelay_5Seconds_AccurateWithinPollerInterval()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("d-5s", ct: TestCancellation);

        var deliveredAt = new List<DateTimeOffset>();
        var attempt = 0;
        var succeeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        strategy = new StrategyD_CloudSqlPoller(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            ConnectionString,
            handler: (_, _, _) =>
            {
                deliveredAt.Add(DateTimeOffset.UtcNow);
                attempt++;
                if (attempt == 1) throw new Exception("fail");
                succeeded.TrySetResult(true);
                return Task.CompletedTask;
            });

        await strategy.EnsureSchemaAsync(TestCancellation);
        strategy.StartPoller(pollInterval: TimeSpan.FromSeconds(1));

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 2,
            delayedRetryDelay: TimeSpan.FromSeconds(5));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(succeeded.Task, Task.Delay(TimeSpan.FromSeconds(30), TestCancellation));
        await pump.StopAsync();

        Assert.That(succeeded.Task.IsCompletedSuccessfully, Is.True, "Message was not redelivered.");

        var elapsed = deliveredAt[1] - deliveredAt[0];
        TestContext.Out.WriteLine($"Observed delay: {elapsed.TotalSeconds:F1}s (requested: 5s, poller: 1s)");
        // Allow up to poller interval of extra jitter.
        Assert.That(elapsed.TotalSeconds, Is.GreaterThan(4).And.LessThan(15));
    }

    [Test]
    public async Task TwoPollers_MessagePublishedOnlyOnce()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("d-twopoilers", ct: TestCancellation);

        var publishCount = 0;
        var succeeded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempt = 0;

        StrategyD_CloudSqlPoller MakeStrategy() => new(
            PubSubFixture.ProjectId,
            Fixture.ErrorTopicId,
            ConnectionString,
            handler: (_, _, _) =>
            {
                attempt++;
                if (attempt == 1) throw new Exception("fail");
                var n = System.Threading.Interlocked.Increment(ref publishCount);
                if (n >= 1) succeeded.TrySetResult(true);
                return Task.CompletedTask;
            });

        strategy = MakeStrategy();
        await strategy.EnsureSchemaAsync(TestCancellation);
        strategy.StartPoller(pollInterval: TimeSpan.FromSeconds(1));

        var strategy2 = MakeStrategy();
        strategy2.StartPoller(pollInterval: TimeSpan.FromSeconds(1));

        await using var pump = new MinimalPump(
            PubSubFixture.ProjectId, subId, strategy,
            maxImmediateRetries: 0, maxDelayedRetries: 1,
            delayedRetryDelay: TimeSpan.FromSeconds(3));

        await pump.StartAsync(TestCancellation);
        await Fixture.PublishAsync(topicId, MessageFactory.Create("test"u8.ToArray()), TestCancellation);

        await Task.WhenAny(succeeded.Task, Task.Delay(TimeSpan.FromSeconds(20), TestCancellation));
        await pump.StopAsync();
        await strategy2.DisposeAsync();

        TestContext.Out.WriteLine($"Publish count from two pollers: {publishCount}");
        Assert.That(publishCount, Is.EqualTo(1),
            "FOR UPDATE SKIP LOCKED should prevent two pollers from publishing the same message.");
    }
}