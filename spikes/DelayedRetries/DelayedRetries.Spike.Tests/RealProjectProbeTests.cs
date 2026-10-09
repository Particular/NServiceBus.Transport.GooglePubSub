namespace DelayedRetries.Spike.Tests;

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using NUnit.Framework;

/// <summary>
/// Probes for behavior the emulator gets wrong or doesn't enforce. Meaningful against a real project
/// (SPIKE_GCP_PROJECT set, PUBSUB_EMULATOR_HOST unset); they also run against the emulator for comparison.
/// The limit probes record what was accepted and never fail on a rejection.
/// </summary>
[TestFixture]
[Category("RealProjectProbe")]
public sealed class RealProjectProbeTests : StrategyTestBase
{
    [Test]
    [Description("A message whose deadline was extended must not come back while the subscriber keeps polling.")]
    public async Task ModifyAckDeadline_TightPullLoop_HonoursDeadline()
    {
        const int deadlineSeconds = 10;
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("mda-tight", ct: TestCancellation);
        var client = await BuildSubscriberClientAsync();
        var sub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId);

        await Fixture.PublishAsync(topicId, MessageFactory.Create("hello"u8.ToArray()), TestCancellation);

        var first = await PullOneAsync(client, sub, TimeSpan.FromSeconds(30));
        Assert.That(first, Is.Not.Null, "Message not received.");

        await client.ModifyAckDeadlineAsync(sub, [first!.AckId], deadlineSeconds, TestCancellation);
        var extendedAt = DateTimeOffset.UtcNow;

        var second = await PullOneAsync(client, sub, TimeSpan.FromSeconds(deadlineSeconds + 30));
        var elapsed = DateTimeOffset.UtcNow - extendedAt;
        Assert.That(second, Is.Not.Null, "Message never came back after the deadline expired.");
        await client.AcknowledgeAsync(sub, [second!.AckId], TestCancellation);

        TestContext.Out.WriteLine($"Redelivered after {elapsed.TotalSeconds:F1}s (deadline {deadlineSeconds}s, emulator: {PubSubFixture.UsesEmulator})");
        Assert.That(elapsed.TotalSeconds, Is.GreaterThanOrEqualTo(deadlineSeconds - 1),
            "Message came back before its extended deadline while the subscriber was polling.");
    }

    [Test]
    [Description("ModifyAckDeadline above 600 s should be rejected.")]
    public async Task ModifyAckDeadline_Above600Seconds_IsRejected()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("mda-cap", ct: TestCancellation);
        var client = await BuildSubscriberClientAsync();
        var sub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId);

        await Fixture.PublishAsync(topicId, MessageFactory.Create("hello"u8.ToArray()), TestCancellation);
        var received = await PullOneAsync(client, sub, TimeSpan.FromSeconds(30));
        Assert.That(received, Is.Not.Null, "Message not received.");

        foreach (var seconds in new[] { 600, 601 })
        {
            var outcome = await OutcomeAsync(() => client.ModifyAckDeadlineAsync(sub, [received!.AckId], seconds, TestCancellation));
            TestContext.Out.WriteLine($"ModifyAckDeadline({seconds}s): {outcome}");
        }

        await client.AcknowledgeAsync(sub, [received!.AckId], TestCancellation);
    }

    [Test]
    [Description("Records which attribute and message sizes the service accepts.")]
    public async Task PublishLimits_AttributesAndMessageSize()
    {
        var topicId = $"limits-{Guid.NewGuid():N}";
        await Fixture.CreateTopicIfMissing(topicId, TestCancellation);
        var topic = TopicName.FromProjectTopic(PubSubFixture.ProjectId, topicId);

        await Record("attribute value 1024 bytes", Message(attributes: 1, valueBytes: 1024));
        await Record("attribute value 1025 bytes", Message(attributes: 1, valueBytes: 1025));
        await Record("attribute key 256 bytes", Message(attributes: 1, keyBytes: 256));
        await Record("attribute key 257 bytes", Message(attributes: 1, keyBytes: 257));
        await Record("100 attributes", Message(attributes: 100));
        await Record("101 attributes", Message(attributes: 101));
        await Record("data 10,000,000 bytes", Message(dataBytes: 10_000_000));
        await Record("data 10,485,760 bytes", Message(dataBytes: 10_485_760));

        async Task Record(string label, PubsubMessage message)
        {
            var outcome = await OutcomeAsync(() => Fixture.PublisherAdmin.PublishAsync(topic, [message], TestCancellation));
            TestContext.Out.WriteLine($"{label}: {outcome}");
        }
    }

    [Test]
    [Description("Records which subscription retention values are accepted.")]
    public async Task SubscriptionRetention_Limits()
    {
        var topicId = $"retention-limits-{Guid.NewGuid():N}";
        await Fixture.CreateTopicIfMissing(topicId, TestCancellation);

        foreach (var days in new[] { 7, 31, 32 })
        {
            // A subscription that never expires, so the expiry TTL doesn't cap the retention.
            var config = new SubscriptionConfig { MessageRetention = TimeSpan.FromDays(days), ExpirationPolicy = new ExpirationPolicy() };
            var outcome = await OutcomeAsync(() => Fixture.CreateSubscriptionIfMissing(topicId, $"{topicId}-{days}d", config, TestCancellation));
            TestContext.Out.WriteLine($"retention {days} days: {outcome}");
        }
    }

    [Test]
    [Explicit("Takes about 14 minutes.")]
    [Description("Shows whether subscription retention, counted from publish time, ends a message that is kept unacked " +
                 "by redelivery hops (like the Strategy B relay) or by continuously extending its lease.")]
    public async Task Retention_EndsMessagesKeptUnacked()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(20));
        var ct = cts.Token;
        var retention = TimeSpan.FromMinutes(10); // the minimum Pub/Sub allows
        var config = new SubscriptionConfig { MessageRetention = retention };

        var (hopTopic, hopSub) = await Fixture.CreateTopicAndSubscriptionAsync("retention-hops", config, ct);
        var (leaseTopic, leaseSub) = await Fixture.CreateTopicAndSubscriptionAsync("retention-lease", config, ct);
        var client = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.BuildAsync(ct);

        await Fixture.PublishAsync(hopTopic, MessageFactory.Create("hops"u8.ToArray()), ct);
        await Fixture.PublishAsync(leaseTopic, MessageFactory.Create("lease"u8.ToArray()), ct);

        var results = await Task.WhenAll(
            RedeliveryHopsAsync(client, SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, hopSub), ct),
            LeaseHeldAsync(client, SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, leaseSub), ct));

        TestContext.Out.WriteLine($"Retention: {retention.TotalMinutes} min (emulator: {PubSubFixture.UsesEmulator})");
        foreach (var result in results)
        {
            TestContext.Out.WriteLine(result);
        }
    }

    [Test]
    [Explicit("Takes about 15 minutes. Needs SPIKE_GCP_PROJECT_NUMBER.")]
    [Description("Shows whether a message that runs out of retention is forwarded to the dead-letter topic, " +
                 "with its lease held and without ever being pulled. A control subscription checks forwarding works.")]
    public async Task RetentionExpiry_IsNotDeadLettered()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(20));
        var ct = cts.Token;

        var deadLetterTopicId = $"expiry-dead-{Guid.NewGuid():N}";
        await Fixture.CreateTopicIfMissing(deadLetterTopicId, ct);
        await Fixture.CreateSubscriptionIfMissing(deadLetterTopicId, deadLetterTopicId, ct: ct);

        DeadLetterPolicy DeadLetterAfter(int attempts) => new()
        {
            DeadLetterTopic = $"projects/{PubSubFixture.ProjectId}/topics/{deadLetterTopicId}",
            MaxDeliveryAttempts = attempts
        };

        // 10-minute retention (the minimum), and 100 attempts so retention runs out long before the attempts do.
        var expiring = new SubscriptionConfig { MessageRetention = TimeSpan.FromMinutes(10), DeadLetterPolicy = DeadLetterAfter(100) };
        var (leaseTopic, leaseSub) = await Fixture.CreateTopicAndSubscriptionAsync("expiry-lease", expiring, ct);
        var (idleTopic, idleSub) = await Fixture.CreateTopicAndSubscriptionAsync("expiry-idle", expiring, ct);
        var (controlTopic, controlSub) = await Fixture.CreateTopicAndSubscriptionAsync(
            "expiry-control", new SubscriptionConfig { DeadLetterPolicy = DeadLetterAfter(5) }, ct);

        foreach (var sub in new[] { leaseSub, idleSub, controlSub })
        {
            await Fixture.GrantDeadLetterPermissionsAsync(deadLetterTopicId, sub, ct);
        }

        var client = await new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.BuildAsync(ct);
        SubscriptionName Name(string id) => SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, id);

        await Fixture.PublishAsync(leaseTopic, MessageFactory.Create("lease held"u8.ToArray()), ct);
        await Fixture.PublishAsync(idleTopic, MessageFactory.Create("never pulled"u8.ToArray()), ct);
        await Fixture.PublishAsync(controlTopic, MessageFactory.Create("control"u8.ToArray()), ct);
        var publishedAt = DateTimeOffset.UtcNow;

        var results = await Task.WhenAll(
            LeaseHeldAsync(client, Name(leaseSub), ct),
            NeverPulledAsync(client, Name(idleSub), publishedAt, ct),
            NackUntilGoneAsync(client, Name(controlSub), ct));

        var deadLettered = await Fixture.DrainAsync(deadLetterTopicId, count: 10, ct: ct);
        var payloads = deadLettered.Select(m => m.Data.ToStringUtf8()).ToList();

        foreach (var result in results)
        {
            TestContext.Out.WriteLine(result);
        }

        TestContext.Out.WriteLine($"Dead-letter topic received: [{string.Join(", ", payloads)}]");
        foreach (var message in deadLettered)
        {
            TestContext.Out.WriteLine($"  '{message.Data.ToStringUtf8()}': " +
                                      string.Join(", ", message.Attributes.Where(a => a.Key.StartsWith("CloudPubSub")).Select(a => $"{a.Key}={a.Value}")));
        }

        Assert.That(payloads, Does.Contain("control"), "Control message wasn't dead-lettered, so dead-lettering isn't working in this setup.");
    }

    // Never pull until well past retention, then see whether the message is still there.
    static async Task<string> NeverPulledAsync(SubscriberServiceApiClient client, SubscriptionName sub, DateTimeOffset publishedAt, CancellationToken ct)
    {
        var checkAt = publishedAt + TimeSpan.FromMinutes(12);
        await Task.Delay(checkAt - DateTimeOffset.UtcNow, ct);

        var watchUntil = DateTimeOffset.UtcNow + TimeSpan.FromMinutes(2);
        while (DateTimeOffset.UtcNow < watchUntil)
        {
            var response = await client.PullAsync(sub, maxMessages: 1, ct);
            if (response.ReceivedMessages.Count > 0)
            {
                await client.AcknowledgeAsync(sub, [response.ReceivedMessages[0].AckId], ct);
                return "Never pulled: still delivered at age 12+ min";
            }

            await Task.Delay(1000, ct);
        }

        return "Never pulled: not delivered when pulled from age 12 to 14 min";
    }

    // Nack until the message stops coming back, which should mean it was forwarded to the dead-letter topic.
    static async Task<string> NackUntilGoneAsync(SubscriberServiceApiClient client, SubscriptionName sub, CancellationToken ct)
    {
        var deliveries = 0;
        var lastDeliveryAt = DateTimeOffset.UtcNow;
        while (DateTimeOffset.UtcNow - lastDeliveryAt < TimeSpan.FromSeconds(30))
        {
            var response = await client.PullAsync(sub, maxMessages: 1, ct);
            if (response.ReceivedMessages.Count == 0)
            {
                await Task.Delay(500, ct);
                continue;
            }

            deliveries++;
            lastDeliveryAt = DateTimeOffset.UtcNow;
            await client.ModifyAckDeadlineAsync(sub, [response.ReceivedMessages[0].AckId], 0, ct);
        }

        return $"Control: nacked {deliveries} deliveries (max_delivery_attempts = 5)";
    }

    // Let the ack deadline lapse every 60 s and catch the redelivery, as the Strategy B relay does.
    static async Task<string> RedeliveryHopsAsync(SubscriberServiceApiClient client, SubscriptionName sub, CancellationToken ct)
    {
        var deliveries = 0;
        TimeSpan? lastAge = null;
        var stopAt = DateTimeOffset.UtcNow + TimeSpan.FromMinutes(14);
        while (DateTimeOffset.UtcNow < stopAt)
        {
            var response = await client.PullAsync(sub, maxMessages: 1, ct);
            if (response.ReceivedMessages.Count == 0)
            {
                await Task.Delay(1000, ct);
                continue;
            }

            var received = response.ReceivedMessages[0];
            deliveries++;
            lastAge = DateTimeOffset.UtcNow - received.Message.PublishTime.ToDateTimeOffset();
            TestContext.Out.WriteLine($"[hops] delivery {deliveries} at age {lastAge.Value.TotalMinutes:F1} min");
            await client.ModifyAckDeadlineAsync(sub, [received.AckId], 60, ct);
        }

        return $"Redelivery hops: {deliveries} deliveries, last at age {lastAge?.TotalMinutes:F1} min, watched until age about 14 min";
    }

    // Keep extending the lease without letting it lapse until age 12 min, then nack and see whether it comes back.
    static async Task<string> LeaseHeldAsync(SubscriberServiceApiClient client, SubscriptionName sub, CancellationToken ct)
    {
        ReceivedMessage? received = null;
        while (received is null)
        {
            var response = await client.PullAsync(sub, maxMessages: 1, ct);
            received = response.ReceivedMessages.FirstOrDefault();
            if (received is null)
            {
                await Task.Delay(500, ct);
            }
        }

        var publishedAt = received.Message.PublishTime.ToDateTimeOffset();
        var extensionErrors = 0;
        while (DateTimeOffset.UtcNow - publishedAt < TimeSpan.FromMinutes(12))
        {
            var outcome = await OutcomeAsync(() => client.ModifyAckDeadlineAsync(sub, [received.AckId], 60, ct));
            if (outcome != "accepted")
            {
                extensionErrors++;
                TestContext.Out.WriteLine($"[lease] extension at age {(DateTimeOffset.UtcNow - publishedAt).TotalMinutes:F1} min: {outcome}");
            }

            await Task.Delay(TimeSpan.FromSeconds(20), ct);
        }

        var nack = await OutcomeAsync(() => client.ModifyAckDeadlineAsync(sub, [received.AckId], 0, ct));
        var nackedAge = DateTimeOffset.UtcNow - publishedAt;

        var redelivered = false;
        var watchUntil = DateTimeOffset.UtcNow + TimeSpan.FromMinutes(2);
        while (!redelivered && DateTimeOffset.UtcNow < watchUntil)
        {
            var response = await client.PullAsync(sub, maxMessages: 1, ct);
            redelivered = response.ReceivedMessages.Count > 0;
            if (!redelivered)
            {
                await Task.Delay(1000, ct);
            }
        }

        return $"Lease held: extended every 20 s until age {nackedAge.TotalMinutes:F1} min ({extensionErrors} extension errors), " +
               $"nack {nack}, redelivered within 2 min afterwards: {(redelivered ? "yes" : "no")}";
    }

    static PubsubMessage Message(int attributes = 0, int keyBytes = 8, int valueBytes = 8, int dataBytes = 16)
    {
        var message = new PubsubMessage { Data = ByteString.CopyFrom(new byte[dataBytes]) };
        for (var i = 0; i < attributes; i++)
        {
            var suffix = i.ToString("D3");
            var key = suffix + new string('k', Math.Max(0, keyBytes - suffix.Length));
            message.Attributes[key] = new string('v', valueBytes);
        }

        return message;
    }

    static async Task<string> OutcomeAsync(Func<Task> call)
    {
        try
        {
            await call();
            return "accepted";
        }
        catch (RpcException ex)
        {
            return $"rejected ({ex.StatusCode}: {ex.Status.Detail})";
        }
    }

    async Task<ReceivedMessage?> PullOneAsync(SubscriberServiceApiClient client, SubscriptionName sub, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            var response = await client.PullAsync(sub, maxMessages: 1, TestCancellation);
            if (response.ReceivedMessages.Count > 0)
            {
                return response.ReceivedMessages.First();
            }

            await Task.Delay(100, TestCancellation);
        }

        return null;
    }

    Task<SubscriberServiceApiClient> BuildSubscriberClientAsync() =>
        new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.BuildAsync(TestCancellation);
}