namespace DelayedRetries.Spike.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Google.Cloud.Iam.V1;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using NUnit.Framework;

/// <summary>
/// Probes the Pub/Sub features the retry strategies depend on: ack deadlines, subscription retry
/// backoff and dead-lettering. They don't test a strategy. Each records what it observed, and
/// warns rather than fails when a feature is missing. Results are in the spike README.
/// </summary>
[TestFixture]
[Category("CapabilityProbe")]
public sealed class PubSubCapabilityProbeTests : StrategyTestBase
{
    // -----------------------------------------------------------------------
    // ModifyAckDeadline
    // -----------------------------------------------------------------------

    [Test]
    [Description("Emulator must re-deliver a message once its ack deadline expires.")]
    public async Task ModifyAckDeadline_RedeliveredAfterExpiry()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync(
            "mda-probe", new SubscriptionConfig { AckDeadlineSeconds = 10 }, TestCancellation);

        var client = await BuildSubscriberClientAsync(TestCancellation);
        var topic = TopicName.FromProjectTopic(PubSubFixture.ProjectId, topicId);
        var sub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId);

        // Publish one message.
        var pubClient = await new PublisherClientBuilder
        {
            TopicName = topic,
            EmulatorDetection = Google.Api.Gax.EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(TestCancellation);
        await pubClient.PublishAsync(MessageFactory.Create("hello"u8.ToArray()));
        await pubClient.ShutdownAsync(TimeSpan.FromSeconds(5));

        // Pull and set a very short deadline (2s) instead of acking.
        var pull1 = await client.PullAsync(sub, maxMessages: 1, TestCancellation);
        Assert.That(pull1.ReceivedMessages.Count, Is.EqualTo(1), "No message received on first pull");
        var ackId = pull1.ReceivedMessages[0].AckId;

        await client.ModifyAckDeadlineAsync(sub, [ackId], 2, TestCancellation);

        // Wait longer than the deadline, then expect redelivery.
        await Task.Delay(TimeSpan.FromSeconds(5), TestCancellation);
        var pull2 = await client.PullAsync(sub, maxMessages: 1, TestCancellation);

        Assert.That(pull2.ReceivedMessages.Count, Is.GreaterThan(0),
            "EMULATOR GAP: message was not re-delivered after ModifyAckDeadline expiry. " +
            "Strategy A (ModifyAckDeadline) cannot be validated against the emulator; use real GCP.");

        // Clean up.
        await client.AcknowledgeAsync(sub, pull2.ReceivedMessages.Select(m => m.AckId).ToList(), TestCancellation);
    }

    // -----------------------------------------------------------------------
    // RetryPolicy (subscription-level backoff)
    // -----------------------------------------------------------------------

    [Test]
    [Description("The subscription RetryPolicy minimum backoff should delay redelivery after a nack.")]
    public async Task RetryPolicy_BackoffIsAppliedOnNack()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync(
            "retrypolicy-probe",
            new SubscriptionConfig
            {
                RetryPolicy = new RetryPolicy
                {
                    MinimumBackoff = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)),
                    MaximumBackoff = Duration.FromTimeSpan(TimeSpan.FromSeconds(5))
                }
            },
            TestCancellation);

        var client = await BuildSubscriberClientAsync(TestCancellation);
        var topic = TopicName.FromProjectTopic(PubSubFixture.ProjectId, topicId);
        var sub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId);

        var pubClient = await new PublisherClientBuilder
        {
            TopicName = topic,
            EmulatorDetection = Google.Api.Gax.EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(TestCancellation);
        await pubClient.PublishAsync(MessageFactory.Create("hello"u8.ToArray()));
        await pubClient.ShutdownAsync(TimeSpan.FromSeconds(5));

        // Nack three times and measure how long each redelivery takes. Expected: about 5 s each.
        var received = await PullOneAsync(client, sub, TimeSpan.FromSeconds(30));
        Assert.That(received, Is.Not.Null, "No message received");

        var gaps = new List<double>();
        for (var nack = 0; nack < 3 && received is not null; nack++)
        {
            await client.ModifyAckDeadlineAsync(sub, [received.AckId], 0, TestCancellation);
            var nackedAt = DateTimeOffset.UtcNow;
            received = await PullOneAsync(client, sub, TimeSpan.FromSeconds(30));
            gaps.Add((DateTimeOffset.UtcNow - nackedAt).TotalSeconds);
        }

        if (received is not null)
        {
            await client.AcknowledgeAsync(sub, [received.AckId], TestCancellation);
        }

        TestContext.Out.WriteLine($"Redelivery after nack, minimum backoff 5 s (emulator: {PubSubFixture.UsesEmulator}): " +
                                  string.Join(", ", gaps.Select(g => $"{g:F1}s")));
        if (gaps.Any(g => g < 4))
        {
            Assert.Warn("GAP: RetryPolicy minimum backoff was not applied to at least one redelivery.");
        }
    }

    // -----------------------------------------------------------------------
    // Dead-letter policy + delivery_attempt
    // -----------------------------------------------------------------------

    [Test]
    [Description("delivery_attempt is populated and the message is dead-lettered after max_delivery_attempts.")]
    public async Task DeadLetter_DeliveryAttemptPopulatedAndMessageForwardedAfterMaxAttempts()
    {
        const int maxAttempts = 5;

        // Dead-letter topic/subscription — used to catch forwarded messages.
        var dlTopicId = $"dl-probe-dead-{Guid.NewGuid():N}";
        var dlSubId = dlTopicId;
        await Fixture.CreateTopicIfMissing(dlTopicId, TestCancellation);
        await Fixture.CreateSubscriptionIfMissing(dlTopicId, dlSubId, ct: TestCancellation);

        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync(
            "dl-probe",
            new SubscriptionConfig
            {
                DeadLetterPolicy = new DeadLetterPolicy
                {
                    DeadLetterTopic = $"projects/{PubSubFixture.ProjectId}/topics/{dlTopicId}",
                    MaxDeliveryAttempts = maxAttempts
                }
            },
            TestCancellation);

        if (!PubSubFixture.UsesEmulator)
        {
            await GrantDeadLetterPermissionsAsync(dlTopicId, subId);
        }

        var client = await BuildSubscriberClientAsync(TestCancellation);
        var sub = SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId);

        await Fixture.PublishAsync(topicId, MessageFactory.Create("hello"u8.ToArray()), TestCancellation);

        // Nack every delivery until the message stops coming back. Bounded by time, not attempts,
        // because a unary Pull can return empty even when a message is available.
        var attempts = new List<int>();
        var deadline = DateTimeOffset.UtcNow.AddSeconds(90);
        var lastDeliveryAt = DateTimeOffset.UtcNow;
        while (DateTimeOffset.UtcNow < deadline && DateTimeOffset.UtcNow - lastDeliveryAt < TimeSpan.FromSeconds(20))
        {
            var pull = await client.PullAsync(sub, maxMessages: 1, TestCancellation);
            if (pull.ReceivedMessages.Count == 0)
            {
                await Task.Delay(500, TestCancellation);
                continue;
            }

            var received = pull.ReceivedMessages[0];
            attempts.Add(received.DeliveryAttempt);
            lastDeliveryAt = DateTimeOffset.UtcNow;
            TestContext.Out.WriteLine($"Delivery {attempts.Count}: delivery_attempt={received.DeliveryAttempt}");

            await client.ModifyAckDeadlineAsync(sub, [received.AckId], 0, TestCancellation);
        }

        TestContext.Out.WriteLine($"delivery_attempt sequence: [{string.Join(", ", attempts)}]");
        if (attempts.All(a => a == 0))
        {
            Assert.Warn("GAP: delivery_attempt was never populated.");
        }

        var dlMessages = await Fixture.DrainAsync(dlSubId, count: 1, ct: TestCancellation);
        if (dlMessages.Count == 0)
        {
            Assert.Warn($"GAP: message was not dead-lettered after {attempts.Count} deliveries (max_delivery_attempts = {maxAttempts}).");
        }
        else
        {
            TestContext.Out.WriteLine("Dead-lettered message received. Attributes:");
            foreach (var attr in dlMessages[0].Attributes)
            {
                TestContext.Out.WriteLine($"  {attr.Key} = {attr.Value}");
            }
        }
    }

    // On a real project, Pub/Sub only forwards dead letters if its service agent can publish to the
    // dead-letter topic and subscribe to the source subscription. Granted on the test resources only.
    async Task GrantDeadLetterPermissionsAsync(string deadLetterTopicId, string sourceSubscriptionId)
    {
        var projectNumber = Environment.GetEnvironmentVariable("SPIKE_GCP_PROJECT_NUMBER");
        if (string.IsNullOrEmpty(projectNumber))
        {
            Assert.Inconclusive("Set SPIKE_GCP_PROJECT_NUMBER so the probe can grant the Pub/Sub service agent " +
                                "access to the dead-letter topic.");
        }

        var serviceAgent = $"serviceAccount:service-{projectNumber}@gcp-sa-pubsub.iam.gserviceaccount.com";
        var iam = Fixture.PublisherAdmin.IAMPolicyClient;

        await AddBindingAsync(iam, $"projects/{PubSubFixture.ProjectId}/topics/{deadLetterTopicId}", "roles/pubsub.publisher", serviceAgent);
        await AddBindingAsync(iam, $"projects/{PubSubFixture.ProjectId}/subscriptions/{sourceSubscriptionId}", "roles/pubsub.subscriber", serviceAgent);
    }

    async Task AddBindingAsync(IAMPolicyClient iam, string resource, string role, string member)
    {
        var policy = await iam.GetIamPolicyAsync(new GetIamPolicyRequest { Resource = resource }, TestCancellation);
        policy.Bindings.Add(new Binding { Role = role, Members = { member } });
        await iam.SetIamPolicyAsync(new SetIamPolicyRequest { Resource = resource, Policy = policy }, TestCancellation);
    }

    // -----------------------------------------------------------------------
    // Dead-letter topic = source topic (loop back to input)
    // -----------------------------------------------------------------------

    [Test]
    [Description("Probe whether the emulator allows a subscription's dead-letter topic to be its own source topic.")]
    public async Task DeadLetter_TopicCanBeSourceTopic()
    {
        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("dl-loopback-probe", ct: TestCancellation);

        // Try to update the subscription to dead-letter back to itself.
        // We need to re-create because UpdateSubscription support is limited on the emulator.
        var loopSubId = $"dl-loop-sub-{Guid.NewGuid():N}";
        Exception? caught = null;
        try
        {
            await Fixture.CreateSubscriptionIfMissing(
                topicId, loopSubId,
                new SubscriptionConfig
                {
                    DeadLetterPolicy = new DeadLetterPolicy
                    {
                        DeadLetterTopic = $"projects/{PubSubFixture.ProjectId}/topics/{topicId}",
                        MaxDeliveryAttempts = 5
                    }
                },
                TestCancellation);
        }
        catch (Exception ex)
        {
            caught = ex;
        }

        if (caught is not null)
        {
            TestContext.Out.WriteLine($"Dead-letter topic = source topic is REJECTED (emulator: {PubSubFixture.UsesEmulator}): {caught.Message}");
        }
        else
        {
            TestContext.Out.WriteLine(
                $"Dead-letter topic = source topic is ACCEPTED (emulator: {PubSubFixture.UsesEmulator}).");
        }

        // This is an investigation test — it never fails, it records.
        Assert.Pass("Probe complete — see TestContext output.");
    }

    // -----------------------------------------------------------------------
    // REST :publish endpoint on the emulator
    // -----------------------------------------------------------------------

    [Test]
    [Description("Probe whether the emulator exposes the REST :publish endpoint on host port 8681.")]
    public async Task Emulator_ServesRestPublishEndpoint()
    {
        if (!PubSubFixture.UsesEmulator)
        {
            Assert.Ignore("Emulator-only probe.");
        }

        var (topicId, subId) = await Fixture.CreateTopicAndSubscriptionAsync("rest-probe", ct: TestCancellation);

        var emulatorHost = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST") ?? "localhost:8681";
        var url = $"http://{emulatorHost}/v1/projects/{PubSubFixture.ProjectId}/topics/{topicId}:publish";

        var payload = """{"messages":[{"data":"aGVsbG8=","attributes":{"test":"rest"}}]}""";

        using var http = new System.Net.Http.HttpClient();
        var response = await http.PostAsync(
            url,
            new System.Net.Http.StringContent(payload, System.Text.Encoding.UTF8, "application/json"),
            TestCancellation);

        if (!response.IsSuccessStatusCode)
        {
            var body = await response.Content.ReadAsStringAsync(TestCancellation);
            Assert.Warn($"EMULATOR GAP: REST :publish returned {(int)response.StatusCode}. " +
                        $"Strategy E (Cloud Tasks → Pub/Sub REST) cannot be validated against the emulator. Body: {body}");
        }
        else
        {
            // Confirm the message arrived on the subscription.
            var client = await BuildSubscriberClientAsync(TestCancellation);
            await Task.Delay(500, TestCancellation);
            var pull = await client.PullAsync(
                SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId),
                maxMessages: 1, TestCancellation);

            Assert.That(pull.ReceivedMessages.Count, Is.EqualTo(1),
                "REST :publish returned success but message was not received on the subscription.");

            Assert.That(pull.ReceivedMessages[0].Message.Attributes["test"], Is.EqualTo("rest"));
            await client.AcknowledgeAsync(
                SubscriptionName.FromProjectSubscription(PubSubFixture.ProjectId, subId),
                [pull.ReceivedMessages[0].AckId],
                TestCancellation);

            TestContext.Out.WriteLine("Emulator REST :publish endpoint is functional.");
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    async Task<ReceivedMessage?> PullOneAsync(SubscriberServiceApiClient client, SubscriptionName sub, TimeSpan timeout)
    {
        var deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            var response = await client.PullAsync(sub, maxMessages: 1, TestCancellation);
            if (response.ReceivedMessages.Count > 0)
            {
                return response.ReceivedMessages[0];
            }

            await Task.Delay(100, TestCancellation);
        }

        return null;
    }

    static Task<SubscriberServiceApiClient> BuildSubscriberClientAsync(System.Threading.CancellationToken ct) =>
        new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = Google.Api.Gax.EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct);
}