namespace DelayedRetries.Spike.Tests;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Cloud.Iam.V1;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using NUnit.Framework;

/// <summary>
/// Creates uniquely-named Pub/Sub topics and subscriptions and deletes them when the fixture is disposed.
/// Runs against the emulator when PUBSUB_EMULATOR_HOST is set, otherwise against the real
/// project named by SPIKE_GCP_PROJECT using Application Default Credentials.
/// </summary>
public sealed class PubSubFixture : IAsyncDisposable
{
    public const string ProjectIdVariable = "SPIKE_GCP_PROJECT";

    public static string ProjectId { get; } =
        Environment.GetEnvironmentVariable(ProjectIdVariable) ?? "spike-project";

    public static bool UsesEmulator =>
        !string.IsNullOrEmpty(Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST"));

    // Unique per fixture so a message left over from an earlier test or run can't satisfy an assertion.
    public string ErrorTopicId { get; } = $"spike-error-{Guid.NewGuid():N}";
    public string ErrorSubscriptionId => ErrorTopicId;

    readonly List<string> createdTopics = [];
    readonly List<string> createdSubscriptions = [];
    PublisherServiceApiClient? publisherAdmin;
    SubscriberServiceApiClient? subscriberAdmin;

    public PublisherServiceApiClient PublisherAdmin => publisherAdmin!;
    public SubscriberServiceApiClient SubscriberAdmin => subscriberAdmin!;

    public async Task InitializeAsync(CancellationToken ct = default)
    {
        if (!UsesEmulator && Environment.GetEnvironmentVariable(ProjectIdVariable) is null)
        {
            throw new InvalidOperationException(
                $"Neither PUBSUB_EMULATOR_HOST nor {ProjectIdVariable} is set. Set PUBSUB_EMULATOR_HOST to use the emulator, " +
                $"or {ProjectIdVariable} to run against a real Google Cloud project.");
        }

        publisherAdmin = await new PublisherServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct).ConfigureAwait(false);

        subscriberAdmin = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct).ConfigureAwait(false);

        // Error topic shared by the tests in this fixture.
        await CreateTopicIfMissing(ErrorTopicId, ct).ConfigureAwait(false);
        await CreateSubscriptionIfMissing(ErrorTopicId, ErrorSubscriptionId, ct: ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a topic + subscription pair with a unique ID derived from the test name.
    /// Returns the topic and subscription IDs.
    /// </summary>
    public async Task<(string topicId, string subscriptionId)> CreateTopicAndSubscriptionAsync(
        string prefix,
        SubscriptionConfig? config = null,
        CancellationToken ct = default)
    {
        var id = $"{prefix}-{Guid.NewGuid():N}";
        await CreateTopicIfMissing(id, ct).ConfigureAwait(false);
        await CreateSubscriptionIfMissing(id, id, config, ct).ConfigureAwait(false);
        return (id, id);
    }

    public async Task CreateTopicIfMissing(string topicId, CancellationToken ct = default)
    {
        var topicName = TopicName.FromProjectTopic(ProjectId, topicId);
        try
        {
            await publisherAdmin!.CreateTopicAsync(topicName, ct).ConfigureAwait(false);
            createdTopics.Add(topicId);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists) { }
    }

    public async Task CreateSubscriptionIfMissing(
        string topicId,
        string subscriptionId,
        SubscriptionConfig? config = null,
        CancellationToken ct = default)
    {
        var subscription = new Subscription
        {
            SubscriptionName = SubscriptionName.FromProjectSubscription(ProjectId, subscriptionId),
            TopicAsTopicName = TopicName.FromProjectTopic(ProjectId, topicId),
            AckDeadlineSeconds = 30,
            // On a real project, a subscription that survives a failed cleanup expires after a day of inactivity.
            // Pub/Sub rejects retention longer than the expiry TTL, so retention drops to a day as well.
            ExpirationPolicy = UsesEmulator
                ? new ExpirationPolicy()
                : new ExpirationPolicy { Ttl = Duration.FromTimeSpan(TimeSpan.FromDays(1)) },
            MessageRetentionDuration = Duration.FromTimeSpan(UsesEmulator ? TimeSpan.FromDays(7) : TimeSpan.FromDays(1))
        };

        config?.Apply(subscription);

        try
        {
            await subscriberAdmin!.CreateSubscriptionAsync(subscription, ct).ConfigureAwait(false);
            createdSubscriptions.Add(subscriptionId);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists) { }
    }

    // On a real project, Pub/Sub only forwards dead letters if its service agent can publish to the
    // dead-letter topic and subscribe to the source subscription. Granted on the test resources only.
    public async Task GrantDeadLetterPermissionsAsync(string deadLetterTopicId, string sourceSubscriptionId, CancellationToken ct = default)
    {
        var projectNumber = Environment.GetEnvironmentVariable("SPIKE_GCP_PROJECT_NUMBER");
        if (string.IsNullOrEmpty(projectNumber))
        {
            Assert.Inconclusive("Set SPIKE_GCP_PROJECT_NUMBER so the probe can grant the Pub/Sub service agent " +
                                "access to the dead-letter topic.");
        }

        var serviceAgent = $"serviceAccount:service-{projectNumber}@gcp-sa-pubsub.iam.gserviceaccount.com";
        var iam = publisherAdmin!.IAMPolicyClient;

        await AddBindingAsync(iam, $"projects/{ProjectId}/topics/{deadLetterTopicId}", "roles/pubsub.publisher", serviceAgent, ct).ConfigureAwait(false);
        await AddBindingAsync(iam, $"projects/{ProjectId}/subscriptions/{sourceSubscriptionId}", "roles/pubsub.subscriber", serviceAgent, ct).ConfigureAwait(false);
    }

    static async Task AddBindingAsync(IAMPolicyClient iam, string resource, string role, string member, CancellationToken ct)
    {
        var policy = await iam.GetIamPolicyAsync(new GetIamPolicyRequest { Resource = resource }, ct).ConfigureAwait(false);
        policy.Bindings.Add(new Binding { Role = role, Members = { member } });
        await iam.SetIamPolicyAsync(new SetIamPolicyRequest { Resource = resource, Policy = policy }, ct).ConfigureAwait(false);
    }

    public async Task PublishAsync(string topicId, PubsubMessage message, CancellationToken ct = default)
    {
        var client = await new PublisherClientBuilder
        {
            TopicName = TopicName.FromProjectTopic(ProjectId, topicId),
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct).ConfigureAwait(false);

        await client.PublishAsync(message).ConfigureAwait(false);
        await client.ShutdownAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
    }

    /// <summary>
    /// Pulls up to <paramref name="count"/> messages from a subscription and acks them.
    /// Useful for asserting messages ended up on the error topic.
    /// </summary>
    public async Task<IReadOnlyList<PubsubMessage>> DrainAsync(
        string subscriptionId,
        int count = 20,
        CancellationToken ct = default)
    {
        var client = await new SubscriberServiceApiClientBuilder
        {
            EmulatorDetection = EmulatorDetection.EmulatorOrProduction
        }.BuildAsync(ct).ConfigureAwait(false);

        var sub = SubscriptionName.FromProjectSubscription(ProjectId, subscriptionId);
        var result = new List<PubsubMessage>();

        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (result.Count < count && DateTime.UtcNow < deadline)
        {
            var response = await client.PullAsync(sub, maxMessages: count - result.Count, ct).ConfigureAwait(false);
            if (response.ReceivedMessages.Count == 0)
            {
                await Task.Delay(200, ct).ConfigureAwait(false);
                continue;
            }

            result.AddRange(response.ReceivedMessages.Select(m => m.Message));
            await client.AcknowledgeAsync(sub, response.ReceivedMessages.Select(m => m.AckId).ToList(), ct)
                .ConfigureAwait(false);
        }

        return result;
    }

    public async ValueTask DisposeAsync()
    {
        if (subscriberAdmin is null) return;

        foreach (var subId in createdSubscriptions)
        {
            try
            {
                await subscriberAdmin.DeleteSubscriptionAsync(
                    SubscriptionName.FromProjectSubscription(ProjectId, subId))
                    .ConfigureAwait(false);
            }
            catch { /* best effort */ }
        }

        foreach (var topicId in createdTopics)
        {
            try
            {
                await publisherAdmin!.DeleteTopicAsync(
                    TopicName.FromProjectTopic(ProjectId, topicId))
                    .ConfigureAwait(false);
            }
            catch { /* best effort */ }
        }
    }
}

/// <summary>Configuration applied to a subscription before creation.</summary>
public sealed class SubscriptionConfig
{
    public int? AckDeadlineSeconds { get; init; }
    public RetryPolicy? RetryPolicy { get; init; }
    public DeadLetterPolicy? DeadLetterPolicy { get; init; }
    public TimeSpan? MessageRetention { get; init; }
    public ExpirationPolicy? ExpirationPolicy { get; init; }

    public void Apply(Subscription subscription)
    {
        if (AckDeadlineSeconds.HasValue)
        {
            subscription.AckDeadlineSeconds = AckDeadlineSeconds.Value;
        }

        if (RetryPolicy is not null)
        {
            subscription.RetryPolicy = RetryPolicy;
        }

        if (DeadLetterPolicy is not null)
        {
            subscription.DeadLetterPolicy = DeadLetterPolicy;
        }

        if (MessageRetention.HasValue)
        {
            subscription.MessageRetentionDuration = Duration.FromTimeSpan(MessageRetention.Value);
        }

        if (ExpirationPolicy is not null)
        {
            subscription.ExpirationPolicy = ExpirationPolicy;
        }
    }
}

/// <summary>
/// Base class for all strategy test fixtures.
/// Manages the PubSubFixture lifetime and provides a shared CancellationToken.
/// </summary>
public abstract class StrategyTestBase
{
    protected PubSubFixture Fixture { get; private set; } = null!;
    protected CancellationToken TestCancellation { get; private set; }
    CancellationTokenSource? testCts;

    [OneTimeSetUp]
    public async Task FixtureSetUp()
    {
        Fixture = new PubSubFixture();
        await Fixture.InitializeAsync().ConfigureAwait(false);
    }

    [OneTimeTearDown]
    public async Task FixtureTearDown() =>
        await Fixture.DisposeAsync().ConfigureAwait(false);

    [SetUp]
    public void SetUp()
    {
        testCts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        TestCancellation = testCts.Token;
    }

    [TearDown]
    public void TearDown() => testCts?.Dispose();
}