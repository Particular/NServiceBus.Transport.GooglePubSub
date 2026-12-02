namespace NServiceBus.Transport.GooglePubSub.Tests;

using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using NUnit.Framework;

[TestFixture]
public class PubSubInstallerTests
{
    [Test]
    public async Task CreateSubscriptionIfMissing_UnansweredAttempt_RetriesWithAFreshDeadline()
    {
        var admin = new ScriptedSubscriberAdmin(DeadlineExceeded(), Answered());

        await PubSubInstaller.CreateSubscriptionIfMissing(admin, "project", "topic", "subscription").ConfigureAwait(false);

        Assert.That(admin.Calls, Has.Count.EqualTo(2));
        Assert.That(admin.Calls.Select(call => call.Expiration?.Timeout), Has.All.EqualTo(PubSubInstaller.AttemptTimeout));
    }

    [Test]
    public async Task CreateSubscriptionIfMissing_RetryFindsSubscriptionCreatedByUnansweredAttempt_Succeeds()
    {
        var admin = new ScriptedSubscriberAdmin(DeadlineExceeded(), Status(StatusCode.AlreadyExists));

        await PubSubInstaller.CreateSubscriptionIfMissing(admin, "project", "topic", "subscription").ConfigureAwait(false);

        Assert.That(admin.Calls, Has.Count.EqualTo(2));
    }

    [Test]
    public async Task CreateSubscriptionIfMissing_EveryAttemptUnanswered_Throws()
    {
        var admin = new ScriptedSubscriberAdmin(DeadlineExceeded(), DeadlineExceeded(), DeadlineExceeded(), Answered());

        var exception = await Assert.ThrowsAsync<RpcException>(() => PubSubInstaller.CreateSubscriptionIfMissing(admin, "project", "topic", "subscription")).ConfigureAwait(false);

        Assert.That(exception!.StatusCode, Is.EqualTo(StatusCode.DeadlineExceeded));
        Assert.That(admin.Calls, Has.Count.EqualTo(PubSubInstaller.MaxAttempts));
    }

    [Test]
    public async Task CreateSubscriptionIfMissing_OtherFailure_IsNotRetried()
    {
        var admin = new ScriptedSubscriberAdmin(Status(StatusCode.Unavailable), Answered());

        var exception = await Assert.ThrowsAsync<RpcException>(() => PubSubInstaller.CreateSubscriptionIfMissing(admin, "project", "topic", "subscription")).ConfigureAwait(false);

        Assert.That(exception!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
        Assert.That(admin.Calls, Has.Count.EqualTo(1));
    }

    [Test]
    public async Task CreateSubscriptionIfMissing_UnansweredAfterCallerCanceled_IsNotRetried()
    {
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var admin = new ScriptedSubscriberAdmin(DeadlineExceeded(), Answered());

        var exception = await Assert.ThrowsAsync<RpcException>(() => PubSubInstaller.CreateSubscriptionIfMissing(admin, "project", "topic", "subscription", cancellation.Token)).ConfigureAwait(false);

        Assert.That(exception!.StatusCode, Is.EqualTo(StatusCode.DeadlineExceeded));
        Assert.That(admin.Calls, Has.Count.EqualTo(1));
    }

    [Test]
    public async Task DeleteSubscriptionIfExists_RetryFindsSubscriptionDeletedByUnansweredAttempt_Succeeds()
    {
        var admin = new ScriptedSubscriberAdmin(DeadlineExceeded(), Status(StatusCode.NotFound));

        await PubSubInstaller.DeleteSubscriptionIfExists(admin, "project", "subscription").ConfigureAwait(false);

        Assert.That(admin.Calls, Has.Count.EqualTo(2));
    }

    [Test]
    public async Task GetSubscription_UnansweredRead_Retries()
    {
        var admin = new ScriptedSubscriberAdmin(DeadlineExceeded(), Answered());
        var subscriptionName = SubscriptionName.FromProjectSubscription("project", "subscription");

        var subscription = await PubSubInstaller.GetSubscription(admin, subscriptionName).ConfigureAwait(false);

        Assert.That(subscription.SubscriptionName, Is.EqualTo(subscriptionName));
        Assert.That(admin.Calls, Has.Count.EqualTo(2));
    }

    [Test]
    public async Task CreateTopicIfMissing_UnansweredAttempt_Retries()
    {
        var admin = new ScriptedPublisherAdmin(getTopic: [], createTopic: [DeadlineExceeded(), Answered()]);

        var created = await PubSubInstaller.CreateTopicIfMissing(admin, "project", "topic").ConfigureAwait(false);

        Assert.That(created, Is.True);
        Assert.That(admin.Calls, Has.Count.EqualTo(2));
    }

    [Test]
    public async Task EnsureTopicExists_UnansweredRead_Retries()
    {
        var admin = new ScriptedPublisherAdmin(getTopic: [DeadlineExceeded(), Answered()], createTopic: []);

        var created = await PubSubInstaller.EnsureTopicExists(admin, "project", "topic").ConfigureAwait(false);

        Assert.That(created, Is.False);
        Assert.That(admin.Calls, Has.Count.EqualTo(2));
    }

    static RpcException? Answered() => null;

    static RpcException DeadlineExceeded() => Status(StatusCode.DeadlineExceeded);

    static RpcException Status(StatusCode statusCode) => new(new Status(statusCode, string.Empty));

    static T Respond<T>(Queue<RpcException?> outcomes, T result) => outcomes.Dequeue() is { } failure ? throw failure : result;

    sealed class ScriptedSubscriberAdmin(params RpcException?[] outcomes) : SubscriberServiceApiClient
    {
        readonly Queue<RpcException?> outcomes = new(outcomes);

        public ConcurrentQueue<CallSettings> Calls { get; } = new();

        public override Task<Subscription> CreateSubscriptionAsync(Subscription request, CallSettings? callSettings = null)
        {
            Calls.Enqueue(callSettings!);
            return Task.FromResult(Respond(outcomes, request));
        }

        public override Task<Subscription> GetSubscriptionAsync(SubscriptionName subscription, CallSettings? callSettings = null)
        {
            Calls.Enqueue(callSettings!);
            return Task.FromResult(Respond(outcomes, new Subscription { SubscriptionName = subscription }));
        }

        public override Task DeleteSubscriptionAsync(SubscriptionName subscription, CallSettings? callSettings = null)
        {
            Calls.Enqueue(callSettings!);
            return Task.FromResult(Respond(outcomes, true));
        }
    }

    sealed class ScriptedPublisherAdmin(RpcException?[] getTopic, RpcException?[] createTopic) : PublisherServiceApiClient
    {
        readonly Queue<RpcException?> getTopicOutcomes = new(getTopic);
        readonly Queue<RpcException?> createTopicOutcomes = new(createTopic);

        public ConcurrentQueue<CallSettings> Calls { get; } = new();

        public override Task<Topic> GetTopicAsync(TopicName topic, CallSettings? callSettings = null)
        {
            Calls.Enqueue(callSettings!);
            return Task.FromResult(Respond(getTopicOutcomes, new Topic { TopicName = topic }));
        }

        public override Task<Topic> CreateTopicAsync(TopicName name, CallSettings? callSettings = null)
        {
            Calls.Enqueue(callSettings!);
            return Task.FromResult(Respond(createTopicOutcomes, new Topic { TopicName = name }));
        }
    }
}