namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Concurrent;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.DelayedDelivery;
using NServiceBus.Routing;
using NUnit.Framework;

[TestFixture]
public class DispatcherTests
{
    [TestCaseSource(nameof(DelayedDispatchProperties))]
    public async Task Send_WithDelay_Throws(DispatchProperties dispatchProperties)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var operation = new TransportOperation(new OutgoingMessage("message-id", [], ReadOnlyMemory<byte>.Empty), new UnicastAddressTag("destination"), dispatchProperties);

        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => dispatcher.Dispatch(new TransportOperations(operation), new TransportTransaction())).ConfigureAwait(false);

        Assert.That(exception!.Message, Is.EqualTo(ExpectedDelayedDeliveryMessage("message-id")));
    }

    [TestCaseSource(nameof(DelayedDispatchProperties))]
    public async Task Publish_WithDelay_Throws(DispatchProperties dispatchProperties)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var operation = new TransportOperation(new OutgoingMessage("message-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent)), dispatchProperties);

        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => dispatcher.Dispatch(new TransportOperations(operation), new TransportTransaction())).ConfigureAwait(false);

        Assert.That(exception!.Message, Is.EqualTo(ExpectedDelayedDeliveryMessage("message-id")));
    }

    [TestCase(0)]
    [TestCase(1200)]
    [TestCase(600_000)]
    [TestCase(600_001)]
    [TestCase(601_000)]
    public async Task SatelliteRetry_CapturesDelayAndHeaders(int delayMilliseconds)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var transaction = RecoveringTransaction();
        var delay = TimeSpan.FromMilliseconds(delayMilliseconds);
        var message = RetryCopy();
        message.Headers[Headers.StartNewTrace] = bool.TrueString;
        message.Headers["custom"] = "original";

        await dispatcher.Dispatch(RetryOperations(message, delay), transaction).ConfigureAwait(false);

        var pending = transaction.Get<PendingDelayedRetry>();
        Assert.Multiple(() =>
        {
            Assert.That(pending.Delay, Is.EqualTo(delay));
            Assert.That(pending.RetryHeaders[Headers.DelayedRetries], Is.EqualTo("1"));
            Assert.That(pending.RetryHeaders[Headers.DelayedRetriesTimestamp], Is.EqualTo(message.Headers[Headers.DelayedRetriesTimestamp]));
            Assert.That(pending.RetryHeaders[Headers.StartNewTrace], Is.EqualTo(bool.TrueString));
            Assert.That(pending.RetryHeaders, Is.EquivalentTo(message.Headers));
        });
    }

    [TestCase("unmarked")]
    [TestCase("destination")]
    [TestCase("message-id")]
    [TestCase("missing-count")]
    [TestCase("invalid-count")]
    [TestCase("wrong-attempt")]
    [TestCase("scheduled-send")]
    [TestCase("isolated")]
    public async Task DelayedSend_NotMatchingRecoveringMessage_StillThrows(string mismatch)
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var transaction = RecoveringTransaction();
        var message = RetryCopy();
        var destination = "input";
        var properties = new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) };
        var consistency = DispatchConsistency.Default;

        switch (mismatch)
        {
            case "unmarked":
                transaction.Remove<RecoveringMessage>();
                break;
            case "destination":
                destination = "another-input";
                break;
            case "message-id":
                message = new OutgoingMessage("another-message", message.Headers, message.Body);
                break;
            case "missing-count":
                message.Headers.Remove(Headers.DelayedRetries);
                break;
            case "invalid-count":
                message.Headers[Headers.DelayedRetries] = "invalid";
                break;
            case "wrong-attempt":
                message.Headers[Headers.DelayedRetries] = "2";
                break;
            case "scheduled-send":
                properties.DoNotDeliverBefore = new DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1));
                break;
            case "isolated":
                consistency = DispatchConsistency.Isolated;
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(mismatch), mismatch, "Unknown mismatch");
        }

        var operation = new TransportOperation(message, new UnicastAddressTag(destination), properties, consistency);
        var exception = await Assert.ThrowsAsync<NotSupportedException>(() => dispatcher.Dispatch(new TransportOperations(operation), transaction)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.Message, Is.EqualTo(ExpectedDelayedDeliveryMessage(message.MessageId)));
            Assert.That(transaction.TryGet(out PendingDelayedRetry? _), Is.False);
        });
    }

    [Test]
    public async Task SatelliteRetry_MissingTimestamp_FailsWithoutScheduling()
    {
        var dispatcher = await CreateDispatcher(CancellationToken.None).ConfigureAwait(false);
        var transaction = RecoveringTransaction();
        var message = RetryCopy();
        message.Headers.Remove(Headers.DelayedRetriesTimestamp);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.Dispatch(
            RetryOperations(message, TimeSpan.FromSeconds(5)), transaction)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.Message, Does.Contain("NServiceBus.Retries.Timestamp"));
            Assert.That(transaction.TryGet(out PendingDelayedRetry? _), Is.False);
        });
    }

    [Test]
    public async Task EnsureTopicExists_TopicMissing_CreatesIt()
    {
        var (dispatcher, admin) = await CreateDispatcherWithFakeAdmin(CancellationToken.None).ConfigureAwait(false);
        admin.MissingTopicIds["topic-a"] = true;

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(admin.CreateAttempts, Is.EqualTo(new[] { "topic-a" }));
    }

    [Test]
    public async Task EnsureTopicExists_TopicExists_DoesNotCreateIt()
    {
        var (dispatcher, admin) = await CreateDispatcherWithFakeAdmin(CancellationToken.None).ConfigureAwait(false);

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(admin.CreateAttempts, Is.Empty);
    }

    [Test]
    public async Task EnsureTopicExists_TopicCreatedConcurrently_SwallowsAlreadyExists()
    {
        var (dispatcher, admin) = await CreateDispatcherWithFakeAdmin(CancellationToken.None).ConfigureAwait(false);
        admin.CreatedConcurrentlyTopicIds["topic-a"] = true;

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(admin.CreateAttempts, Is.EqualTo(new[] { "topic-a" }));
    }

    [Test]
    public async Task EnsureTopicExists_CalledTwiceForSameTopic_CreatesOnlyOnce()
    {
        var (dispatcher, admin) = await CreateDispatcherWithFakeAdmin(CancellationToken.None).ConfigureAwait(false);
        admin.MissingTopicIds["topic-a"] = true;

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);
        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(admin.CreateAttempts, Is.EqualTo(new[] { "topic-a" }));
    }

    [Test]
    public async Task EnsureTopicExists_CreationFails_DoesNotCacheFailure()
    {
        var (dispatcher, admin) = await CreateDispatcherWithFakeAdmin(CancellationToken.None).ConfigureAwait(false);
        admin.MissingTopicIds["topic-a"] = true;
        admin.FailuresBeforeSuccess = 1;

        var exception = await Assert.ThrowsAsync<RpcException>(async () => await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false)).ConfigureAwait(false);
        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.StatusCode, Is.EqualTo(StatusCode.Unavailable));
            Assert.That(admin.CreateAttempts, Is.EqualTo(new[] { "topic-a", "topic-a" }));
        });
    }

    [Test]
    public async Task EnsureTopicExists_FirstCallerCanceled_NextCallerCreatesTopic()
    {
        var (dispatcher, admin) = await CreateDispatcherWithFakeAdmin(CancellationToken.None).ConfigureAwait(false);
        admin.MissingTopicIds["topic-a"] = true;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        admin.CreateGate = release.Task;
        using var cancellation = new CancellationTokenSource();

        var first = dispatcher.GetPublisher("topic-a").EnsureTopicExists(cancellation.Token).AsTask();
        var second = dispatcher.GetPublisher("topic-a").EnsureTopicExists().AsTask();
        await cancellation.CancelAsync().ConfigureAwait(false);

        Assert.That(async () => await first.ConfigureAwait(false), Throws.InstanceOf<OperationCanceledException>());

        release.SetResult();
        await second.ConfigureAwait(false);

        Assert.That(admin.CreateAttempts, Is.EqualTo(new[] { "topic-a", "topic-a" }));
    }

    [Test]
    public async Task GetClient_BuildFails_RetriesOnNextCall()
    {
        var settings = new GooglePubSubTransportSettings(new GooglePubSubTransportOptions
        {
            EmulatorDetection = EmulatorDetection.ProductionOnly,
            ServiceEndpoint = "localhost:1"
        }, "project");
        var services = new ServiceCollection();
        services.AddSingleton(ChannelCredentials.Insecure);
        var provider = new FailOnceServiceProvider(services.BuildServiceProvider(), typeof(ChannelCredentials));
        var dispatcher = new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, provider), setupInfrastructure: false, NullLogger<GooglePubSubMessageDispatcher>.Instance);

        Assert.That(async () => await dispatcher.GetPublisher("queue").GetClient().ConfigureAwait(false), Throws.InvalidOperationException);

        var publisher = await dispatcher.GetPublisher("queue").GetClient().ConfigureAwait(false);

        Assert.That(publisher.TopicName.TopicId, Is.EqualTo("queue"));
        await dispatcher.ShutdownAsync().ConfigureAwait(false);
    }

    sealed class FailOnceServiceProvider(IServiceProvider inner, Type failingType) : IServiceProvider
    {
        int failed;

        public object? GetService(Type serviceType)
        {
            if (serviceType == failingType && Interlocked.Exchange(ref failed, 1) == 0)
            {
                throw new InvalidOperationException("transient");
            }

            return inner.GetService(serviceType);
        }
    }

    static async Task<(GooglePubSubMessageDispatcher Dispatcher, FakePublisherAdminClient Admin)> CreateDispatcherWithFakeAdmin(CancellationToken cancellationToken)
    {
        var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project" }).CreateSettings(cancellationToken).ConfigureAwait(false);
        var factory = new PubSubClientFactory(settings, null);
        var admin = new FakePublisherAdminClient();

        // The factory has no seam for the admin client; seed its cache instead, as GooglePubSubMessageReceiverTests does.
        typeof(PubSubClientFactory).GetField("publisherAdmin", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(factory, Task.FromResult<PublisherServiceApiClient>(admin));

        var dispatcher = new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), factory, setupInfrastructure: true, NullLogger<GooglePubSubMessageDispatcher>.Instance);
        return (dispatcher, admin);
    }

    sealed class FakePublisherAdminClient : PublisherServiceApiClient
    {
        public ConcurrentDictionary<string, bool> MissingTopicIds { get; } = new();

        // Reported missing by GetTopic, then AlreadyExists by CreateTopic, as when another creator wins the race.
        public ConcurrentDictionary<string, bool> CreatedConcurrentlyTopicIds { get; } = new();

        public ConcurrentQueue<string> CreateAttempts { get; } = new();

        public int FailuresBeforeSuccess { get; set; }

        public Task CreateGate { get; set; } = Task.CompletedTask;

        public override Task<Topic> GetTopicAsync(TopicName topic, CancellationToken cancellationToken = default)
        {
            if (MissingTopicIds.ContainsKey(topic.TopicId) || CreatedConcurrentlyTopicIds.ContainsKey(topic.TopicId))
            {
                throw new RpcException(new Status(StatusCode.NotFound, "missing"));
            }

            return Task.FromResult(new Topic { TopicName = topic });
        }

        public override async Task<Topic> CreateTopicAsync(TopicName name, CancellationToken cancellationToken = default)
        {
            CreateAttempts.Enqueue(name.TopicId);
            await CreateGate.WaitAsync(cancellationToken).ConfigureAwait(false);

            if (FailuresBeforeSuccess > 0)
            {
                FailuresBeforeSuccess--;
                throw new RpcException(new Status(StatusCode.Unavailable, "transient"));
            }

            if (!MissingTopicIds.TryRemove(name.TopicId, out _))
            {
                throw new RpcException(new Status(StatusCode.AlreadyExists, "exists"));
            }

            return new Topic { TopicName = name };
        }
    }

    static TransportTransaction RecoveringTransaction()
    {
        var transaction = new TransportTransaction();
        transaction.Set(new RecoveringMessage("input", "message-id", 1));
        return transaction;
    }

    static OutgoingMessage RetryCopy() => new("message-id", new()
    {
        [Headers.DelayedRetries] = "1",
        [Headers.DelayedRetriesTimestamp] = DateTimeOffsetHelper.ToWireFormattedString(DateTimeOffset.UtcNow)
    }, ReadOnlyMemory<byte>.Empty);

    static TransportOperations RetryOperations(OutgoingMessage message, TimeSpan delay) => new(new TransportOperation(
        message, new UnicastAddressTag("input"), new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(delay) }));

    internal static string ExpectedDelayedDeliveryMessage(string messageId) =>
        $"The Google Pub/Sub transport does not support delayed delivery yet, which includes saga timeouts. Remove the requested delay for message '{messageId}'.";

    static DispatchProperties[] DelayedDispatchProperties() =>
    [
        new() { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) },
        new() { DoNotDeliverBefore = new DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1)) }
    ];

    // The delay check runs before any Pub/Sub client is created, so no service is needed.
    static async Task<GooglePubSubMessageDispatcher> CreateDispatcher(CancellationToken cancellationToken)
    {
        var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project" }).CreateSettings(cancellationToken).ConfigureAwait(false);
        return new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, null), setupInfrastructure: false, NullLogger<GooglePubSubMessageDispatcher>.Instance);
    }

    sealed class SomeEvent : IEvent;
}