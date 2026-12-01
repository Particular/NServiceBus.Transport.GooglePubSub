namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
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
        var invoker = new RecordingCallInvoker { TopicExists = false };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(invoker.Calls, Is.EqualTo(new[] { "GetTopic", "CreateTopic" }));
    }

    [Test]
    public async Task EnsureTopicExists_TopicExists_DoesNotCreateIt()
    {
        var invoker = new RecordingCallInvoker();
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(invoker.Calls, Is.EqualTo(new[] { "GetTopic" }));
    }

    [Test]
    public async Task EnsureTopicExists_TopicCreatedConcurrently_SwallowsAlreadyExists()
    {
        var invoker = new RecordingCallInvoker { TopicExists = false, CreatedConcurrently = true };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(invoker.Calls, Is.EqualTo(new[] { "GetTopic", "CreateTopic" }));
    }

    [Test]
    public async Task EnsureTopicExists_CalledTwiceForSameTopic_ChecksOnlyOnce()
    {
        var invoker = new RecordingCallInvoker { TopicExists = false };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);
        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.That(invoker.Calls, Is.EqualTo(new[] { "GetTopic", "CreateTopic" }));
    }

    [Test]
    public async Task EnsureTopicExists_CreationFails_DoesNotCacheFailure()
    {
        var invoker = new RecordingCallInvoker { TopicExists = false, CreateFailures = 1 };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        var exception = await Assert.ThrowsAsync<RpcException>(async () => await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false)).ConfigureAwait(false);
        await dispatcher.GetPublisher("topic-a").EnsureTopicExists().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.StatusCode, Is.EqualTo(StatusCode.Internal));
            Assert.That(invoker.Calls, Is.EqualTo(new[] { "GetTopic", "CreateTopic", "GetTopic", "CreateTopic" }));
        });
    }

    [Test]
    public async Task EnsureTopicExists_FirstCallerCanceled_NextCallerCreatesTopic()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var invoker = new RecordingCallInvoker { TopicExists = false, CreateGate = release.Task };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);
        using var cancellation = new CancellationTokenSource();

        var first = dispatcher.GetPublisher("topic-a").EnsureTopicExists(cancellation.Token).AsTask();
        var second = dispatcher.GetPublisher("topic-a").EnsureTopicExists().AsTask();
        await cancellation.CancelAsync().ConfigureAwait(false);

        Assert.That(async () => await first.ConfigureAwait(false), Throws.InstanceOf<OperationCanceledException>());

        release.SetResult();
        await second.ConfigureAwait(false);

        Assert.That(invoker.Calls.Count(call => call == "CreateTopic"), Is.EqualTo(2));
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task Publish_ChecksTopicOnlyWithInstallers(bool setupInfrastructure)
    {
        var invoker = new RecordingCallInvoker();
        var dispatcher = CreateDispatcherWithCallInvoker(invoker, setupInfrastructure);

        await dispatcher.Dispatch(PublishOperation(), new TransportTransaction()).ConfigureAwait(false);
        await dispatcher.ShutdownAsync().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(invoker.Calls, setupInfrastructure ? Has.Member("GetTopic") : Has.No.Member("GetTopic"));
            Assert.That(invoker.Calls, Has.No.Member("CreateTopic"));
            Assert.That(invoker.Calls, Has.Member("Publish"));
        });
    }

    [Test]
    public async Task Publish_WithInstallers_TopicStillNotFound_Throws()
    {
        var invoker = new RecordingCallInvoker { PublishNotFound = true };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        var dispatch = async () => await dispatcher.Dispatch(PublishOperation(), new TransportTransaction()).ConfigureAwait(false);

        Assert.That(dispatch, Throws.TypeOf<RpcException>().With.Property(nameof(RpcException.StatusCode)).EqualTo(StatusCode.NotFound));
        await dispatcher.ShutdownAsync().ConfigureAwait(false);
    }

    [Test]
    public async Task Publish_WithoutInstallers_TopicNotFound_ThrowsNamingTopicAndEventType()
    {
        var invoker = new RecordingCallInvoker { PublishNotFound = true };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker, setupInfrastructure: false);

        var dispatch = async () => await dispatcher.Dispatch(PublishOperation(), new TransportTransaction()).ConfigureAwait(false);

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(dispatch).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception!.Message, Does.Contain("'topic-a'").And.Contain(typeof(SomeEvent).FullName));
            Assert.That(exception.InnerException, Is.TypeOf<RpcException>().With.Property(nameof(RpcException.StatusCode)).EqualTo(StatusCode.NotFound));
        });
        await dispatcher.ShutdownAsync().ConfigureAwait(false);
    }

    [Test]
    public async Task Publish_WithInstallers_CreatesMissingTopicBeforePublishing()
    {
        var invoker = new RecordingCallInvoker { TopicExists = false };
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);

        await dispatcher.Dispatch(PublishOperation(), new TransportTransaction()).ConfigureAwait(false);
        await dispatcher.ShutdownAsync().ConfigureAwait(false);

        Assert.That(invoker.Calls, Is.EqualTo(new[] { "GetTopic", "CreateTopic", "Publish" }));
    }

    [Test]
    public async Task Publish_UnmappedInterface_ThrowsBeforeAnyPubSubCall()
    {
        var invoker = new RecordingCallInvoker();
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);
        var operation = new TransportOperation(new OutgoingMessage("message-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(ISomeEvent)));

        var dispatch = async () => await dispatcher.Dispatch(new TransportOperations(operation), new TransportTransaction()).ConfigureAwait(false);

        Assert.That(dispatch, Throws.InvalidOperationException.With.Message.Contain(typeof(ISomeEvent).FullName));
        Assert.That(invoker.Calls, Is.Empty);
        await dispatcher.ShutdownAsync().ConfigureAwait(false);
    }

    [Test]
    public async Task Dispatch_UnmappedInterfacePublishInBatch_DispatchesNoOperation()
    {
        var invoker = new RecordingCallInvoker();
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);
        var send = new TransportOperation(new OutgoingMessage("send-id", [], ReadOnlyMemory<byte>.Empty), new UnicastAddressTag("destination"));
        var publish = new TransportOperation(new OutgoingMessage("publish-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent)));
        var unmappedPublish = new TransportOperation(new OutgoingMessage("unmapped-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(ISomeEvent)));

        var dispatch = async () => await dispatcher.Dispatch(new TransportOperations(send, publish, unmappedPublish), new TransportTransaction()).ConfigureAwait(false);

        Assert.That(dispatch, Throws.InvalidOperationException.With.Message.Contain(typeof(ISomeEvent).FullName));
        await dispatcher.ShutdownAsync().ConfigureAwait(false);
        Assert.That(invoker.Calls, Is.Empty);
    }

    [TestCaseSource(nameof(DelayedOperations))]
    public async Task Dispatch_DelayedOperationInBatch_DispatchesNoOperation(TransportOperation delayed)
    {
        var invoker = new RecordingCallInvoker();
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);
        var send = new TransportOperation(new OutgoingMessage("send-id", [], ReadOnlyMemory<byte>.Empty), new UnicastAddressTag("destination"));
        var publish = new TransportOperation(new OutgoingMessage("publish-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent)));

        var dispatch = async () => await dispatcher.Dispatch(new TransportOperations(send, publish, delayed), new TransportTransaction()).ConfigureAwait(false);

        Assert.That(dispatch, Throws.TypeOf<NotSupportedException>().With.Message.EqualTo(ExpectedDelayedDeliveryMessage("delayed-id")));
        await dispatcher.ShutdownAsync().ConfigureAwait(false);
        Assert.That(invoker.Calls, Is.Empty);
    }

    [Test]
    public async Task Dispatch_SatelliteRetryInBatch_CapturesRetryAndDispatchesOtherOperations()
    {
        var invoker = new RecordingCallInvoker();
        var dispatcher = CreateDispatcherWithCallInvoker(invoker);
        var transaction = RecoveringTransaction();
        var retry = new TransportOperation(RetryCopy(), new UnicastAddressTag("input"), new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) });
        var send = new TransportOperation(new OutgoingMessage("send-id", [], ReadOnlyMemory<byte>.Empty), new UnicastAddressTag("destination"));
        var publish = new TransportOperation(new OutgoingMessage("publish-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent)));

        await dispatcher.Dispatch(new TransportOperations(retry, send, publish), transaction).ConfigureAwait(false);
        await dispatcher.ShutdownAsync().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(transaction.Get<PendingDelayedRetry>().Delay, Is.EqualTo(TimeSpan.FromSeconds(5)));
            Assert.That(invoker.Calls.Count(call => call == "Publish"), Is.EqualTo(2));
        });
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

    static TransportOperations PublishOperation() =>
        new(new TransportOperation(new OutgoingMessage("message-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent))));

    static GooglePubSubMessageDispatcher CreateDispatcherWithCallInvoker(CallInvoker invoker, bool setupInfrastructure = true)
    {
        var settings = new GooglePubSubTransportSettings(new GooglePubSubTransportOptions(), "project");
        var services = new ServiceCollection();
        services.AddSingleton(invoker);
        var topology = new PubSubEventTopology();
        topology.PublishTo<SomeEvent>("topic-a");
        return new GooglePubSubMessageDispatcher(settings, topology, new PubSubClientFactory(settings, services.BuildServiceProvider()), setupInfrastructure, NullLogger<GooglePubSubMessageDispatcher>.Instance);
    }

    // Answers the administration and publish calls the dispatcher makes, and records their method names in order.
    sealed class RecordingCallInvoker : CallInvoker
    {
        public bool TopicExists { get; set; } = true;

        // GetTopic reports the topic missing, then CreateTopic reports AlreadyExists, as when another creator wins the race.
        public bool CreatedConcurrently { get; set; }

        // Internal, because the client library retries CreateTopic on Unavailable.
        public int CreateFailures { get; set; }

        public Task CreateGate { get; set; } = Task.CompletedTask;

        public bool PublishNotFound { get; set; }

        public ConcurrentQueue<string> Calls { get; } = new();

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
        {
            Calls.Enqueue(method.Name);
            return new AsyncUnaryCall<TResponse>(Respond<TResponse>(request!, options.CancellationToken), Task.FromResult(new Metadata()), () => Status.DefaultSuccess, () => [], () => { });
        }

        async Task<TResponse> Respond<TResponse>(object request, CancellationToken cancellationToken) =>
            (TResponse)await Respond(request, cancellationToken).ConfigureAwait(false);

        async Task<object> Respond(object request, CancellationToken cancellationToken)
        {
            switch (request)
            {
                case GetTopicRequest get:
                    return TopicExists ? new Topic { Name = get.Topic } : throw new RpcException(new Status(StatusCode.NotFound, "missing"));
                case Topic create:
                    await CreateGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                    if (CreateFailures > 0)
                    {
                        CreateFailures--;
                        throw new RpcException(new Status(StatusCode.Internal, "failed"));
                    }

                    if (CreatedConcurrently || TopicExists)
                    {
                        throw new RpcException(new Status(StatusCode.AlreadyExists, "exists"));
                    }

                    TopicExists = true;
                    return create;
                case PublishRequest when PublishNotFound:
                    throw new RpcException(new Status(StatusCode.NotFound, "missing"));
                case PublishRequest publish:
                    return new PublishResponse { MessageIds = { publish.Messages.Select((_, index) => index.ToString(CultureInfo.InvariantCulture)) } };
                default:
                    throw new NotSupportedException(request.GetType().Name);
            }
        }

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            throw new NotSupportedException();

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();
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

    static TestCaseData[] DelayedOperations() =>
    [
        new TestCaseData(new TransportOperation(new OutgoingMessage("delayed-id", [], ReadOnlyMemory<byte>.Empty), new UnicastAddressTag("destination"), new DispatchProperties { DelayDeliveryWith = new DelayDeliveryWith(TimeSpan.FromSeconds(5)) })).SetArgDisplayNames("send"),
        new TestCaseData(new TransportOperation(new OutgoingMessage("delayed-id", [], ReadOnlyMemory<byte>.Empty), new MulticastAddressTag(typeof(SomeEvent)), new DispatchProperties { DoNotDeliverBefore = new DoNotDeliverBefore(DateTimeOffset.UtcNow.AddMinutes(1)) })).SetArgDisplayNames("publish")
    ];

    // The delay check runs before any Pub/Sub client is created, so no service is needed.
    static async Task<GooglePubSubMessageDispatcher> CreateDispatcher(CancellationToken cancellationToken)
    {
        var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project" }).CreateSettings(cancellationToken).ConfigureAwait(false);
        return new GooglePubSubMessageDispatcher(settings, new PubSubEventTopology(), new PubSubClientFactory(settings, null), setupInfrastructure: false, NullLogger<GooglePubSubMessageDispatcher>.Instance);
    }

    sealed class SomeEvent : IEvent;

    interface ISomeEvent : IEvent;
}