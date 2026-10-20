namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Microsoft.Extensions.Logging.Abstractions;
using NServiceBus.Extensibility;
using NServiceBus.Unicast.Messages;
using NUnit.Framework;

// Each test holds a handler open with a gate so that Subscribe/Unsubscribe lands while
// StopReceive or ChangeConcurrency is waiting for it.
[TestFixture]
public class GooglePubSubMessageReceiverTests
{
    const string Input = "input";
    const string EventSubscription = "input-topic-a";
    static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Test]
    public async Task Subscribe_during_StopReceive_starts_pumping_on_next_StartReceive()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);
        var handler = await receiver.HoldHandler(Input, "m1").ConfigureAwait(false);

        var stop = receiver.Instance.StopReceive();
        await receiver.Subscribe().ConfigureAwait(false);
        handler.Release();
        await stop.WaitAsync(Timeout).ConfigureAwait(false);

        Assert.That(receiver.PumpedSubscriptionIds(), Is.Empty);

        await receiver.Instance.StartReceive().ConfigureAwait(false);
        await receiver.Client.WaitForStreams(EventSubscription, 1).ConfigureAwait(false);
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_during_ChangeConcurrency_pumps_with_new_limiter()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);
        var handler = await receiver.HoldHandler(Input, "m1").ConfigureAwait(false);

        var change = receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1));
        await receiver.Subscribe().ConfigureAwait(false);
        handler.Release();
        await change.WaitAsync(Timeout).ConfigureAwait(false);

        await receiver.Deliver(EventSubscription, "m2").ConfigureAwait(false);
        await receiver.Processed("m2").WaitAsync(Timeout).ConfigureAwait(false);
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Unsubscribe_during_ChangeConcurrency_is_not_restarted()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(Input, "m1").ConfigureAwait(false);

        var change = receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1));
        await receiver.Unsubscribe().WaitAsync(Timeout).ConfigureAwait(false);
        handler.Release();
        await change.WaitAsync(Timeout).ConfigureAwait(false);

        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task StopReceive_waits_for_pump_being_unsubscribed()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(EventSubscription, "m1").ConfigureAwait(false);

        var unsubscribe = receiver.Unsubscribe();
        var stop = receiver.Instance.StopReceive();
        var handlerRunningWhenStopped = stop.ContinueWith(_ => !handler.Exited.IsCompleted, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        handler.Release();
        await Task.WhenAll(unsubscribe, stop).WaitAsync(Timeout).ConfigureAwait(false);

        Assert.That(await handlerRunningWhenStopped.ConfigureAwait(false), Is.False);
    }

    [Test]
    public async Task ChangeConcurrency_during_Unsubscribe_completes_both()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(EventSubscription, "m1").ConfigureAwait(false);

        var unsubscribe = receiver.Unsubscribe();
        var change = receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1));
        handler.Release();
        await Task.WhenAll(unsubscribe, change).WaitAsync(Timeout).ConfigureAwait(false);

        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        await receiver.Client.WaitForStreams(Input, 2).ConfigureAwait(false);
        await receiver.Deliver(Input, "m2").ConfigureAwait(false);
        await receiver.Processed("m2").WaitAsync(Timeout).ConfigureAwait(false);
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task ChangeConcurrency_with_canceled_token_does_not_restart()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);

        await Assert.CatchAsync<OperationCanceledException>(() => receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1), new CancellationToken(true))).ConfigureAwait(false);
        Assert.That(receiver.PumpedSubscriptionIds(), Is.Empty);
    }

    [Test]
    public async Task StartReceive_after_StopReceive_restarts_event_subscriptions()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true).ConfigureAwait(false);

        await receiver.Instance.StopReceive().ConfigureAwait(false);
        await receiver.Instance.StartReceive().ConfigureAwait(false);

        await receiver.Client.WaitForStreams(EventSubscription, 2).ConfigureAwait(false);
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    sealed class SomeEvent : IEvent;

    sealed class HeldHandler
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseSignal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task Exited => exited.Task;

        public void Release() => ReleaseSignal.SetResult();

        public void MarkExited() => exited.SetResult();

        readonly TaskCompletionSource exited = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    sealed class Receiver
    {
        readonly ConcurrentDictionary<string, HeldHandler> heldHandlers = new();
        readonly ConcurrentDictionary<string, TaskCompletionSource> processed = new();

        public FakeSubscriberServiceApiClient Client { get; } = new();

        public GooglePubSubMessageReceiver Instance { get; private set; } = null!;

        public static async Task<Receiver> Start(bool subscribeBeforeStart = false, CancellationToken cancellationToken = default)
        {
            var receiver = new Receiver();
            var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project" }).CreateSettings(cancellationToken).ConfigureAwait(false);

            // The factory has no seam for the subscriber admin client; seed its cache instead.
            var factory = new PubSubClientFactory(settings, null);
            typeof(PubSubClientFactory).GetField("subscriberAdmin", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(factory, Task.FromResult<SubscriberServiceApiClient>(receiver.Client));

            var topology = new PubSubEventTopology();
            topology.SubscribeTo<SomeEvent>("topic-a");

            receiver.Instance = new GooglePubSubMessageReceiver("main", Input, settings, (_, _, _) => { }, true, topology, false, factory, NullLogger.Instance);
            await receiver.Instance.Initialize(new PushRuntimeSettings(4), receiver.OnMessage, (_, _) => Task.FromResult(ErrorHandleResult.Handled), cancellationToken).ConfigureAwait(false);

            if (subscribeBeforeStart)
            {
                await receiver.Subscribe(cancellationToken).ConfigureAwait(false);
            }

            await receiver.Instance.StartReceive(cancellationToken).ConfigureAwait(false);
            await receiver.Client.WaitForStreams(Input, 1, cancellationToken).ConfigureAwait(false);

            if (subscribeBeforeStart)
            {
                await receiver.Client.WaitForStreams(EventSubscription, 1, cancellationToken).ConfigureAwait(false);
            }

            return receiver;
        }

        public Task Subscribe(CancellationToken cancellationToken = default) =>
            Instance.Subscriptions!.SubscribeAll([new MessageMetadata(typeof(SomeEvent))], new ContextBag(), cancellationToken);

        public Task Unsubscribe(CancellationToken cancellationToken = default) =>
            Instance.Subscriptions!.Unsubscribe(new MessageMetadata(typeof(SomeEvent)), new ContextBag(), cancellationToken);

        public async Task<HeldHandler> HoldHandler(string subscriptionId, string messageId, CancellationToken cancellationToken = default)
        {
            var handler = heldHandlers.GetOrAdd(messageId, _ => new HeldHandler());
            await Deliver(subscriptionId, messageId, cancellationToken).ConfigureAwait(false);
            await handler.Entered.Task.WaitAsync(Timeout, cancellationToken).ConfigureAwait(false);
            return handler;
        }

        public Task Processed(string messageId, CancellationToken cancellationToken = default) => ProcessedSignal(messageId).Task.WaitAsync(cancellationToken);

        public string[] PumpedSubscriptionIds()
        {
            var pumps = (IDictionary)typeof(GooglePubSubMessageReceiver).GetField("pumps", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Instance)!;
            return [.. pumps.Keys.Cast<string>().Order(StringComparer.Ordinal)];
        }

        public async Task Deliver(string subscriptionId, string messageId, CancellationToken cancellationToken = default)
        {
            var stream = await Client.LatestStream(subscriptionId, cancellationToken).ConfigureAwait(false);
            await stream.Responses.Writer.WriteAsync(new StreamingPullResponse
            {
                ReceivedMessages = { new ReceivedMessage { AckId = messageId + "-ack", Message = new PubsubMessage { MessageId = messageId } } }
            }, cancellationToken).ConfigureAwait(false);
        }

        async Task OnMessage(MessageContext context, CancellationToken cancellationToken)
        {
            if (heldHandlers.TryGetValue(context.NativeMessageId, out var handler))
            {
                handler.Entered.TrySetResult();
                await handler.ReleaseSignal.Task.ConfigureAwait(false);
                handler.MarkExited();
            }

            ProcessedSignal(context.NativeMessageId).TrySetResult();
        }

        TaskCompletionSource ProcessedSignal(string messageId) =>
            processed.GetOrAdd(messageId, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    sealed class FakeStream
    {
        public Channel<StreamingPullResponse> Responses { get; } = Channel.CreateUnbounded<StreamingPullResponse>();
    }

    // WriteAsync/CompleteAsync/MoveNext implement fixed Grpc.Core interface signatures - neither a
    // CancellationToken parameter nor an optional one is possible here.
#pragma warning disable PS0018, PS0003
    sealed class FakeRequestWriter(FakeSubscriberServiceApiClient client, FakeStream stream) : IClientStreamWriter<StreamingPullRequest>
    {
        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(StreamingPullRequest message)
        {
            client.Opened(message.SubscriptionAsSubscriptionName.SubscriptionId, stream);
            return Task.CompletedTask;
        }

        public Task CompleteAsync() => Task.CompletedTask;
    }

    sealed class FakeResponseReader(Channel<StreamingPullResponse> responses) : IAsyncStreamReader<StreamingPullResponse>
    {
        public StreamingPullResponse Current { get; private set; } = null!;

        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (await responses.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false) && responses.Reader.TryRead(out var response))
            {
                Current = response;
                return true;
            }

            return false;
        }
    }
#pragma warning restore PS0018, PS0003

    sealed class FakeStreamingPullStream : SubscriberServiceApiClient.StreamingPullStream
    {
        public FakeStreamingPullStream(FakeSubscriberServiceApiClient client, FakeStream stream) =>
            GrpcCall = new AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse>(
                new FakeRequestWriter(client, stream),
                new FakeResponseReader(stream.Responses),
                Task.FromResult(new Metadata()),
                () => new Status(StatusCode.OK, string.Empty),
                () => [],
                () => { });

        public override AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse> GrpcCall { get; }

        public override Task WriteAsync(StreamingPullRequest message) => GrpcCall.RequestStream.WriteAsync(message);
    }

    // Records every StreamingPull connection by the subscription in its initial request, so tests
    // can wait for a pump to (re)connect and deliver to the connection it is reading.
    sealed class FakeSubscriberServiceApiClient : SubscriberServiceApiClient
    {
        readonly object streamsLock = new();
        readonly Dictionary<string, List<FakeStream>> streams = new(StringComparer.Ordinal);
        readonly List<TaskCompletionSource> streamWaiters = [];

        public override StreamingPullStream StreamingPull(CallSettings? callSettings = null, BidirectionalStreamingSettings? streamingSettings = null) =>
            new FakeStreamingPullStream(this, new FakeStream());

        public void Opened(string subscriptionId, FakeStream stream)
        {
            TaskCompletionSource[] waiters;
            lock (streamsLock)
            {
                if (!streams.TryGetValue(subscriptionId, out var opened))
                {
                    streams[subscriptionId] = opened = [];
                }

                opened.Add(stream);
                waiters = [.. streamWaiters];
                streamWaiters.Clear();
            }

            foreach (var waiter in waiters)
            {
                waiter.TrySetResult();
            }
        }

        public async Task WaitForStreams(string subscriptionId, int count, CancellationToken cancellationToken = default)
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(Timeout);

            while (true)
            {
                var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                lock (streamsLock)
                {
                    if (streams.TryGetValue(subscriptionId, out var opened) && opened.Count >= count)
                    {
                        return;
                    }

                    streamWaiters.Add(changed);
                }

                await changed.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
            }
        }

        public async Task<FakeStream> LatestStream(string subscriptionId, CancellationToken cancellationToken = default)
        {
            await WaitForStreams(subscriptionId, 1, cancellationToken).ConfigureAwait(false);

            lock (streamsLock)
            {
                return streams[subscriptionId][^1];
            }
        }

        // Overrides SubscriberServiceApiClient's fixed virtual signature, whose CancellationToken
        // parameter is not optional either.
#pragma warning disable PS0003
        public override Task AcknowledgeAsync(SubscriptionName subscription, IEnumerable<string> ackIds, CancellationToken cancellationToken) => Task.CompletedTask;

        public override Task ModifyAckDeadlineAsync(SubscriptionName subscription, IEnumerable<string> ackIds, int ackDeadlineSeconds, CancellationToken cancellationToken) => Task.CompletedTask;
#pragma warning restore PS0003
    }
}