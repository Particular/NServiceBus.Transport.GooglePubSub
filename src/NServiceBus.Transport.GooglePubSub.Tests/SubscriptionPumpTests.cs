namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using global::Transport.GooglePubSub;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;

[TestFixture]
public class SubscriptionPumpTests
{
    static readonly SubscriptionName TestSubscription = SubscriptionName.FromProjectSubscription("project", "subscription");

    [Test]
    public async Task Start_SendsInitialRequestWithSubscriptionAndFlowControl()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var pump = CreatePump(client, maxConcurrency: 3);

        pump.Start();
        var request = await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(request.SubscriptionAsSubscriptionName, Is.EqualTo(TestSubscription));
            Assert.That(request.MaxOutstandingMessages, Is.EqualTo(3));
            Assert.That(request.ClientId, Is.Not.Empty);
        });

        await pump.Stop().ConfigureAwait(false);
    }

    [Test]
    public async Task ReceivedMessage_IsProcessedAndAcknowledged()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var messageProcessed = new TaskCompletionSource();
        var processor = new MessageProcessor(
            "input",
            (_, _) =>
            {
                messageProcessed.TrySetResult();
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired),
            (_, _, _) => { });
        var pump = CreatePump(client, maxConcurrency: 1, processor);

        pump.Start();
        await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await stream.Responses.Writer.WriteAsync(new StreamingPullResponse
        {
            ReceivedMessages =
            {
                new ReceivedMessage
                {
                    AckId = "ack-1",
                    Message = new PubsubMessage { MessageId = "message-1", Data = ByteString.CopyFromUtf8("payload") }
                }
            }
        }).ConfigureAwait(false);

        await messageProcessed.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        await WaitUntil(() => client.Acknowledged.Any(ackIds => ackIds.Contains("ack-1")), TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);
    }

    [Test]
    public async Task StreamEnding_ReconnectsImmediately()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var pump = CreatePump(client, maxConcurrency: 1);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        // Pub/Sub periodically closes a StreamingPull connection on its own; the pump must treat the
        // response stream simply ending as a normal reconnect, not a failure requiring backoff.
        firstStream.Responses.Writer.TryComplete();

        var secondRequest = await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        Assert.That(secondRequest.SubscriptionAsSubscriptionName, Is.EqualTo(TestSubscription));

        await pump.Stop().ConfigureAwait(false);
    }

    static async Task WaitUntil(Func<bool> condition, TimeSpan timeout, CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + timeout;

        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                Assert.Fail("Condition was not met within the timeout.");
            }

            await Task.Delay(TimeSpan.FromMilliseconds(20), cancellationToken).ConfigureAwait(false);
        }
    }

    static SubscriptionPump CreatePump(FakeSubscriberServiceApiClient client, int maxConcurrency, MessageProcessor? processor = null) =>
        new(client, TestSubscription, maxConcurrency, new SemaphoreSlim(maxConcurrency, maxConcurrency),
            processor ?? new MessageProcessor("input", (_, _) => Task.CompletedTask, (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired), (_, _, _) => { }),
            NullLogger.Instance);

    sealed class FakeStream
    {
        public Channel<StreamingPullRequest> Requests { get; } = Channel.CreateUnbounded<StreamingPullRequest>();
        public Channel<StreamingPullResponse> Responses { get; } = Channel.CreateUnbounded<StreamingPullResponse>();
    }

    // WriteAsync/CompleteAsync/MoveNext implement fixed Grpc.Core interface signatures - neither a
    // CancellationToken parameter nor an optional one is possible here.
#pragma warning disable PS0018, PS0003
    sealed class FakeRequestWriter(Channel<StreamingPullRequest> requests) : IClientStreamWriter<StreamingPullRequest>
    {
        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(StreamingPullRequest message)
        {
            requests.Writer.TryWrite(message);
            return Task.CompletedTask;
        }

        public Task CompleteAsync()
        {
            requests.Writer.TryComplete();
            return Task.CompletedTask;
        }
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
        public FakeStreamingPullStream(FakeStream fakeStream) =>
            GrpcCall = new AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse>(
                new FakeRequestWriter(fakeStream.Requests),
                new FakeResponseReader(fakeStream.Responses),
                Task.FromResult(new Metadata()),
                () => new Status(StatusCode.OK, string.Empty),
                () => [],
                () => { });

        public override AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse> GrpcCall { get; }

        // BidirectionalStreamingBase's own WriteAsync/GetResponseStream default implementations throw
        // NotImplementedException - only GetResponseStream() is actually implemented (via GrpcCall).
        // WriteAsync must be overridden to route through GrpcCall.RequestStream directly; real request
        // buffering isn't needed for these tests.
        public override Task WriteAsync(StreamingPullRequest message) => GrpcCall.RequestStream.WriteAsync(message);
    }

    sealed class FakeSubscriberServiceApiClient : SubscriberServiceApiClient
    {
        readonly ConcurrentQueue<FakeStream> streamsToReturn = new();

        public ConcurrentBag<IReadOnlyList<string>> Acknowledged { get; } = [];
        public ConcurrentBag<(IReadOnlyList<string> AckIds, int Seconds)> ModifiedDeadlines { get; } = [];

        public FakeStream EnqueueStream()
        {
            var stream = new FakeStream();
            streamsToReturn.Enqueue(stream);
            return stream;
        }

        public override StreamingPullStream StreamingPull(CallSettings? callSettings = null, BidirectionalStreamingSettings? streamingSettings = null)
        {
            if (!streamsToReturn.TryDequeue(out var fakeStream))
            {
                throw new InvalidOperationException("No fake stream was enqueued for this StreamingPull call.");
            }

            return new FakeStreamingPullStream(fakeStream);
        }

        // Overrides SubscriberServiceApiClient's fixed virtual signature, whose CancellationToken
        // parameter is not optional either.
#pragma warning disable PS0003
        public override Task AcknowledgeAsync(SubscriptionName subscription, IEnumerable<string> ackIds, CancellationToken cancellationToken)
        {
            Acknowledged.Add([.. ackIds]);
            return Task.CompletedTask;
        }

        public override Task ModifyAckDeadlineAsync(SubscriptionName subscription, IEnumerable<string> ackIds, int ackDeadlineSeconds, CancellationToken cancellationToken)
        {
            ModifiedDeadlines.Add(([.. ackIds], ackDeadlineSeconds));
            return Task.CompletedTask;
        }
#pragma warning restore PS0003
    }
}
