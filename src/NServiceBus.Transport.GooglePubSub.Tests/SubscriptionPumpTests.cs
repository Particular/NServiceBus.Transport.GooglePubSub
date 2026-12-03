namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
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
            Assert.That(request.MaxOutstandingMessages, Is.EqualTo(30), "Messages in a delayed retry count toward the limit, so it is ten times the concurrency.");
            Assert.That(request.MaxOutstandingBytes, Is.EqualTo(100_000_000));
            Assert.That(request.ClientId, Is.Not.Empty);
            Assert.That(request.ProtocolVersion, Is.EqualTo(1));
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
            (_, _, _) => { },
            NullLogger.Instance,
            UnexpectedErrorQueue.Instance);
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
    public async Task Acknowledge_ReceivesResponseDateHeader_RecordsItOnServerClockOffset()
    {
        var time = new FakeTimeProvider();
        time.SetUtcNow(new DateTimeOffset(2026, 11, 18, 12, 0, 0, TimeSpan.Zero));
        var serverTime = time.GetUtcNow() - TimeSpan.FromSeconds(4);
        var serverClockOffset = new ServerClockOffset(time);
        var client = new FakeSubscriberServiceApiClient { ResponseDateHeader = serverTime.ToString("r", CultureInfo.InvariantCulture) };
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
            (_, _, _) => { },
            NullLogger.Instance,
            UnexpectedErrorQueue.Instance);
        var pump = CreatePump(client, maxConcurrency: 1, processor, timeProvider: time, serverClockOffset: serverClockOffset);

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

        Assert.That(serverClockOffset.GetCorrectedUtcNow(), Is.EqualTo(serverTime),
            "The pump's Acknowledge call carried the fake's response date header, so ServerClockOffset measured the drift from it.");
    }

    [Test]
    public async Task FailedAcknowledgement_AcknowledgesRedeliveryWithoutProcessing()
    {
        var client = new FakeSubscriberServiceApiClient { FailAcknowledgements = 1 };
        var stream = client.EnqueueStream();
        var handlerInvocations = 0;
        var processor = new MessageProcessor(
            "input",
            (_, _) =>
            {
                Interlocked.Increment(ref handlerInvocations);
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired),
            (_, _, _) => { },
            NullLogger.Instance,
            UnexpectedErrorQueue.Instance);
        var pump = CreatePump(client, maxConcurrency: 1, processor);

        pump.Start();
        await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await stream.Responses.Writer.WriteAsync(Delivery("ack-1")).ConfigureAwait(false);
        await WaitUntil(() => client.FailedAcknowledgements.Contains("ack-1"), TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await stream.Responses.Writer.WriteAsync(Delivery("ack-2")).ConfigureAwait(false);
        await WaitUntil(() => client.Acknowledged.Any(ackIds => ackIds.Contains("ack-2")), TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(handlerInvocations, Is.EqualTo(1));

        static StreamingPullResponse Delivery(string ackId) => new()
        {
            ReceivedMessages =
            {
                new ReceivedMessage
                {
                    AckId = ackId,
                    Message = new PubsubMessage { MessageId = "message-1", Data = ByteString.CopyFromUtf8("payload") }
                }
            }
        };
    }

    [Test]
    public async Task StreamEndingAfterResponse_ReconnectsImmediately()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var pump = CreatePump(client, maxConcurrency: 1);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await firstStream.Responses.Writer.WriteAsync(new StreamingPullResponse()).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete();

        // Tighter than the 1-second backoff a stream without a response would wait.
        var secondRequest = await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500)).ConfigureAwait(false);
        Assert.That(secondRequest.SubscriptionAsSubscriptionName, Is.EqualTo(TestSubscription));

        await pump.Stop().ConfigureAwait(false);
    }

    [Test]
    public async Task StreamEndingWithoutResponse_BacksOffAndLogsWarning()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var logger = new CapturingLogger();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger, timeProvider: time);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        firstStream.Responses.Writer.TryComplete();

        await WaitUntil(() => logger.Warnings.Any(), TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(secondStream.Requests.Reader.Count, Is.Zero, "The pump should wait for the backoff before reconnecting.");

        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => secondStream.Requests.Reader.Count > 0, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(logger.Warnings, Has.Some.Contains("failed"));
    }

    [Test]
    public async Task SlowFailingConnectionAttempt_CountsAsFailure()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        _ = client.EnqueueStream();
        firstStream.HoldInitialWrite();
        secondStream.HoldInitialWrite();
        var logger = new CapturingLogger();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            timeProvider: time);

        pump.Start();

        // A connection attempt into an unreachable network fails after about 127 seconds on Linux.
        await firstStream.InitialWriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        time.Advance(TimeSpan.FromSeconds(127));
        firstStream.FailInitialWrite(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => secondStream.InitialWriteStarted.Task.IsCompleted, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(criticalErrors, Is.Empty, "The first failure only arms the circuit breaker.");

        time.Advance(TimeSpan.FromSeconds(127));
        secondStream.FailInitialWrite(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        // The breaker has been armed for more than its 2-minute default threshold.
        await WaitUntil(() => !criticalErrors.IsEmpty, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(logger.Warnings.Count(warning => warning.Contains("failed")), Is.EqualTo(2));
    }

    [Test]
    public async Task SilentStream_IsClosedAfterSilenceTimeout_BacksOffAndLogsWarning()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var logger = new CapturingLogger();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger, timeProvider: time);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        // Pub/Sub answers a keepalive, then the connection goes silent.
        await firstStream.Responses.Writer.WriteAsync(new StreamingPullResponse()).ConfigureAwait(false);
        await firstStream.ResponseRead(2).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        time.Advance(TimeSpan.FromSeconds(44));
        await Task.Delay(TimeSpan.FromMilliseconds(100)).ConfigureAwait(false);
        Assert.That(logger.Warnings, Is.Empty, "The stream should stay open until the silence timeout passes.");

        time.Advance(TimeSpan.FromSeconds(1));
        await WaitUntil(() => logger.Warnings.Any(), TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(secondStream.Requests.Reader.Count, Is.Zero, "The pump should wait for the backoff before reconnecting.");

        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => secondStream.Requests.Reader.Count > 0, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(logger.Warnings, Has.Some.Contains("received no response for 00:00:45"));
    }

    [Test]
    public async Task SilentStreams_PersistPastThreshold_RaiseCriticalError()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        for (var i = 0; i < 6; i++)
        {
            _ = client.EnqueueStream();
        }

        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            timeProvider: time);

        pump.Start();

        // Each stream goes silent after 45 seconds; the fourth failure is more than 2 minutes after the first.
        await AdvanceUntil(time, TimeSpan.FromSeconds(1), () => !criticalErrors.IsEmpty, TimeSpan.FromMinutes(10), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(criticalErrors, Has.Count.EqualTo(1));
            Assert.That(criticalErrors.Single().Exception, Is.InstanceOf<TimeoutException>());
        });
    }

    [Test]
    public async Task UnhealthyStream_FailsWithoutDeliveringAnything_BacksOffAndLogsWarning()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var logger = new CapturingLogger();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger);

        var elapsed = Stopwatch.StartNew();
        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(elapsed.Elapsed, Is.GreaterThanOrEqualTo(TimeSpan.FromMilliseconds(800)),
                "A stream that never delivered anything should back off before reconnecting.");
            Assert.That(logger.Warnings, Has.Some.Contains("failed"));
        });
    }

    [Test]
    public async Task HealthyStream_EndsWithException_ReconnectsImmediatelyAndLogsInformation()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var logger = new CapturingLogger();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await firstStream.Responses.Writer.WriteAsync(Response("ack-1", "message-1")).ConfigureAwait(false);
        await firstStream.ResponseRead(1).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        // Tighter than the 1-second backoff a non-reset would wait, so a regression fails this, not just times out slowly.
        var secondRequest = await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(secondRequest.SubscriptionAsSubscriptionName, Is.EqualTo(TestSubscription));
            Assert.That(logger.Information, Has.Some.Contains("healthy"));
            Assert.That(logger.Warnings, Is.Empty);
        });
    }

    [Test]
    public async Task OpenStream_SendsEmptyKeepAliveRequests()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var pump = CreatePump(client, maxConcurrency: 1, keepAliveInterval: TimeSpan.FromMilliseconds(50));

        pump.Start();
        await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        var firstKeepAlive = await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        var secondKeepAlive = await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(firstKeepAlive, Is.EqualTo(new StreamingPullRequest()));
            Assert.That(secondKeepAlive, Is.EqualTo(new StreamingPullRequest()));
        });
    }

    [Test]
    public async Task KeepAliveReply_MakesStreamHealthy()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var logger = new CapturingLogger();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        // Pub/Sub answers a keepalive with a response that carries no messages.
        await firstStream.Responses.Writer.WriteAsync(new StreamingPullResponse()).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        // Tighter than the 1-second backoff an unhealthy stream would wait.
        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromMilliseconds(500)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(logger.Warnings, Is.Empty);
    }

    [Test]
    public async Task Stop_CompletesWhenStreamFailsWithNonCancellationExceptionDuringStop()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var pump = CreatePump(client, maxConcurrency: 1);
        stream.FaultOnNextRead = new RpcException(new Status(StatusCode.Unavailable, "simulated"));

        pump.Start();
        await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        await stream.FaultReady.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        var stopTask = pump.Stop();
        await WaitUntil(() => PullCancellation(pump).Token.IsCancellationRequested, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        // Simulates a connectivity failure (a status other than Cancelled) that only surfaces once
        // Stop has already requested cancellation, not from the token itself.
        stream.ReleaseFault.TrySetResult();

        await stopTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
    }

    [Test]
    public async Task UnhealthyStream_PersistsPastThreshold_RaisesCriticalErrorOnce()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var thirdStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            criticalErrorThreshold: TimeSpan.FromMilliseconds(50));

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        // The first failure arms the breaker but is still within the threshold. By the second
        // failure, the 1-second backoff after the first has already exceeded the 50ms threshold.
        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        await WaitUntil(() => !criticalErrors.IsEmpty, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await thirdStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        thirdStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));
        await Task.Delay(TimeSpan.FromMilliseconds(200)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(criticalErrors, Has.Count.EqualTo(1), "The critical error should be raised only once per outage.");
    }

    [Test]
    public async Task HealthyStream_BetweenOutages_AllowsCriticalErrorAgain()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var thirdStream = client.EnqueueStream();
        var fourthStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            criticalErrorThreshold: TimeSpan.FromMilliseconds(50));

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        await WaitUntil(() => !criticalErrors.IsEmpty, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        // A healthy stream disarms the breaker for this outage.
        await thirdStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        await thirdStream.Responses.Writer.WriteAsync(Response("ack-1", "message-1")).ConfigureAwait(false);
        await thirdStream.ResponseRead(1).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        thirdStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        // A new outage starts here and should be able to raise its own critical error.
        await fourthStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        fourthStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.Unavailable, "simulated")));

        await WaitUntil(() => criticalErrors.Count == 2, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);
    }

    [Test]
    public async Task UnrecoverableStatus_LogsAtErrorLevel()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var logger = new CapturingLogger();
        var pump = CreatePump(client, maxConcurrency: 1, logger: logger);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.PermissionDenied, "simulated")));

        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(logger.Errors, Has.Some.Contains("will not recover on its own"));
            Assert.That(logger.Warnings, Has.None.Contains("will not recover on its own"));
        });
    }

    // A deleted main-queue subscription has no benign explanation - still raises, unchanged.
    [Test]
    public async Task MainQueue_DeletedSubscription_PersistsPastThreshold_RaisesCriticalError()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            criticalErrorThreshold: TimeSpan.FromMilliseconds(50));

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        await WaitUntil(() => !criticalErrors.IsEmpty, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.That(criticalErrors, Has.Count.EqualTo(1));
    }

    // A deleted event subscription is expected whenever something deliberately deletes it - another
    // instance calling Unsubscribe, a direct deletion of the native subscription, or infrastructure-as-
    // code replacing it under the same ID - while this instance still runs. The pump retries for the
    // grace period in case it comes back, then retires itself instead of retrying forever or raising a
    // critical error. See docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
    [Test]
    public async Task EventSubscription_DeletedSubscription_PersistsPastGracePeriod_StopsPumpWithoutRaisingCriticalError()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var deletedSubscriptionIds = new ConcurrentQueue<string>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            criticalErrorThreshold: TimeSpan.FromMilliseconds(50),
            subscriptionDeleted: (subscriptionId, _) => deletedSubscriptionIds.Enqueue(subscriptionId),
            timeProvider: time);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        // The grace period (50ms) is shorter than the mandatory 1-second backoff before the next
        // attempt, so advancing past that backoff already exceeds it.
        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => secondStream.Requests.Reader.Count > 0, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(deletedSubscriptionIds, Is.Empty, "The first NotFound should only start the grace period, not retire the pump.");

        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        await WaitUntil(() => !deletedSubscriptionIds.IsEmpty, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(SpinWait.SpinUntil(() => PullLoop(pump)!.IsCompleted, TimeSpan.FromSeconds(5)), Is.True,
            "The pull loop should end on its own instead of retrying a subscription that still appears gone after the grace period.");

        // Stop must still complete cleanly on a pump that already retired its own pull loop.
        await pump.Stop().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(deletedSubscriptionIds, Has.Count.EqualTo(1));
            Assert.That(deletedSubscriptionIds.Single(), Is.EqualTo(TestSubscription.SubscriptionId));
            Assert.That(criticalErrors, Is.Empty);
            Assert.That(client.StreamsRemaining, Is.EqualTo(0), "The pump should not open another stream after retiring.");
        });
    }

    // Covers infrastructure-as-code replacing a subscription under the same ID while instances keep
    // running: the pump must pick it back up instead of having already retired.
    [Test]
    public async Task EventSubscription_DeletedSubscriptionRecreatedWithinGracePeriod_KeepsPumping()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var deletedSubscriptionIds = new ConcurrentQueue<string>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            subscriptionDeleted: (subscriptionId, _) => deletedSubscriptionIds.Enqueue(subscriptionId),
            timeProvider: time);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => secondStream.Requests.Reader.Count > 0, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        // The subscription was recreated under the same ID - the next attempt succeeds.
        await secondStream.Responses.Writer.WriteAsync(new StreamingPullResponse()).ConfigureAwait(false);
        await secondStream.ResponseRead(1).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(deletedSubscriptionIds, Is.Empty, "A delivery means the subscription came back; the pump must not retire.");
            Assert.That(criticalErrors, Is.Empty);
        });
    }

    // Covers a subscription deleted again while the stream that proved its recreation is still open:
    // RunStream does not return between the delivery and the later failure, so both happen inside one
    // iteration's catch. The grace period must restart from this failure, not reuse the clock from
    // before the recovery.
    [Test]
    public async Task EventSubscription_DeletedSubscriptionRecoveredThenDeletedAgainOnSameStream_RestartsGracePeriod()
    {
        var time = new FakeTimeProvider();
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var thirdStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var deletedSubscriptionIds = new ConcurrentQueue<string>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            criticalErrorThreshold: TimeSpan.FromMilliseconds(50),
            subscriptionDeleted: (subscriptionId, _) => deletedSubscriptionIds.Enqueue(subscriptionId),
            timeProvider: time);

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        // The 1-second mandatory backoff alone already exceeds the 50ms grace period, so a reset that
        // only happened at an iteration boundary would already be too late by the time this opens.
        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => secondStream.Requests.Reader.Count > 0, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        // The subscription was recreated under the same ID, and this stream proves it - then it is
        // deleted again while this same stream is still open.
        await secondStream.Responses.Writer.WriteAsync(new StreamingPullResponse()).ConfigureAwait(false);
        await secondStream.ResponseRead(1).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        await AdvanceUntil(time, TimeSpan.FromMilliseconds(100), () => thirdStream.Requests.Reader.Count > 0, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(deletedSubscriptionIds, Is.Empty, "The recovery on the second stream should restart the grace period, not retire the pump against the clock from before it.");

        await pump.Stop().ConfigureAwait(false);

        Assert.That(criticalErrors, Is.Empty);
    }

    // A genuine permission problem on an event subscription is not "someone unsubscribed" - still raises.
    [Test]
    public async Task EventSubscription_PermissionDenied_PersistsPastThreshold_RaisesCriticalError()
    {
        var client = new FakeSubscriberServiceApiClient();
        var firstStream = client.EnqueueStream();
        var secondStream = client.EnqueueStream();
        var criticalErrors = new ConcurrentQueue<(string Message, Exception Exception)>();
        var deletedSubscriptionIds = new ConcurrentQueue<string>();
        var pump = CreatePump(client, maxConcurrency: 1,
            criticalErrorAction: (message, ex, _) => criticalErrors.Enqueue((message, ex)),
            criticalErrorThreshold: TimeSpan.FromMilliseconds(50),
            subscriptionDeleted: (subscriptionId, _) => deletedSubscriptionIds.Enqueue(subscriptionId));

        pump.Start();
        await firstStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.PermissionDenied, "simulated")));

        await secondStream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.PermissionDenied, "simulated")));

        await WaitUntil(() => !criticalErrors.IsEmpty, TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);

        await pump.Stop().ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(criticalErrors, Has.Count.EqualTo(1));
            Assert.That(deletedSubscriptionIds, Is.Empty);
        });
    }

    [Test]
    public async Task Stop_NacksMessageWaitingForSlotWithoutWaitingForInFlightHandler()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var nackOfB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        client.ModifyingAckDeadline = (ackIds, seconds) =>
        {
            if (seconds == 0 && ackIds.Contains("ack-B"))
            {
                nackOfB.TrySetResult();
            }

            return Task.CompletedTask;
        };
        var (pump, releaseHandlerA) = await StartWithMessageWaitingForSlot(client, stream, CancellationToken.None).ConfigureAwait(false);

        var stopTask = pump.Stop();
        await nackOfB.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        Assert.That(stopTask.IsCompleted, Is.False, "The handler for message A is still running.");

        releaseHandlerA.SetResult();
        await stopTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
    }

    [Test]
    public async Task Stop_NacksMessageWaitingForSlotOnlyAfterRenewalInProgressCompletes()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var renewalOfBStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRenewalOfB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nackOfB = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        client.ModifyingAckDeadline = (ackIds, seconds) =>
        {
            if (!ackIds.Contains("ack-B"))
            {
                return Task.CompletedTask;
            }

            if (seconds == 0)
            {
                nackOfB.TrySetResult(client.ModifiedDeadlines.Any(deadline => deadline.Seconds > 0 && deadline.AckIds.Contains("ack-B")));
                return Task.CompletedTask;
            }

            renewalOfBStarted.TrySetResult();
            return releaseRenewalOfB.Task;
        };
        var (pump, releaseHandlerA) = await StartWithMessageWaitingForSlot(client, stream, CancellationToken.None).ConfigureAwait(false);

        // The first renewal tick includes B, because a lease is due as soon as the message arrives.
        await renewalOfBStarted.Task.WaitAsync(TimeSpan.FromSeconds(15)).ConfigureAwait(false);

        var stopTask = pump.Stop();

        // The lease is removed before the nack waits for the running renewal.
        Assert.That(SpinWait.SpinUntil(() => !LeasedAckIds(pump).Contains("ack-B"), TimeSpan.FromSeconds(5)), Is.True);

        releaseRenewalOfB.SetResult();
        var renewalCompletedBeforeNack = await nackOfB.Task.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        releaseHandlerA.SetResult();
        await stopTask.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        Assert.That(renewalCompletedBeforeNack, Is.True);
    }

    [Test]
    public async Task Stop_NacksMessageThatGetsSlotAfterStopStarted()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var handlerCalled = false;
        var processor = new MessageProcessor(
            "input",
            (_, _) =>
            {
                handlerCalled = true;
                return Task.CompletedTask;
            },
            (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired),
            (_, _, _) => { },
            NullLogger.Instance,
            UnexpectedErrorQueue.Instance);
        using var limiter = new SemaphoreSlim(0, 1);
        var pump = new SubscriptionPump(client, TestSubscription, 1, limiter, processor, (_, _, _) => { }, NullLogger.Instance);

        pump.Start();
        await stream.Requests.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
        await stream.Responses.Writer.WriteAsync(Response("ack-B", "message-B")).ConfigureAwait(false);

        // The pump reads the second response only after message B is waiting for a slot.
        await stream.ResponseRead(2).WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        // Registered after B's wait, so it runs first: the stop has started, but B's wait is not canceled yet.
        _ = PullCancellation(pump).Token.Register(() => limiter.Release());

        await pump.Stop().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(handlerCalled, Is.False, "A message that gets a slot after the stop started should not be processed.");
            Assert.That(client.ModifiedDeadlines, Has.Some.Matches<(IReadOnlyList<string> AckIds, int Seconds)>(deadline => deadline.Seconds == 0 && deadline.AckIds.Contains("ack-B")));
            Assert.That(client.Acknowledged, Is.Empty);
            Assert.That(limiter.CurrentCount, Is.EqualTo(1), "The slot should be released for other pumps.");
        });
    }

    [Test]
    public async Task LeaseRenewalCap_AppliesOnlyOnceProcessingStarts()
    {
        var client = new FakeSubscriberServiceApiClient();
        var stream = client.EnqueueStream();
        var renewalOfB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        client.ModifyingAckDeadline = (ackIds, seconds) =>
        {
            if (seconds > 0 && ackIds.Contains("ack-B"))
            {
                renewalOfB.TrySetResult();
            }

            return Task.CompletedTask;
        };
        var (pump, releaseHandlerA) = await StartWithMessageWaitingForSlot(client, stream, CancellationToken.None, maxLeaseDuration: TimeSpan.Zero).ConfigureAwait(false);

        // A zero cap stops renewal of a running handler at once, but B is still waiting for the slot A holds.
        await renewalOfB.Task.WaitAsync(TimeSpan.FromSeconds(15)).ConfigureAwait(false);

        releaseHandlerA.SetResult();
        await pump.Stop().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

        Assert.That(client.ModifiedDeadlines, Has.None.Matches<(IReadOnlyList<string> AckIds, int Seconds)>(deadline => deadline.Seconds > 0 && deadline.AckIds.Contains("ack-A")));
    }

    // Concurrency 1: message A takes the only slot and blocks until released, so message B waits for a slot.
    static async Task<(SubscriptionPump Pump, TaskCompletionSource ReleaseHandlerA)> StartWithMessageWaitingForSlot(FakeSubscriberServiceApiClient client, FakeStream stream, CancellationToken cancellationToken, TimeSpan? maxLeaseDuration = null)
    {
        var handlerAStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandlerA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var processor = new MessageProcessor(
            "input",
            async (context, _) =>
            {
                if (context.NativeMessageId == "message-A")
                {
                    handlerAStarted.SetResult();
                    await releaseHandlerA.Task.ConfigureAwait(false);
                }
            },
            (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired),
            (_, _, _) => { },
            NullLogger.Instance,
            UnexpectedErrorQueue.Instance);
        var pump = CreatePump(client, maxConcurrency: 1, processor, maxLeaseDuration: maxLeaseDuration);

        pump.Start();
        await stream.Requests.Reader.ReadAsync(cancellationToken).AsTask().WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);

        await stream.Responses.Writer.WriteAsync(Response("ack-A", "message-A"), cancellationToken).ConfigureAwait(false);
        await stream.Responses.Writer.WriteAsync(Response("ack-B", "message-B"), cancellationToken).ConfigureAwait(false);

        // The pump reads the third response only after it has handed message B to StartProcessing.
        await stream.ResponseRead(3, cancellationToken).WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
        await handlerAStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);

        return (pump, releaseHandlerA);
    }

    static StreamingPullResponse Response(string ackId, string messageId) => new()
    {
        ReceivedMessages = { new ReceivedMessage { AckId = ackId, Message = new PubsubMessage { MessageId = messageId } } }
    };

    static List<string> LeasedAckIds(SubscriptionPump pump)
    {
        var leases = (IDictionary)typeof(SubscriptionPump).GetField("leases", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(pump)!;
        return [.. leases.Keys.Cast<string>()];
    }

    static CancellationTokenSource PullCancellation(SubscriptionPump pump) =>
        (CancellationTokenSource)typeof(SubscriptionPump).GetField("pullCancellation", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(pump)!;

    static Task? PullLoop(SubscriptionPump pump) =>
        (Task?)typeof(SubscriptionPump).GetField("pullLoop", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(pump);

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

    // Pauses between steps so the pump's continuations run before fake time moves on.
    static async Task AdvanceUntil(FakeTimeProvider time, TimeSpan step, Func<bool> condition, TimeSpan limit, CancellationToken cancellationToken)
    {
        var advanced = TimeSpan.Zero;

        while (!condition())
        {
            if (advanced >= limit)
            {
                Assert.Fail($"Condition was not met within {limit} of fake time.");
            }

            time.Advance(step);
            advanced += step;
            await Task.Delay(TimeSpan.FromMilliseconds(10), cancellationToken).ConfigureAwait(false);
        }
    }

    static SubscriptionPump CreatePump(FakeSubscriberServiceApiClient client, int maxConcurrency, MessageProcessor? processor = null, ILogger? logger = null, Action<string, Exception, CancellationToken>? criticalErrorAction = null, TimeSpan? criticalErrorThreshold = null, TimeSpan? keepAliveInterval = null, Action<string, CancellationToken>? subscriptionDeleted = null, TimeProvider? timeProvider = null, TimeSpan? maxLeaseDuration = null, ServerClockOffset? serverClockOffset = null) =>
        new(client, TestSubscription, maxConcurrency, new SemaphoreSlim(maxConcurrency, maxConcurrency),
            processor ?? new MessageProcessor("input", (_, _) => Task.CompletedTask, (_, _) => Task.FromResult(ErrorHandleResult.RetryRequired), (_, _, _) => { }, NullLogger.Instance, UnexpectedErrorQueue.Instance),
            criticalErrorAction ?? ((_, _, _) => { }),
            logger ?? NullLogger.Instance,
            maxLeaseDuration: maxLeaseDuration,
            criticalErrorThreshold: criticalErrorThreshold,
            keepAliveInterval: keepAliveInterval,
            subscriptionDeleted: subscriptionDeleted,
            timeProvider: timeProvider,
            serverClockOffset: serverClockOffset);

    sealed class FakeStream
    {
        readonly ConcurrentDictionary<int, TaskCompletionSource> responseReads = new();
        TaskCompletionSource? initialWriteRelease;
        int responseReadCount;

        // Completes when the pump starts writing the initial request.
        public TaskCompletionSource InitialWriteStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Makes the initial write wait for FailInitialWrite, like a connection attempt that hangs.
        public void HoldInitialWrite() => initialWriteRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void FailInitialWrite(Exception exception) => initialWriteRelease!.SetException(exception);

        public Task InitialWriteReleased => initialWriteRelease?.Task ?? Task.CompletedTask;

        public Channel<StreamingPullRequest> Requests { get; } = Channel.CreateUnbounded<StreamingPullRequest>();
        public Channel<StreamingPullResponse> Responses { get; } = Channel.CreateUnbounded<StreamingPullResponse>();

        // Set by a test to make the next MoveNext call throw instead of reading from Responses, so a
        // non-cancellation exception can be made to happen at an exact moment, independent of any race
        // between the channel and the cancellation token passed into WaitToReadAsync.
        public Exception? FaultOnNextRead { get; set; }

        // Completes when MoveNext reaches the FaultOnNextRead check, so a test can cancel first and
        // only then let the fault through, deterministically.
        public TaskCompletionSource FaultReady { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseFault { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Completes when the pump starts reading the given response, counting from 1.
        public Task ResponseRead(int count, CancellationToken cancellationToken = default) => ResponseReadSignal(count).Task.WaitAsync(cancellationToken);

        public void OnResponseRead() => ResponseReadSignal(Interlocked.Increment(ref responseReadCount)).TrySetResult();

        TaskCompletionSource ResponseReadSignal(int count) => responseReads.GetOrAdd(count, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    // WriteAsync, CompleteAsync, and MoveNext implement fixed Grpc.Core signatures without a CancellationToken.
#pragma warning disable PS0018, PS0003
    sealed class FakeRequestWriter(FakeStream stream) : IClientStreamWriter<StreamingPullRequest>
    {
        bool initialRequestWritten;

        public WriteOptions? WriteOptions { get; set; }

        public async Task WriteAsync(StreamingPullRequest message)
        {
            if (!initialRequestWritten)
            {
                initialRequestWritten = true;
                stream.InitialWriteStarted.TrySetResult();
                await stream.InitialWriteReleased.ConfigureAwait(false);
            }

            stream.Requests.Writer.TryWrite(message);
        }

        public Task CompleteAsync()
        {
            stream.Requests.Writer.TryComplete();
            return Task.CompletedTask;
        }
    }

    sealed class FakeResponseReader(FakeStream stream) : IAsyncStreamReader<StreamingPullResponse>
    {
        public StreamingPullResponse Current { get; private set; } = null!;

        public async Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            stream.OnResponseRead();

            if (stream.FaultOnNextRead is { } fault)
            {
                stream.FaultReady.TrySetResult();
                await stream.ReleaseFault.Task.ConfigureAwait(false);
                throw fault;
            }

            if (await stream.Responses.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false) && stream.Responses.Reader.TryRead(out var response))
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
                new FakeRequestWriter(fakeStream),
                new FakeResponseReader(fakeStream),
                Task.FromResult(new Metadata()),
                () => new Status(StatusCode.OK, string.Empty),
                () => [],
                () => { });

        public override AsyncDuplexStreamingCall<StreamingPullRequest, StreamingPullResponse> GrpcCall { get; }

        // BidirectionalStreamingBase.WriteAsync throws NotImplementedException by default.
        public override Task WriteAsync(StreamingPullRequest message) => GrpcCall.RequestStream.WriteAsync(message);
    }

    sealed class FakeSubscriberServiceApiClient : SubscriberServiceApiClient
    {
        readonly ConcurrentQueue<FakeStream> streamsToReturn = new();

        public int StreamsRemaining => streamsToReturn.Count;

        public ConcurrentBag<IReadOnlyList<string>> Acknowledged { get; } = [];
        public ConcurrentBag<string> FailedAcknowledgements { get; } = [];

        // The number of AcknowledgeAsync calls that fail before calls start to succeed.
        public int FailAcknowledgements { get; set; }
        public ConcurrentBag<(IReadOnlyList<string> AckIds, int Seconds)> ModifiedDeadlines { get; } = [];

        // Runs before a ModifyAckDeadline call completes, so a test can observe or hold it.
        public Func<IReadOnlyList<string>, int, Task>? ModifyingAckDeadline { get; set; }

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

        public override Task AcknowledgeAsync(SubscriptionName subscription, IEnumerable<string> ackIds, CallSettings callSettings)
        {
            RaiseResponseMetadata(callSettings);

            IReadOnlyList<string> ackIdList = [.. ackIds];
            if (FailAcknowledgements > 0)
            {
                FailAcknowledgements--;
                foreach (var ackId in ackIdList)
                {
                    FailedAcknowledgements.Add(ackId);
                }

                return Task.FromException(new RpcException(new Status(StatusCode.Unavailable, "Simulated acknowledgment failure")));
            }

            Acknowledged.Add(ackIdList);
            return Task.CompletedTask;
        }

        public override async Task ModifyAckDeadlineAsync(SubscriptionName subscription, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings callSettings)
        {
            RaiseResponseMetadata(callSettings);

            IReadOnlyList<string> ackIdList = [.. ackIds];
            if (ModifyingAckDeadline is not null)
            {
                await ModifyingAckDeadline(ackIdList, ackDeadlineSeconds).ConfigureAwait(false);
            }

            ModifiedDeadlines.Add((ackIdList, ackDeadlineSeconds));
        }

        // The real service answers every unary call with response headers, a "date" entry among
        // them - this is what ServerClockOffset reads. Tests set ResponseDateHeader to simulate it.
        public string? ResponseDateHeader { get; set; }

        void RaiseResponseMetadata(CallSettings callSettings)
        {
            if (callSettings.ResponseMetadataHandler is null)
            {
                return;
            }

            var metadata = new Metadata();
            if (ResponseDateHeader is { } date)
            {
                metadata.Add("date", date);
            }

            callSettings.ResponseMetadataHandler(metadata);
        }
    }
}