namespace NServiceBus.Transport.GooglePubSub.Tests;

using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf.WellKnownTypes;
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
    static readonly DefaultPolicyRetries DefaultRetries = new(5, 3);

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
    public async Task ChangeConcurrency_during_Unsubscribe_does_not_restart_unsubscribed_pump()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(EventSubscription, "m1").ConfigureAwait(false);

        var unsubscribe = receiver.Unsubscribe();
        var change = receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1));
        handler.Release();
        await Task.WhenAll(unsubscribe, change).WaitAsync(Timeout).ConfigureAwait(false);

        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Initialize_finds_existing_event_subscriptions_of_this_endpoint()
    {
        var longTopic = new string('t', 255);
        var hash = Convert.ToHexString(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes($"{Input}-{longTopic}")));
        var hashedId = "sub-" + hash[..16].ToLowerInvariant();
        var receiver = await Receiver.Start(existingSubscriptions:
        [
            Subscription(EventSubscription, "projects/project/topics/topic-a"),
            Subscription(hashedId, $"projects/project/topics/{longTopic}"),
            Subscription("input-archive-topic-a", "projects/project/topics/topic-a"),
            Subscription("input-topic-b", "projects/other/topics/topic-b"),
            Subscription("input-topic-c", "_deleted-topic_"),
            Subscription(Input, $"projects/project/topics/{Input}")
        ]).ConfigureAwait(false);
        await receiver.Client.WaitForStreams(EventSubscription, 1).ConfigureAwait(false);
        await receiver.Client.WaitForStreams(hashedId, 1).ConfigureAwait(false);

        Assert.That(receiver.PumpedSubscriptionIds(), Is.EquivalentTo(new[] { Input, EventSubscription, hashedId }));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Initialize_finds_subscription_created_for_mapped_concrete_event_topic()
    {
        static void MapTopic(PubSubEventTopology topology)
        {
            topology.SubscribeTo<IBaseEvent, ConcreteEvent>();
            topology.PublishTo<ConcreteEvent>("mapped-topic");
        }

        var first = await Receiver.Initialize(configureTopology: MapTopic).ConfigureAwait(false);
        first.Client.MissingSubscriptionIds["input-mapped-topic"] = true;
        await first.Instance.Subscriptions!.SubscribeAll([new MessageMetadata(typeof(IBaseEvent))], new ContextBag()).ConfigureAwait(false);

        var restarted = await Receiver.Initialize([Subscription("input-mapped-topic", "projects/project/topics/mapped-topic")], configureTopology: MapTopic).ConfigureAwait(false);
        await restarted.Instance.StartReceive().ConfigureAwait(false);
        await restarted.Client.WaitForStreams("input-mapped-topic", 1).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(first.Client.CreatedSubscriptionIds, Is.EqualTo(new[] { "input-mapped-topic" }));
            Assert.That(restarted.PumpedSubscriptionIds(), Is.EquivalentTo(new[] { Input, "input-mapped-topic" }));
        });
        await restarted.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Unsubscribe_after_remapping_topic_leaves_subscription_on_previous_topic()
    {
        var receiver = await Receiver.Initialize([Subscription("input-old-topic", "projects/project/topics/old-topic")]).ConfigureAwait(false);
        await receiver.Subscribe().ConfigureAwait(false);
        await receiver.Instance.StartReceive().ConfigureAwait(false);
        await receiver.Client.WaitForStreams("input-old-topic", 1).ConfigureAwait(false);

        await receiver.Unsubscribe().WaitAsync(Timeout).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(receiver.Client.DeletedSubscriptionIds, Is.EqualTo(new[] { EventSubscription }));
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EquivalentTo(new[] { Input, "input-old-topic" }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Unsubscribe_from_one_of_two_event_types_on_same_topic_stops_both()
    {
        var receiver = await Receiver.Initialize(configureTopology: topology =>
        {
            topology.SubscribeTo<SomeEvent>("shared-topic");
            topology.SubscribeTo<OtherEvent>("shared-topic");
        }).ConfigureAwait(false);
        await receiver.Instance.Subscriptions!.SubscribeAll([new MessageMetadata(typeof(SomeEvent)), new MessageMetadata(typeof(OtherEvent))], new ContextBag()).ConfigureAwait(false);
        await receiver.Instance.StartReceive().ConfigureAwait(false);
        await receiver.Client.WaitForStreams("input-shared-topic", 1).ConfigureAwait(false);

        await receiver.Unsubscribe().WaitAsync(Timeout).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(receiver.Client.DeletedSubscriptionIds, Is.EqualTo(new[] { "input-shared-topic" }));
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Unsubscribe_deletes_only_the_event_subscription([Values] bool setupInfrastructure)
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true, setupInfrastructure: setupInfrastructure).ConfigureAwait(false);

        await receiver.Unsubscribe().WaitAsync(Timeout).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(receiver.Client.DeletedSubscriptionIds, Is.EqualTo(new[] { EventSubscription }));
            Assert.That(receiver.Client.MissingSubscriptionIds.ContainsKey(EventSubscription), Is.True);
            Assert.That(receiver.Publisher.DeletedTopicIds, Is.Empty);
            Assert.That(receiver.Client.MissingTopicIds.ContainsKey("topic-a"), Is.False);
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [TestCase(StatusCode.PermissionDenied, false)]
    [TestCase(StatusCode.PermissionDenied, true)]
    [TestCase(StatusCode.Unavailable, false)]
    [TestCase(StatusCode.Unavailable, true)]
    public async Task Unsubscribe_reports_delete_failure_and_can_be_retried(StatusCode statusCode, bool setupInfrastructure)
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true, setupInfrastructure: setupInfrastructure).ConfigureAwait(false);
        var failure = new RpcException(new Status(statusCode, "delete failed"));
        receiver.Client.DeleteFailure = failure;

        var exception = await Assert.ThrowsAsync<RpcException>(() => receiver.Unsubscribe()).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(exception, Is.SameAs(failure));
            Assert.That(receiver.Client.DeletedSubscriptionIds, Is.Empty);
            Assert.That(receiver.Client.MissingSubscriptionIds.ContainsKey(EventSubscription), Is.False);
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        });

        receiver.Client.DeleteFailure = null;
        await receiver.Unsubscribe().ConfigureAwait(false);
        Assert.That(receiver.Client.DeletedSubscriptionIds, Is.EqualTo(new[] { EventSubscription }));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Unsubscribe_to_missing_subscription_succeeds()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);
        receiver.Client.MissingSubscriptionIds[EventSubscription] = true;

        await receiver.Unsubscribe().ConfigureAwait(false);

        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Unsubscribe_with_canceled_token_propagates_cancellation()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);
        using var cancellation = new CancellationTokenSource();
        await cancellation.CancelAsync().ConfigureAwait(false);

        var exception = await Assert.CatchAsync<OperationCanceledException>(() => receiver.Unsubscribe(cancellation.Token)).ConfigureAwait(false);

        Assert.That(exception!.CancellationToken, Is.EqualTo(cancellation.Token));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_with_installers_creates_missing_topic_and_subscription([Values] bool whileRunning)
    {
        var receiver = await Receiver.Initialize(setupInfrastructure: true).ConfigureAwait(false);
        receiver.Client.MissingTopicIds["topic-a"] = true;
        receiver.Client.MissingSubscriptionIds[EventSubscription] = true;

        var failure = await receiver.SubscribeAndStart(whileRunning).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(EventSubscription, "e1").ConfigureAwait(false);
        handler.Release();

        Assert.Multiple(() =>
        {
            Assert.That(failure, Is.Null);
            Assert.That(receiver.Publisher.CreatedTopicIds, Is.EqualTo(new[] { "topic-a" }));
            Assert.That(receiver.Client.CreatedSubscriptionIds, Is.EqualTo(new[] { EventSubscription }));
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input, EventSubscription }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_with_installers_to_existing_topic_does_not_create_it([Values] bool whileRunning)
    {
        var receiver = await Receiver.Initialize(setupInfrastructure: true).ConfigureAwait(false);
        receiver.Client.MissingSubscriptionIds[EventSubscription] = true;

        var failure = await receiver.SubscribeAndStart(whileRunning).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(EventSubscription, "e1").ConfigureAwait(false);
        handler.Release();

        Assert.Multiple(() =>
        {
            Assert.That(failure, Is.Null);
            Assert.That(receiver.Publisher.CreateAttempts, Is.Zero);
            Assert.That(receiver.Client.CreatedSubscriptionIds, Is.EqualTo(new[] { EventSubscription }));
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input, EventSubscription }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_without_installers_creates_missing_subscription([Values] bool whileRunning)
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);
        receiver.Client.MissingSubscriptionIds[EventSubscription] = true;

        var failure = await receiver.SubscribeAndStart(whileRunning).ConfigureAwait(false);
        var handler = await receiver.HoldHandler(EventSubscription, "e1").ConfigureAwait(false);
        handler.Release();

        Assert.Multiple(() =>
        {
            Assert.That(failure, Is.Null);
            Assert.That(receiver.Client.CreatedSubscriptionIds, Is.EqualTo(new[] { EventSubscription }));
            Assert.That(receiver.Publisher.CreateAttempts, Is.Zero);
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input, EventSubscription }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_without_installers_to_missing_topic_throws_and_receiver_keeps_running([Values] bool whileRunning)
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);
        receiver.Client.MissingSubscriptionIds[EventSubscription] = true;
        receiver.Client.MissingTopicIds["topic-a"] = true;

        var failure = await receiver.SubscribeAndStart(whileRunning).ConfigureAwait(false);
        await receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1)).ConfigureAwait(false);
        await receiver.Client.WaitForStreams(Input, 2).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(failure, Is.TypeOf<InvalidOperationException>());
            Assert.That(failure!.Message, Does.Contain("'topic-a'").And.Contain(typeof(SomeEvent).FullName).And.Contain("installers"));
            Assert.That(failure.InnerException, Is.TypeOf<RpcException>().With.Property(nameof(RpcException.StatusCode)).EqualTo(StatusCode.NotFound));
            Assert.That(receiver.Publisher.CreateAttempts, Is.Zero);
            Assert.That(receiver.Client.MissingTopicIds.ContainsKey("topic-a"), Is.True);
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_without_create_permission_uses_existing_subscription([Values] bool whileRunning)
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);
        receiver.Client.DenyCreate = true;

        var failure = await receiver.SubscribeAndStart(whileRunning).ConfigureAwait(false);
        await receiver.Client.WaitForStreams(EventSubscription, 1).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(failure, Is.Null);
            Assert.That(receiver.Client.CreateAttempts, Is.Zero);
            Assert.That(receiver.Client.ReadSubscriptionIds.Where(id => id == EventSubscription), Has.Exactly(1).Items);
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input, EventSubscription }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_without_create_permission_to_missing_subscription_throws([Values] bool whileRunning)
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);
        receiver.Client.MissingSubscriptionIds[EventSubscription] = true;
        receiver.Client.DenyCreate = true;

        var failure = await receiver.SubscribeAndStart(whileRunning).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(failure, Is.TypeOf<RpcException>().With.Property(nameof(RpcException.StatusCode)).EqualTo(StatusCode.PermissionDenied));
            Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribe_with_canceled_token_throws_OperationCanceledException()
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);

        await Assert.CatchAsync<OperationCanceledException>(() => receiver.Subscribe(new CancellationToken(true))).ConfigureAwait(false);

        await receiver.Instance.StartReceive().ConfigureAwait(false);
        await receiver.Client.WaitForStreams(Input, 1).ConfigureAwait(false);
        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [TestCase(0, true)]
    [TestCase(23, true)]
    [TestCase(24, false)]
    public async Task Starting_pump_reads_dead_letter_policy_and_warns_below_default_policy_attempts(int maxDeliveryAttempts, bool warns)
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);
        receiver.Client.DeadLetterPolicies[Input] = DeadLetter(maxDeliveryAttempts);

        await receiver.Instance.StartReceive().ConfigureAwait(false);
        await receiver.Client.WaitForStreams(Input, 1).ConfigureAwait(false);
        await receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1)).ConfigureAwait(false);

        var expected = maxDeliveryAttempts == 0 ? 5 : maxDeliveryAttempts;
        Assert.That(receiver.Logger.Warnings, warns
            ? Has.Exactly(1).Contains($"'{Input}'").And.Contains($"MaxDeliveryAttempts of {expected},").And.Contains("needs 24 delivery attempts")
            : Is.Empty);
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Subscribing_while_running_reads_dead_letter_policy_and_warns_below_default_policy_attempts()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);
        receiver.Client.DeadLetterPolicies[EventSubscription] = DeadLetter(10);

        await receiver.Subscribe().ConfigureAwait(false);
        await receiver.Client.WaitForStreams(EventSubscription, 1).ConfigureAwait(false);

        Assert.Multiple(() =>
        {
            Assert.That(receiver.Logger.Warnings, Has.Exactly(1).Contains($"'{EventSubscription}'").And.Contains("MaxDeliveryAttempts of 10,"));
            Assert.That(receiver.Client.ReadSubscriptionIds.Where(id => id == EventSubscription), Has.Exactly(1).Items);
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    [Test]
    public async Task Pump_passes_delivery_attempt_to_mark_last_delivery()
    {
        var receiver = await Receiver.Initialize().ConfigureAwait(false);
        receiver.Client.DeadLetterPolicies[Input] = DeadLetter(5);
        await receiver.Instance.StartReceive().ConfigureAwait(false);

        foreach (var (messageId, deliveryAttempt) in new[] { ("m4", 4), ("m5", 5), ("m0", 0) })
        {
            var handler = await receiver.HoldHandler(Input, messageId, deliveryAttempt).ConfigureAwait(false);
            handler.Release();
        }

        Assert.Multiple(() =>
        {
            Assert.That(receiver.LastDeliveries["m4"], Is.Null);
            Assert.That(receiver.LastDeliveries["m5"], Is.EqualTo(new LastDelivery(Input, 5, 24)));
            Assert.That(receiver.LastDeliveries["m0"], Is.Null);
        });
        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    static DeadLetterPolicy DeadLetter(int maxDeliveryAttempts) => new()
    {
        DeadLetterTopic = "projects/project/topics/dead-letter",
        MaxDeliveryAttempts = maxDeliveryAttempts
    };

    [Test]
    public async Task ChangeConcurrency_with_canceled_token_does_not_restart()
    {
        var receiver = await Receiver.Start().ConfigureAwait(false);

        await Assert.CatchAsync<OperationCanceledException>(() => receiver.Instance.ChangeConcurrency(new PushRuntimeSettings(1), new CancellationToken(true))).ConfigureAwait(false);
        Assert.That(receiver.PumpedSubscriptionIds(), Is.Empty);
    }

    // A single NotFound only starts the grace period, in case infrastructure-as-code recreates the
    // subscription under the same ID; it does not forget the subscription immediately. The exact
    // timing of eventually retiring past the grace period, and the callback this relies on, are covered
    // at the pump level in SubscriptionPumpTests.cs, where fake time makes that practical to test.
    // See docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
    [Test]
    public async Task EventSubscription_DeletedByAnotherInstance_KeepsPumpingWithinGracePeriod()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true).ConfigureAwait(false);

        var stream = await receiver.Client.LatestStream(EventSubscription).ConfigureAwait(false);
        stream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        // The pump reconnects instead of retiring, and the main queue is unaffected throughout.
        await receiver.Client.WaitForStreams(EventSubscription, 2).ConfigureAwait(false);
        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input, EventSubscription }));

        await receiver.Instance.StopReceive().ConfigureAwait(false);
    }

    // Past the grace period, the pump stops itself and the receiver forgets it the same way an
    // explicit Unsubscribe would - not left as a stale entry that blocks a later Subscribe. A short
    // real threshold keeps this practical without needing a TimeProvider seam on the receiver itself;
    // precise grace-period timing is covered at the pump level in SubscriptionPumpTests.cs.
    // See docs/decisions/2026-11-27-unsubscribe-multi-instance-shutdown.md.
    [Test]
    public async Task EventSubscription_DeletedSubscription_PersistsPastGracePeriod_StopsPumpingAndCanResubscribe()
    {
        var receiver = await Receiver.Start(subscribeBeforeStart: true, timeToWaitBeforeTriggeringCircuitBreaker: TimeSpan.FromMilliseconds(50)).ConfigureAwait(false);

        var firstStream = await receiver.Client.LatestStream(EventSubscription).ConfigureAwait(false);
        firstStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));
        await receiver.Client.WaitForStreams(EventSubscription, 2).ConfigureAwait(false);

        var secondStream = await receiver.Client.LatestStream(EventSubscription).ConfigureAwait(false);
        secondStream.Responses.Writer.TryComplete(new RpcException(new Status(StatusCode.NotFound, "simulated")));

        // The backoff between the two failures already exceeds the 50 ms threshold, so this second
        // NotFound retires the pump instead of reconnecting again.
        await WaitUntil(() => !receiver.PumpedSubscriptionIds().Contains(EventSubscription), TimeSpan.FromSeconds(5), CancellationToken.None).ConfigureAwait(false);
        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input }));

        await receiver.Subscribe().ConfigureAwait(false);
        await receiver.Client.WaitForStreams(EventSubscription, 3).ConfigureAwait(false);
        Assert.That(receiver.PumpedSubscriptionIds(), Is.EqualTo(new[] { Input, EventSubscription }));

        await receiver.Instance.StopReceive().ConfigureAwait(false);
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

    static Subscription Subscription(string subscriptionId, string topic) => new()
    {
        SubscriptionName = SubscriptionName.FromProjectSubscription("project", subscriptionId),
        Topic = topic
    };

    sealed class SomeEvent : IEvent;

    sealed class OtherEvent : IEvent;

    interface IBaseEvent : IEvent;

    sealed class ConcreteEvent : IBaseEvent;

    sealed class HeldHandler
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseSignal { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => ReleaseSignal.SetResult();
    }

    sealed class Receiver
    {
        readonly ConcurrentDictionary<string, HeldHandler> heldHandlers = new();

        public ConcurrentDictionary<string, LastDelivery?> LastDeliveries { get; } = new();

        public FakeSubscriberServiceApiClient Client { get; } = new();

        public FakePublisherServiceApiClient Publisher { get; }

        public CapturingLogger Logger { get; } = new();

        Receiver() => Publisher = new FakePublisherServiceApiClient(Client);

        public GooglePubSubMessageReceiver Instance { get; private set; } = null!;

        public static async Task<Receiver> Start(bool subscribeBeforeStart = false, Subscription[]? existingSubscriptions = null, bool setupInfrastructure = false, TimeSpan? timeToWaitBeforeTriggeringCircuitBreaker = null, CancellationToken cancellationToken = default)
        {
            var receiver = await Initialize(existingSubscriptions, setupInfrastructure, timeToWaitBeforeTriggeringCircuitBreaker: timeToWaitBeforeTriggeringCircuitBreaker, cancellationToken: cancellationToken).ConfigureAwait(false);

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

        public static async Task<Receiver> Initialize(Subscription[]? existingSubscriptions = null, bool setupInfrastructure = false, Action<PubSubEventTopology>? configureTopology = null, TimeSpan? timeToWaitBeforeTriggeringCircuitBreaker = null, CancellationToken cancellationToken = default)
        {
            var receiver = new Receiver();
            receiver.Client.ExistingSubscriptions = existingSubscriptions ?? [];
            var settings = await new GooglePubSubTransport(new GooglePubSubTransportOptions { ProjectId = "project", TimeToWaitBeforeTriggeringCircuitBreaker = timeToWaitBeforeTriggeringCircuitBreaker }).CreateSettings(cancellationToken).ConfigureAwait(false);

            // The factory has no seam for the subscriber admin client; seed its cache instead.
            var factory = new PubSubClientFactory(settings, null);
            typeof(PubSubClientFactory).GetField("subscriberAdmin", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(factory, Task.FromResult<SubscriberServiceApiClient>(receiver.Client));
            typeof(PubSubClientFactory).GetField("publisherAdmin", BindingFlags.Instance | BindingFlags.NonPublic)!
                .SetValue(factory, Task.FromResult<PublisherServiceApiClient>(receiver.Publisher));

            var topology = new PubSubEventTopology();
            if (configureTopology is null)
            {
                topology.SubscribeTo<SomeEvent>("topic-a");
            }
            else
            {
                configureTopology(topology);
            }

            var dispatcher = new GooglePubSubMessageDispatcher(settings, topology, factory, setupInfrastructure, NullLogger<GooglePubSubMessageDispatcher>.Instance);
            receiver.Instance = new GooglePubSubMessageReceiver("main", Input, settings, (_, _, _) => { }, true, topology, setupInfrastructure, factory, receiver.Logger, "error", dispatcher, DefaultRetries);
            await receiver.Instance.Initialize(new PushRuntimeSettings(4), receiver.OnMessage, (_, _) => Task.FromResult(ErrorHandleResult.Handled), cancellationToken).ConfigureAwait(false);

            return receiver;
        }

        public Task Subscribe(CancellationToken cancellationToken = default) =>
            Instance.Subscriptions!.SubscribeAll([new MessageMetadata(typeof(SomeEvent))], new ContextBag(), cancellationToken);

        // Subscribes before StartReceive, as AutoSubscribe does, or while running, as IMessageSession.Subscribe does,
        // and returns the subscribe failure so tests can check that the receiver starts regardless.
        public async Task<Exception?> SubscribeAndStart(bool whileRunning, CancellationToken cancellationToken = default)
        {
            Exception? failure = null;

            if (!whileRunning)
            {
                failure = await CatchSubscribe(cancellationToken).ConfigureAwait(false);
            }

            await Instance.StartReceive(cancellationToken).ConfigureAwait(false);
            await Client.WaitForStreams(Input, 1, cancellationToken).ConfigureAwait(false);

            if (whileRunning)
            {
                failure = await CatchSubscribe(cancellationToken).ConfigureAwait(false);
            }

            return failure;
        }

        async Task<Exception?> CatchSubscribe(CancellationToken cancellationToken)
        {
            try
            {
                await Subscribe(cancellationToken).ConfigureAwait(false);
                return null;
            }
            catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
            {
                return ex;
            }
        }

        public Task Unsubscribe(CancellationToken cancellationToken = default) =>
            Instance.Subscriptions!.Unsubscribe(new MessageMetadata(typeof(SomeEvent)), new ContextBag(), cancellationToken);

        public async Task<HeldHandler> HoldHandler(string subscriptionId, string messageId, int deliveryAttempt = 0, CancellationToken cancellationToken = default)
        {
            var handler = heldHandlers.GetOrAdd(messageId, _ => new HeldHandler());
            await Deliver(subscriptionId, messageId, deliveryAttempt, cancellationToken).ConfigureAwait(false);
            await handler.Entered.Task.WaitAsync(Timeout, cancellationToken).ConfigureAwait(false);
            return handler;
        }

        public string[] PumpedSubscriptionIds()
        {
            var pumps = (IDictionary)typeof(GooglePubSubMessageReceiver).GetField("pumps", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Instance)!;
            return [.. pumps.Keys.Cast<string>().Order(StringComparer.Ordinal)];
        }

        public async Task Deliver(string subscriptionId, string messageId, int deliveryAttempt = 0, CancellationToken cancellationToken = default)
        {
            var stream = await Client.LatestStream(subscriptionId, cancellationToken).ConfigureAwait(false);
            await stream.Responses.Writer.WriteAsync(new StreamingPullResponse
            {
                ReceivedMessages = { new ReceivedMessage { AckId = messageId + "-ack", Message = new PubsubMessage { MessageId = messageId }, DeliveryAttempt = deliveryAttempt } }
            }, cancellationToken).ConfigureAwait(false);
        }

        async Task OnMessage(MessageContext context, CancellationToken cancellationToken)
        {
            LastDeliveries[context.NativeMessageId] = context.TransportTransaction.TryGet(out LastDelivery? lastDelivery) ? lastDelivery : null;

            if (heldHandlers.TryGetValue(context.NativeMessageId, out var handler))
            {
                handler.Entered.TrySetResult();
                await handler.ReleaseSignal.Task.ConfigureAwait(false);
            }
        }
    }

    sealed class FakePublisherServiceApiClient(FakeSubscriberServiceApiClient subscriber) : PublisherServiceApiClient
    {
        public ConcurrentQueue<string> CreatedTopicIds { get; } = new();

        public ConcurrentQueue<string> DeletedTopicIds { get; } = new();

        public int CreateAttempts => createAttempts;

        int createAttempts;

        public override Task<Topic> GetTopicAsync(TopicName topic, CallSettings? callSettings = null)
        {
            callSettings?.CancellationToken?.ThrowIfCancellationRequested();

            if (subscriber.MissingTopicIds.ContainsKey(topic.TopicId))
            {
                throw new RpcException(new Status(StatusCode.NotFound, "missing"));
            }

            return Task.FromResult(new Topic { TopicName = topic });
        }

        public override Task<Topic> CreateTopicAsync(TopicName name, CallSettings? callSettings = null)
        {
            callSettings?.CancellationToken?.ThrowIfCancellationRequested();
            Interlocked.Increment(ref createAttempts);

            if (!subscriber.MissingTopicIds.TryRemove(name.TopicId, out _))
            {
                throw new RpcException(new Status(StatusCode.AlreadyExists, "exists"));
            }

            CreatedTopicIds.Enqueue(name.TopicId);
            return Task.FromResult(new Topic { TopicName = name });
        }

        public override Task DeleteTopicAsync(TopicName topic, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            DeletedTopicIds.Enqueue(topic.TopicId);
            subscriber.MissingTopicIds[topic.TopicId] = true;
            return Task.CompletedTask;
        }
    }

    sealed class FakeSubscriptionPages(Subscription[] subscriptions) : PagedAsyncEnumerable<ListSubscriptionsResponse, Subscription>
    {
        public override IAsyncEnumerator<Subscription> GetAsyncEnumerator(CancellationToken cancellationToken = default) =>
            subscriptions.ToAsyncEnumerable().GetAsyncEnumerator(cancellationToken);
    }

    sealed class FakeStream
    {
        public Channel<StreamingPullResponse> Responses { get; } = Channel.CreateUnbounded<StreamingPullResponse>();
    }

    // WriteAsync, CompleteAsync, and MoveNext implement fixed Grpc.Core signatures without a CancellationToken.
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

        public Subscription[] ExistingSubscriptions { get; set; } = [];

        public ConcurrentQueue<string> DeletedSubscriptionIds { get; } = new();

        public RpcException? DeleteFailure { get; set; }

        public ConcurrentDictionary<string, bool> MissingSubscriptionIds { get; } = new(StringComparer.Ordinal);

        public ConcurrentDictionary<string, bool> MissingTopicIds { get; } = new(StringComparer.Ordinal);

        public ConcurrentDictionary<string, DeadLetterPolicy> DeadLetterPolicies { get; } = new(StringComparer.Ordinal);

        // Pub/Sub checks permissions before existence, so a denied create fails even for an existing subscription.
        public bool DenyCreate { get; set; }

        public ConcurrentQueue<string> ReadSubscriptionIds { get; } = new();

        public ConcurrentQueue<string> CreatedSubscriptionIds { get; } = new();

        public int CreateAttempts => createAttempts;

        int createAttempts;

        public override PagedAsyncEnumerable<ListSubscriptionsResponse, Subscription> ListSubscriptionsAsync(ListSubscriptionsRequest request, CallSettings? callSettings = null) =>
            new FakeSubscriptionPages(ExistingSubscriptions);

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

        public override Task<Subscription> GetSubscriptionAsync(SubscriptionName subscription, CallSettings? callSettings = null)
        {
            callSettings?.CancellationToken?.ThrowIfCancellationRequested();
            ReadSubscriptionIds.Enqueue(subscription.SubscriptionId);

            if (MissingSubscriptionIds.ContainsKey(subscription.SubscriptionId))
            {
                throw new RpcException(new Status(StatusCode.NotFound, "Resource not found"));
            }

            return Task.FromResult(new Subscription
            {
                SubscriptionName = subscription,
                MessageRetentionDuration = Duration.FromTimeSpan(TimeSpan.FromDays(7)),
                DeadLetterPolicy = DeadLetterPolicies.GetValueOrDefault(subscription.SubscriptionId)
            });
        }

        public override Task<Subscription> CreateSubscriptionAsync(Subscription request, CallSettings? callSettings = null)
        {
            callSettings?.CancellationToken?.ThrowIfCancellationRequested();
            Interlocked.Increment(ref createAttempts);

            if (DenyCreate)
            {
                throw new RpcException(new Status(StatusCode.PermissionDenied, "denied"));
            }

            if (MissingTopicIds.ContainsKey(request.TopicAsTopicName.TopicId))
            {
                throw new RpcException(new Status(StatusCode.NotFound, "Topic not found"));
            }

            if (!MissingSubscriptionIds.TryRemove(request.SubscriptionName.SubscriptionId, out _))
            {
                throw new RpcException(new Status(StatusCode.AlreadyExists, "exists"));
            }

            CreatedSubscriptionIds.Enqueue(request.SubscriptionName.SubscriptionId);
            return Task.FromResult(request);
        }

        public override Task DeleteSubscriptionAsync(SubscriptionName subscription, CallSettings? callSettings = null)
        {
            callSettings?.CancellationToken?.ThrowIfCancellationRequested();

            if (DeleteFailure is not null)
            {
                throw DeleteFailure;
            }

            if (!MissingSubscriptionIds.TryAdd(subscription.SubscriptionId, true))
            {
                throw new RpcException(new Status(StatusCode.NotFound, "Resource not found"));
            }

            DeletedSubscriptionIds.Enqueue(subscription.SubscriptionId);
            return Task.CompletedTask;
        }

        // Overrides SubscriberServiceApiClient's fixed virtual signatures, whose CancellationToken
        // parameter is not optional either.
#pragma warning disable PS0003
        public override Task AcknowledgeAsync(SubscriptionName subscription, IEnumerable<string> ackIds, CancellationToken cancellationToken) => Task.CompletedTask;

        public override Task ModifyAckDeadlineAsync(SubscriptionName subscription, IEnumerable<string> ackIds, int ackDeadlineSeconds, CancellationToken cancellationToken) => Task.CompletedTask;
#pragma warning restore PS0003
    }
}